using System.Net;
using System.Text.Json;
using Apache.Arrow.Flight;
using Apache.Arrow.Flight.Server;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Databricks.Zerobus.IntegrationTests;

internal abstract record FlightStep;
internal sealed record BatchAck(long Offset, ulong Records) : FlightStep;
internal sealed record FlightError(StatusCode Code) : FlightStep;
internal sealed record CloseStream : FlightStep;
internal sealed record GracefulClose(ulong DurationMs, long Offset = -1, ulong Records = 0) : FlightStep;
internal sealed record FailSetup(StatusCode Code) : FlightStep;
internal sealed record ReceivedBatch(long Offset, int Rows);

public sealed class MockFlightServer : FlightServer
{
    private readonly object _lock = new();
    private readonly Queue<FlightStep> _steps = new();
    private readonly List<ReceivedBatch> _batches = new();
    private readonly List<string?> _tables = new();
    private int _halfCloses;

    internal void Enqueue(params FlightStep[] steps)
    {
        lock (_lock)
            foreach (var step in steps) _steps.Enqueue(step);
    }

    internal ReceivedBatch[] Batches { get { lock (_lock) return _batches.ToArray(); } }
    internal string?[] Tables { get { lock (_lock) return _tables.ToArray(); } }
    internal int HalfCloses => Volatile.Read(ref _halfCloses);

    private (FlightStep? Step, bool AutoAck) TakeStep(long? offset)
    {
        lock (_lock)
        {
            if (!_steps.TryPeek(out var step)) return (null, offset is not null);
            if (offset is null && step is not FailSetup) return (null, false);
            if (offset is not null && (step is FailSetup || step is BatchAck ack && offset < ack.Offset)) return (null, false);
            return (_steps.Dequeue(), false);
        }
    }

    public override async Task DoPut(FlightServerRecordBatchStreamReader requestStream,
        IAsyncStreamWriter<FlightPutResult> responseStream, ServerCallContext context)
    {
        lock (_lock)
            _tables.Add(context.RequestHeaders.FirstOrDefault(h => h.Key == "x-databricks-zerobus-table-name")?.Value);
        if (TakeStep(null).Step is FailSetup fail)
            throw new RpcException(new Status(fail.Code, "injected setup failure"));

        await SendAck(responseStream, -1, 0);
        ulong records = 0;
        while (await requestStream.MoveNext(context.CancellationToken))
        {
            using var batch = requestStream.Current;
            using var metadata = JsonDocument.Parse(requestStream.ApplicationMetadata.Last().ToStringUtf8());
            long offset = metadata.RootElement.GetProperty("offset_id").GetInt64();
            records += (ulong)batch.Length;
            lock (_lock) _batches.Add(new ReceivedBatch(offset, batch.Length));

            var (step, autoAck) = TakeStep(offset);
            switch (step)
            {
                case BatchAck ack:
                    await SendAck(responseStream, ack.Offset, ack.Records);
                    break;
                case FlightError error:
                    throw new RpcException(new Status(error.Code, "injected batch failure"));
                case CloseStream:
                    return;
                case GracefulClose close:
                    await SendAck(responseStream, close.Offset, close.Records, close.DurationMs);
                    break;
                case null when autoAck:
                    await SendAck(responseStream, offset, records);
                    break;
            }
        }
        Interlocked.Increment(ref _halfCloses);
    }

    private static Task SendAck(IAsyncStreamWriter<FlightPutResult> stream, long offset, ulong records, ulong? durationMs = null)
    {
        var metadata = durationMs is null
            ? JsonSerializer.Serialize(new { ack_up_to_offset = offset, ack_up_to_records = records })
            : JsonSerializer.Serialize(new { ack_up_to_offset = offset, ack_up_to_records = records, close_stream_duration_ms = durationMs });
        return stream.WriteAsync(new FlightPutResult(ByteString.CopyFromUtf8(metadata)));
    }
}

internal sealed class FlightFixture : IAsyncDisposable
{
    private readonly WebApplication _app;
    internal MockFlightServer Server { get; }
    internal string ServerUrl { get; }

    private FlightFixture(WebApplication app, MockFlightServer server, string serverUrl) =>
        (_app, Server, ServerUrl) = (app, server, serverUrl);

    internal static async Task<FlightFixture> StartAsync(MockFlightServer? server = null)
    {
        server ??= new MockFlightServer();
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddGrpc().AddFlightServer<MockFlightServer>();
        builder.Services.AddSingleton<FlightServer>(server);
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0,
            listen => listen.Protocols = HttpProtocols.Http2));
        var app = builder.Build();
        app.MapFlightEndpoint();
        await app.StartAsync();
        return new FlightFixture(app, server, app.Urls.First());
    }

    internal ZerobusSdk CreateSdk() => ZerobusSdk.CreateBuilder().Endpoint(ServerUrl).DisableTls().Build();

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}
