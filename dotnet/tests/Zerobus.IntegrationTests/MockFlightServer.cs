using System.Net;
using System.Text.Json;
using Apache.Arrow;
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

/// <summary>A scripted reply. The mock takes the step at the head of its queue; see <see cref="MockFlightServer"/>.</summary>
internal abstract record FlightStep;

/// <summary>Sends an ack for <paramref name="Offset"/> and <paramref name="Records"/> when the batch at that offset arrives. Earlier batches get no auto-ack.</summary>
internal sealed record BatchAck(long Offset, ulong Records) : FlightStep;

/// <summary>Fails the DoPut call with <paramref name="Code"/> when the next batch arrives.</summary>
internal sealed record FlightError(StatusCode Code) : FlightStep;

/// <summary>Ends the DoPut call without an ack when the next batch arrives. That batch is recorded. Later batches on this connection are not read.</summary>
internal sealed record CloseStream : FlightStep;

/// <summary>Sends an ack that carries the graceful close signal (<c>close_stream_duration_ms</c>) when the next batch arrives. The client then rotates its connection.</summary>
internal sealed record GracefulClose(ulong DurationMs, long Offset = -1, ulong Records = 0) : FlightStep;

/// <summary>Rejects the next DoPut with <paramref name="Code"/> after it reads the schema message, before the ready ack.</summary>
internal sealed record FailSetup(StatusCode Code) : FlightStep;

/// <summary>
/// A batch the mock read. <see cref="Values"/> (column 0) and <see cref="Names"/> (column 1, if it is a
/// string column) are copied out before the batch is disposed.
/// </summary>
internal sealed record ReceivedBatch(long Offset, long[] Values, string?[] Names)
{
    public int Rows => Values.Length;
}

public sealed class MockFlightServer : FlightServer
{
    private readonly object _lock = new();
    private readonly Queue<FlightStep> _steps = new();
    private readonly List<ReceivedBatch> _batches = new();
    private readonly List<string?> _tables = new();
    private readonly TaskCompletionSource _halfClosed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _halfCloses;

    /// <summary>Adds steps to the queue. One queue serves all tables and all connections.</summary>
    internal void Enqueue(params FlightStep[] steps)
    {
        lock (_lock)
            foreach (var step in steps) _steps.Enqueue(step);
    }

    internal ReceivedBatch[] Batches { get { lock (_lock) return _batches.ToArray(); } }
    internal string?[] Tables { get { lock (_lock) return _tables.ToArray(); } }
    internal int HalfCloses => Volatile.Read(ref _halfCloses);

    /// <summary>Completes after the mock reads the client's end-of-stream and increments <see cref="HalfCloses"/>.</summary>
    internal Task HalfClosed => _halfClosed.Task;

    /// <summary>
    /// Picks the step for one event. <paramref name="offset"/> is null for setup and the batch
    /// offset otherwise. A head <see cref="FailSetup"/> applies only to setup, and it stops
    /// auto-ack on the open connection. A head <see cref="BatchAck"/> stops auto-ack for lower
    /// offsets. Auto-ack runs only when the queue is empty.
    /// </summary>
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
        // The ready ack follows the schema message, as on the Rust mock (scripted.rs).
        await requestStream.Schema;
        if (TakeStep(null).Step is FailSetup fail)
            throw new RpcException(new Status(fail.Code, "injected setup failure"));

        await SendAck(responseStream, -1, 0);
        ulong records = 0;
        // Offsets must be strictly sequential from 0 within one DoPut, as on the Rust mock (scripted.rs).
        long expectedOffset = 0;
        while (await requestStream.MoveNext(context.CancellationToken))
        {
            using var batch = requestStream.Current;
            using var metadata = JsonDocument.Parse(requestStream.ApplicationMetadata.Last().ToStringUtf8());
            long offset = metadata.RootElement.GetProperty("offset_id").GetInt64();
            if (offset != expectedOffset)
                throw new RpcException(new Status(StatusCode.InvalidArgument,
                    $"Non-incremental offset: expected {expectedOffset}, actual {offset}"));
            expectedOffset = offset + 1;
            records += (ulong)batch.Length;
            var column = (Int64Array)batch.Column(0);
            var names = batch.ColumnCount > 1 && batch.Column(1) is StringArray strings
                ? Enumerable.Range(0, strings.Length).Select(i => strings.GetString(i)).ToArray()
                : [];
            lock (_lock) _batches.Add(new ReceivedBatch(offset, column.Values.ToArray(), names));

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
        _halfClosed.TrySetResult();
    }

    private static Task SendAck(IAsyncStreamWriter<FlightPutResult> stream, long offset, ulong records, ulong? durationMs = null)
    {
        var metadata = durationMs is null
            ? JsonSerializer.Serialize(new { ack_up_to_offset = offset, ack_up_to_records = records })
            : JsonSerializer.Serialize(new { ack_up_to_offset = offset, ack_up_to_records = records, close_stream_duration_ms = durationMs });
        return stream.WriteAsync(new FlightPutResult(ByteString.CopyFromUtf8(metadata)));
    }
}

public sealed class FlightFixture : IAsyncDisposable
{
    private readonly WebApplication _app;
    public MockFlightServer MockServer { get; }
    public string ServerUrl { get; }

    private FlightFixture(WebApplication app, MockFlightServer server, string serverUrl) =>
        (_app, MockServer, ServerUrl) = (app, server, serverUrl);

    /// <summary>Starts a mock Arrow Flight server on a random loopback port.</summary>
    public static async Task<FlightFixture> StartAsync(MockFlightServer? server = null)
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

    public ZerobusSdk CreateSdk() => ZerobusSdk.CreateBuilder().Endpoint(ServerUrl).DisableTls().Build();

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}
