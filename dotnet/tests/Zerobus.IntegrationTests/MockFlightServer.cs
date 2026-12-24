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

public sealed class MockFlightServer : FlightServer
{
    public bool FailOnBatch { get; set; }
    public bool FailSetup { get; set; }
    public Action<Apache.Arrow.RecordBatch>? OnBatch { get; set; }
    public TaskCompletionSource? ReadyGate { get; set; }
    public TaskCompletionSource? BatchGate { get; set; }
    public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _batchesReceived;
    private int _connections;
    public TaskCompletionSource SecondStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _recordsReceived;
    public int BatchesReceived => Volatile.Read(ref _batchesReceived);
    public long RecordsReceived => Interlocked.Read(ref _recordsReceived);

    public override async Task DoPut(FlightServerRecordBatchStreamReader requestStream,
        IAsyncStreamWriter<FlightPutResult> responseStream, ServerCallContext context)
    {
        if (Interlocked.Increment(ref _connections) == 2) SecondStarted.TrySetResult();
        Started.TrySetResult();
        if (FailSetup) throw new RpcException(new Status(StatusCode.InvalidArgument, "injected setup failure"));
        if (ReadyGate is not null) await ReadyGate.Task.WaitAsync(context.CancellationToken);
        await responseStream.WriteAsync(new FlightPutResult(ByteString.CopyFromUtf8(
            "{\"ack_up_to_offset\":-1,\"ack_up_to_records\":0}")));
        ulong records = 0;
        while (await requestStream.MoveNext(context.CancellationToken))
        {
            using var batch = requestStream.Current;
            var metadata = requestStream.ApplicationMetadata.Last().ToStringUtf8();
            using var doc = JsonDocument.Parse(metadata);
            long offset = doc.RootElement.GetProperty("offset_id").GetInt64();
            OnBatch?.Invoke(batch);
            Interlocked.Increment(ref _batchesReceived);
            Interlocked.Add(ref _recordsReceived, batch.Length);
            if (BatchGate is not null) await BatchGate.Task.WaitAsync(context.CancellationToken);
            if (FailOnBatch)
                throw new RpcException(new Status(StatusCode.InvalidArgument, "injected batch failure"));
            records += (ulong)batch.Length;
            var ack = JsonSerializer.Serialize(new { ack_up_to_offset = offset, ack_up_to_records = records });
            await responseStream.WriteAsync(new FlightPutResult(ByteString.CopyFromUtf8(ack)));
        }
    }
}

internal sealed class FlightFixture : IAsyncDisposable
{
    private readonly WebApplication _app;
    internal MockFlightServer Server { get; }
    internal string Url { get; }

    private FlightFixture(WebApplication app, MockFlightServer server, string url) => (_app, Server, Url) = (app, server, url);

    internal static async Task<FlightFixture> StartAsync(MockFlightServer? server = null)
    {
        server ??= new MockFlightServer();
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddGrpc().AddFlightServer<MockFlightServer>();
        builder.Services.AddSingleton<FlightServer>(server);
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        var app = builder.Build();
        app.MapFlightEndpoint();
        await app.StartAsync();
        return new FlightFixture(app, server, app.Urls.First());
    }

    internal ZerobusSdk CreateSdk(string workspaceUrl = "https://mock-uc.com") => ZerobusSdk.CreateBuilder()
        .Endpoint(Url).UnityCatalogUrl(workspaceUrl).DisableTls().Build();

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}
