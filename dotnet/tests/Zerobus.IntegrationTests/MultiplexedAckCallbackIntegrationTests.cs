using System.Collections.Concurrent;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[NonParallelizable]
public class MultiplexedAckCallbackIntegrationTests : IntegrationTestBase
{
    private sealed class Callback : IMultiplexedAckCallback
    {
        public ConcurrentQueue<long> Acks { get; } = new();
        public ConcurrentQueue<(long Id, string Message)> Errors { get; } = new();
        public Action<long>? AckHook { get; init; }
        public void OnAck(long messageId) { Acks.Enqueue(messageId); AckHook?.Invoke(messageId); }
        public void OnError(long messageId, string message) => Errors.Enqueue((messageId, message));
    }

    [Test]
    public async Task Acks_ReportIdsForSinglesAndBatchAcrossLanes()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1)]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new Callback();
        var options = new MultiplexedStreamOptions { AckCallback = callback };
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), 33, options);
        var ids = new List<long>();
        for (var i = 0; i < 33; i++) ids.Add(stream.IngestRecord($"{{\"id\":{i}}}"));
        ids.Add(stream.IngestRecords(["{}", "{}"])!.Value);
        stream.Flush();
        stream.Dispose();
        Assert.That(ids, Has.Some.LessThan(0));
        Assert.That(callback.Acks, Is.EquivalentTo(ids));
        Assert.That(callback.Errors, Is.Empty);
        // After a successful create and Dispose, the native free hook releases the callback.
        var weakCallback = new WeakReference(callback);
        callback = null!;
        options = null!;
        stream = null!;
        await AssertCollectedAsync(weakCallback, "Dispose did not release the mux ack callback.");
    }

    [Test]
    public async Task ProtoMux_ReportsAcknowledgment()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new Callback();
        using var stream = sdk.CreateProtoMultiplexedStream(
            new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
            StreamAuth.Headers(new TestHeadersProvider()), 1,
            new MultiplexedStreamOptions { AckCallback = callback });
        var id = stream.IngestRecord(new byte[] { 0x08, 0x01 });
        stream.Flush();
        stream.Close();
        Assert.That(callback.Acks, Is.EqualTo(new[] { id }));
        Assert.That(callback.Errors, Is.Empty);
    }

    [Test]
    public async Task LaneFailure_ReportsEachPendingSubmission()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // The lane fails only after both submissions, so neither can race the failure.
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("callback-failure"),
            new MockResponse
            {
                Type = MockResponseType.Error,
                GrpcStatusCode = StatusCode.PermissionDenied,
                GrpcMessage = "unused",
                WaitForSignal = fail.Task,
            },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new Callback();
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), 1,
            new MultiplexedStreamOptions { AckCallback = callback, Options = CreateDefaultOptions() });
        long first, batch;
        try
        {
            first = stream.IngestRecord("{}");
            batch = stream.IngestRecords(["{}", "{}"])!.Value;
        }
        finally
        {
            fail.TrySetResult();
        }
        Assert.That(stream.Flush, Throws.InstanceOf<ZerobusException>());
        Assert.That(stream.Close, Throws.InstanceOf<ZerobusException>());
        Assert.That(stream.Dispose, Throws.Nothing);
        Assert.That(callback.Errors.Select(e => e.Id), Is.EquivalentTo(new[] { first, batch }));
        Assert.That(callback.Errors.All(e => !string.IsNullOrEmpty(e.Message)), Is.True);
    }

    // The native runtime sizes its worker pool like tokio does: TOKIO_WORKER_THREADS when set,
    // else the CPUs this process may use. Mirrors _runtime_workers in python/tests/test_unary_async.py.
    private static int RuntimeWorkers() =>
        int.TryParse(Environment.GetEnvironmentVariable("TOKIO_WORKER_THREADS"), out var workers)
            ? workers
            : Environment.ProcessorCount;

    // Needs two worker threads: the blocked callback holds one worker while Close runs on another.
    // With one worker, Close times out behind the callback.
    [Test]
    public async Task CloseCanReturnWhileCallbackRuns_DisposeWaitsForIt()
    {
        if (RuntimeWorkers() < 2)
            Assert.Ignore("Needs two native runtime worker threads (TOKIO_WORKER_THREADS or CPU count).");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        JsonZerobusMultiplexedStream? stream = null;
        Exception? rejected = null;
        void OnAck(long _)
        {
            entered.TrySetResult();
            release.Wait();
            try { stream!.Flush(); } catch (Exception error) { rejected = error; }
        }
        var callback = new Callback { AckHook = OnAck };
        stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), 1,
            new MultiplexedStreamOptions
            {
                AckCallback = callback,
                Options = CreateDefaultOptions() with { CallbackMaxWaitTime = TimeSpan.FromMilliseconds(20) },
            });
        Task? dispose = null;
        try
        {
            stream.IngestRecord("{}");
            stream.Flush();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Run(stream.Close).WaitAsync(TimeSpan.FromSeconds(10));
            var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            dispose = Task.Run(() => { disposing.TrySetResult(); stream.Dispose(); });
            await disposing.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(100);
            Assert.That(dispose.IsCompleted, Is.False);
        }
        finally
        {
            release.Set();
            if (dispose is not null) await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            else stream.Dispose();
        }
        Assert.That(rejected, Is.TypeOf<ZerobusException>());
        Assert.That(((ZerobusException)rejected!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
    }

    // Hang guard only: collects until the callback is gone, with a generous deadline.
    private static async Task AssertCollectedAsync(WeakReference weakCallback, string becauseMessage)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (weakCallback.IsAlive && DateTime.UtcNow < deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }
        Assert.That(weakCallback.IsAlive, Is.False, becauseMessage);
    }
}
