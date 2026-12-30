using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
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
    public async Task AsyncMultiplexedCallFromAckCallbackCompletesAfterCallbackReturns()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        JsonZerobusMultiplexedStream? stream = null;
        var callbackFlush = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockingCall = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callback = new Callback
        {
            AckHook = _ =>
            {
                try { stream!.Flush(); }
                catch (Exception ex) { blockingCall.TrySetResult(ex); }
                callbackFlush.TrySetResult(stream!.FlushAsync());
            },
        };
        stream = await sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), 1,
            new MultiplexedStreamOptions { AckCallback = callback });

        await stream.IngestRecordAsync("{}").WaitAsync(TimeSpan.FromSeconds(10));
        await stream.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        var asyncFlush = await callbackFlush.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await asyncFlush.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(await blockingCall.Task.WaitAsync(TimeSpan.FromSeconds(10)), Is.TypeOf<ZerobusException>());
        Assert.That(((ZerobusException)await blockingCall.Task).ErrorCode,
            Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task AsyncCloseFromAckCallbackDoesNotDeadlockWithBlockingUnackedRead()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        JsonZerobusMultiplexedStream? stream = null;
        using var releaseCallback = new ManualResetEventSlim();
        var callbackEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callbackClose = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callback = new Callback
        {
            AckHook = _ =>
            {
                callbackEntered.TrySetResult();
                releaseCallback.Wait();
                callbackClose.TrySetResult(stream!.CloseAsync());
            },
        };
        stream = await sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), 1,
            new MultiplexedStreamOptions
            {
                AckCallback = callback,
                // The close waits for this callback, which the test releases later.
                Options = CreateDefaultOptions() with { CallbackMaxWaitTime = TimeSpan.FromSeconds(30) },
            });

        try
        {
            await stream.IngestRecordAsync("{}").WaitAsync(TimeSpan.FromSeconds(10));
            await callbackEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var unackedTask = Task.Run(stream.GetUnackedRecords);
            var nativeCloseStarted = await Task.Run(() =>
                SpinWait.SpinUntil(stream.IsClosed, TimeSpan.FromSeconds(10)));
            Assert.That(nativeCloseStarted, Is.True, "GetUnackedRecords did not start its native close");
            releaseCallback.Set();

            Assert.That(await unackedTask.WaitAsync(TimeSpan.FromSeconds(10)), Is.Empty);
            var asyncClose = await callbackClose.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await asyncClose.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(stream.IsClosed(), Is.True);
            Assert.That(await stream.GetUnackedRecordsAsync(), Is.Empty);
        }
        finally
        {
            releaseCallback.Set();
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task AsyncCreatePermissionDenied_ReleasesAuthBridgeAndAckCallback(bool federated)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.ErrorResponse(StatusCode.PermissionDenied, "stream open rejected")]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new TestHeadersProvider();
        Func<string> supplier = () => "idp-token";
        var auth = federated ? StreamAuth.Federated(supplier) : StreamAuth.Headers(provider);

        // The headers create reaches the mock and gets its non-retryable PermissionDenied;
        // the federated create fails first, with a retryable token-exchange error.
        var expected = Throws.InstanceOf<ZerobusException>()
            .With.Property(nameof(ZerobusException.ErrorCode))
            .EqualTo(federated ? ZerobusErrorCode.TokenFetch : ZerobusErrorCode.CreateStream)
            .And.Property(nameof(ZerobusException.GrpcCode)).EqualTo(federated ? null : (int?)7)
            .And.Property(nameof(ZerobusException.IsRetryable)).EqualTo(federated);
        var weakCallback = await CreateMuxAndFailAsync(sdk, auth, expected);
#if DEBUG
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
#endif
        await AssertCollectedAsync(weakCallback, "The failed mux create retained its ack callback.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> CreateMuxAndFailAsync(
        ZerobusSdk sdk, StreamAuth auth, NUnit.Framework.Constraints.IResolveConstraint expected)
    {
        var callback = new Callback();
        var weakCallback = new WeakReference(callback);
        var options = new MultiplexedStreamOptions
        {
            AckCallback = callback,
            Options = CreateDefaultOptions() with { Recovery = false },
        };
        var create = sdk.CreateJsonMultiplexedStreamAsync(new TableProperties(TestTableName), auth, 1, options);
        Assert.That(async () => await create.WaitAsync(TimeSpan.FromSeconds(10)), expected);
        return weakCallback;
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
