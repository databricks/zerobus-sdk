#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using System.Diagnostics;
using System.Reflection;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

/// <summary>
/// Cancellation stops the wait for scheduled operations except recreate, which
/// returns its result. Canceling an ingest wait does not un-queue the record.
/// </summary>
[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class CancellationTests : IntegrationTestBase
{
    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Instance;
    private static StreamAuth HeadersAuth() => StreamAuth.Headers(new TestHeadersProvider());

    [Test]
    public async Task CreateAsync_PreCanceledToken_CancelsWithoutReachingServer()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("never_created")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var task = sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions(), cts.Token);

        Assert.That(task.IsCanceled, Is.True);
        Assert.CatchAsync<OperationCanceledException>(async () => await task);
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Is.Empty,
            "a pre-canceled token must not start the native create");
    }

    [Test]
    public async Task CreateAsync_CancelWhileServerDelays_DeliveredStreamIsDisposed()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("cancelled_midflight", delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();

        var createTask = sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions(), cts.Token);
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "the native create must reach the server");
        cts.Cancel();

        Assert.CatchAsync<OperationCanceledException>(async () => await createTask);

        // The native create still delivers a stream; the wrapper must dispose it, closing its gRPC call.
        await WaitForActiveStreamsAsync(fixture.MockServer, 0,
            "the stream delivered to the canceled create must be disposed");
    }

    [Test]
    public async Task IngestAsync_PreCanceledToken_CancelsWithoutWriting([Values] bool json)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("cancelled_ingest")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await using var stream = json
            ? await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), HeadersAuth(), CreateDefaultOptions())
            : null;
        await using var proto = json ? null : await sdk.CreateStreamAsync(
            CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        var task = json ? stream!.IngestRecordAsync("{\"id\": 1}", cts.Token)
            : proto!.IngestRecordAsync("proto-payload"u8.ToArray(), cts.Token);
        Assert.That(task.IsCanceled, Is.True);
        Assert.CatchAsync<OperationCanceledException>(async () => await task);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero, "a pre-canceled token must not queue the record");
    }

    [Test]
    public async Task WaitOrFlushAsync_CancelWhileAckDelayed_RecordStillDurable([Values] bool flush)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("cancelled_wait"), MockResponses.RecordAckResponse(0, delayMs: 1000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(
            CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        var offset = await stream.IngestRecordAsync("proto-payload"u8.ToArray());
        using var cts = new CancellationTokenSource();
        var wait = flush ? stream.FlushAsync(cts.Token) : stream.WaitForOffsetAsync(offset, cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await wait);
        // The native operation continues and the record is acknowledged once.
        if (flush) stream.Flush();
        else stream.WaitForOffset(offset);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task CloseAsync_CanceledWaitingForSyncFlush_DoesNotStartClose()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("close_lock"), MockResponses.RecordAckResponse(0, delayMs: 4000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        var lifetimeLock = (ReaderWriterLockSlim)typeof(ZerobusStream).GetField("_lifetimeLock", Private)!.GetValue(stream)!;
        var flush = Task.Run(stream.Flush);
        Assert.That(SpinWait.SpinUntil(() => lifetimeLock.CurrentReadCount > 0, TimeSpan.FromSeconds(3)), Is.True,
            "sync flush must hold the read lock");
        using var cts = new CancellationTokenSource();
        var close = Task.Run(() => stream.CloseAsync(cts.Token));
        Assert.That(SpinWait.SpinUntil(() => lifetimeLock.WaitingWriteCount > 0, TimeSpan.FromSeconds(3)), Is.True,
            "async close must wait for the write lock");
        cts.Cancel();
        await flush.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.CatchAsync<OperationCanceledException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.That(typeof(ZerobusStream).GetField("_pendingClose", Private)!.GetValue(stream), Is.Null,
            "cancellation while waiting for the lock must not start close");
    }

    [Test]
    public async Task CloseAsync_CancelWhileAckDelayed_DisposeWaitsForNativeClose(
        [Values] bool disposeAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("cancelled_close"), MockResponses.RecordAckResponse(0, delayMs: 1000)]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        var sinceIngest = Stopwatch.StartNew();
        await stream.IngestRecordAsync("proto-payload"u8.ToArray());
        using var cts = new CancellationTokenSource();

        var closeTask = stream.CloseAsync(cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await closeTask);

        // The native close continues. Dispose must wait for it before it frees the stream, so it cannot
        // return before the delayed ack arrives, and then the server has seen the record and the stream end.
        // The bound turns a regression into a failure, not a hang.
        var dispose = Task.Run(async () =>
        {
            if (disposeAsync) await stream.DisposeAsync();
            else stream.Dispose();
        });
        Assert.DoesNotThrowAsync(async () => await dispose.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.That(sinceIngest.Elapsed, Is.GreaterThanOrEqualTo(TimeSpan.FromMilliseconds(900)),
            "Dispose returned before the delayed ack");
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "the closed stream must end");
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task DisposeAsync_AfterCanceledFlush_DoesNotBlockCallingThread()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("async_dispose"), MockResponses.RecordAckResponse(0, delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        using var cts = new CancellationTokenSource();
        var flush = stream.FlushAsync(cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await flush.WaitAsync(TimeSpan.FromSeconds(10)));

        var elapsed = await Task.Run(async () =>
        {
            var watch = Stopwatch.StartNew();
            var disposal = stream.DisposeAsync();
            var callDuration = watch.Elapsed;
            await disposal;
            return callDuration;
        }).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(elapsed, Is.LessThan(TimeSpan.FromSeconds(1)), "DisposeAsync blocked during canceled native flush");
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task SyncRecreate_TwoStreamsOfOneSdk_RunConcurrently()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("recreate_source_1"),
            MockResponses.CreateStreamResponse("recreate_source_2"),
            MockResponses.CreateStreamResponse("recreated_1", delayMs: 5000),
            MockResponses.CreateStreamResponse("recreated_2", delayMs: 5000),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var first = sdk.CreateStream(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        using var second = sdk.CreateStream(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        first.Close();
        second.Close();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "the closed source streams must end");

        var recreates = new[] { first, second }
            .Select(source => Task.Run(() => sdk.RecreateStream(source)))
            .ToArray();
        // Each response waits 5 s, so a recreate that waited for the other would arrive late.
        var watch = Stopwatch.StartNew();
        while (fixture.MockServer.GetActiveEphemeralStreamCount() < 2 && watch.Elapsed < TimeSpan.FromSeconds(4))
            await Task.Delay(50);
        Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(2),
            "a recreate must not wait for another recreate of the same SDK");

        foreach (var replacement in await Task.WhenAll(recreates).WaitAsync(TimeSpan.FromSeconds(15)))
            replacement.Dispose();
    }

    [Test]
    public async Task Recreate_SameSourceConcurrently_RejectsSecondBeforeNativeCall([Values] bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("claimed_source"),
             MockResponses.CreateStreamResponse("claimed_replacement", delayMs: 1500)]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new TestHeadersProvider().GetHeaders());
        await using var source = await sdk.CreateStreamAsync(
            CreateTableProperties(), StreamAuth.Headers(provider), CreateDefaultOptions());
        await source.CloseAsync();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "source must close first");

        var first = useAsync ? sdk.RecreateStreamAsync(source) : Task.Run(() => sdk.RecreateStream(source));
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "the first recreate must reach the server");
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(async () => await sdk.RecreateStreamAsync(source))
                : Assert.Throws<ZerobusException>(() => sdk.RecreateStream(source));
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.RawMessage, Is.EqualTo("The source stream is already claimed for recreation."));
            Assert.That(first.IsCompleted, Is.False, "the second recreate must fail without waiting for the first");
        }
        finally
        {
            await using var replacement = await first.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(provider.CallCount, Is.EqualTo(2), "only source creation and one native recreate may run");
        }
    }

    [Test]
    public async Task RecreateAsync_CancelAfterScheduling_ReturnsUsableStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("recreate_source"),
            MockResponses.CreateStreamResponse("cancelled_recreate", delayMs: 2000),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var source = await sdk.CreateStreamAsync(
            CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await source.CloseAsync();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "the closed source stream must end");
        using var cts = new CancellationTokenSource();

        var recreateTask = sdk.RecreateStreamAsync(source, cts.Token);
        // Cancel only once the native recreate has reached the server.
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "the native recreate must reach the server");
        cts.Cancel();

        await using var replacement = await recreateTask.WaitAsync(TimeSpan.FromSeconds(10));
        await replacement.IngestRecordAsync("record"u8.ToArray());
        await replacement.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
        Assert.DoesNotThrowAsync(async () => await source.DisposeAsync());
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Recreate_WaitingForClose_CanceledOrSdkDisposedBeforeScheduling(bool disposeSdk)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("waiting_source"), MockResponses.RecordAckResponse(0, delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var source = await sdk.CreateStreamAsync(
            CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await source.IngestRecordAsync("record"u8.ToArray());
        var close = source.CloseAsync();
        Assert.That(close.IsCompleted, Is.False, "the close must still be pending");
        using var cts = new CancellationTokenSource();
        var recreate = sdk.RecreateStreamAsync(source, cts.Token);
        Assert.That(recreate.IsCompleted, Is.False, "recreate must wait for close");

        if (disposeSdk)
        {
            sdk.Dispose();
            await close.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.ThrowsAsync<ObjectDisposedException>(async () => await recreate.WaitAsync(TimeSpan.FromSeconds(10)));
        }
        else
        {
            cts.Cancel();
            // The canceled recreate must not wait for the source close to end.
            Assert.CatchAsync<OperationCanceledException>(async () => await recreate.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(close.IsCompleted, Is.False, "the recreate must stop before the source close ends");
            await close.WaitAsync(TimeSpan.FromSeconds(10));
        }
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "no replacement must be created");
        if (!disposeSdk)
        {
            await using var replacement = await sdk.RecreateStreamAsync(source).WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Test]
    public async Task Recreate_SourceDisposedAfterScheduling_ReturnsReplacement([Values] bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("handoff_source"),
             MockResponses.CreateStreamResponse("handoff_replacement", delayMs: 1500),
             MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var source = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await source.CloseAsync();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "source must close first");
        var recreate = useAsync ? sdk.RecreateStreamAsync(source) : Task.Run(() => sdk.RecreateStream(source));
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "replacement must reach the server");
        await Task.Run(source.Dispose).WaitAsync(TimeSpan.FromSeconds(10));
        await using var replacement = await recreate.WaitAsync(TimeSpan.FromSeconds(10));
        await replacement.IngestRecordAsync("record"u8.ToArray());
        await replacement.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task SyncClose_LaterCallsWaitForClose()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("sync_close"), MockResponses.RecordAckResponse(0, delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(
            CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        var close = Task.Run(stream.Close);
        var pendingClose = typeof(ZerobusStream).GetField("_pendingClose", Private)!;
        Assert.That(SpinWait.SpinUntil(() => pendingClose.GetValue(stream) != null, TimeSpan.FromSeconds(3)), Is.True,
            "sync close must start");
        Assert.That(close.IsCompleted, Is.False, "sync close must be pending");
        var join = stream.CloseAsync();
        var ingest = stream.IngestRecordAsync("after-close"u8.ToArray());
        Task[] syncCalls = [Task.Run(stream.IsClosed), Task.Run(stream.Flush)];
        await Task.Delay(300);
        Assert.That(join.IsCompleted, Is.False, "async close must join the sync close");
        Assert.That(ingest.IsCompleted, Is.True, "ingest must be rejected before the sync close completes");
        Assert.That(syncCalls.Any(t => t.IsCompleted), Is.False, "sync calls must wait for the sync close");
        await close.WaitAsync(TimeSpan.FromSeconds(10));
        await join.WaitAsync(TimeSpan.FromSeconds(10));
        var rejected = Assert.ThrowsAsync<ZerobusException>(async () => await ingest.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.That(rejected!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        Assert.That(SpinWait.SpinUntil(() => syncCalls.All(t => t.IsCompleted), TimeSpan.FromSeconds(10)), Is.True);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task Close_RetryAfterFailureBeforeNativeClose_ClosesStream([Values] bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("close_target"), MockResponses.CreateStreamResponse("close_caller")]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var target = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await using var caller = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        var error = await CloseOnNativeWorkerAsync(caller, target);
        Assert.That((error as ZerobusException)?.ErrorCode, Is.EqualTo(ZerobusErrorCode.Panic), $"{error}");
        Assert.That(target.IsClosed(), Is.False);
        if (useAsync) await target.CloseAsync(); else target.Close();
        Assert.That(target.IsClosed(), Is.True, "the retry must reach the native close");
    }

    [Test]
    [NonParallelizable]
    public async Task Dispose_LateWaiterOfFailedClose_LogsUnobservedRetryFailure()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("close_target"), MockResponses.CreateStreamResponse("close_caller")]);
        using var sdk = CreateDefaultSdk(fixture);
        // The record is never acked, so the retried close fails on the flush timeout.
        var options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(500) };
        await using var target = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), options);
        await using var caller = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await target.IngestRecordAsync("record"u8.ToArray());
        Assert.That(await CloseOnNativeWorkerAsync(caller, target), Is.InstanceOf<ZerobusException>());
        var failed = (Task)typeof(ZerobusStream).GetField("_pendingClose", Private)!.GetValue(target)!;
        using var cts = new CancellationTokenSource();
        var retry = target.CloseAsync(cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await retry);
        // A waiter of the failed close that resumes only now must not mark the retry as observed.
        var late = (Task)typeof(ZerobusStream).GetMethod("ObserveCloseAsync", Private)!.Invoke(target, [failed, CancellationToken.None])!;
        Assert.CatchAsync<ZerobusException>(async () => await late);
        using var listener = new DisposeFailureListener();
        Assert.DoesNotThrow(target.Dispose);
        target.Dispose();
        Assert.That(listener.Count, Is.EqualTo(1), "the unobserved retry failure must be logged once");
    }

    [Test]
    public async Task CanceledRead_AfterFailedCloseWait_DoesNotStartNativeCall()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("cancel_after_close"), MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        var close = new TaskCompletionSource(
            new System.Runtime.CompilerServices.StrongBox<int>(1), TaskCreationOptions.RunContinuationsAsynchronously);
        typeof(ZerobusStream).GetField("_pendingClose", Private)!.SetValue(stream, close.Task);
        var lifetimeLock = (ReaderWriterLockSlim)typeof(ZerobusStream).GetField("_lifetimeLock", Private)!.GetValue(stream)!;
        using var cts = new CancellationTokenSource();
        var canceled = stream.GetUnackedRecordsAsync(cts.Token);
        lifetimeLock.EnterWriteLock();
        // A close that fails before the native close leaves the stream open; the call resumes and waits for the lock.
        close.SetException(new InvalidOperationException("close failed"));
        Assert.That(SpinWait.SpinUntil(() => lifetimeLock.WaitingReadCount > 0, TimeSpan.FromSeconds(10)), Is.True);
        cts.Cancel();
        lifetimeLock.ExitWriteLock();
        Assert.CatchAsync<OperationCanceledException>(async () => await canceled.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.That(SpinWait.SpinUntil(() => lifetimeLock.WaitingReadCount == 0 && lifetimeLock.CurrentReadCount == 0,
            TimeSpan.FromSeconds(10)), Is.True);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(0UL));
        Assert.That(await stream.IngestRecordAsync("next"u8.ToArray()), Is.EqualTo(0));
    }

    // Closes target inside a native async callback of caller. That callback runs on a native
    // runtime worker, where the native close fails before it starts. Returns the close error.
    private static async Task<Exception?> CloseOnNativeWorkerAsync(ZerobusStream caller, ZerobusStream target)
    {
        var closed = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handle = default(GCHandle);
        BoolAsyncCallback callback = (_, _, _) =>
        {
            try { target.Close(); closed.TrySetResult(null); }
            catch (Exception ex) { closed.TrySetResult(ex); }
            finally { handle.Free(); }
        };
        // Roots the callback until native code calls it; the callback frees the handle.
        handle = GCHandle.Alloc(callback);
        var ptr = (IntPtr)typeof(ZerobusStream).GetField("_ptr", Private)!.GetValue(caller)!;
        var result = CResult.Create();
        if (!NativeMethods.StreamFlushAsync(ptr, callback, IntPtr.Zero, ref result))
        {
            handle.Free();
            Assert.Fail("the native flush was not scheduled");
        }
        return await closed.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task CloseAsync_ConcurrentWaiters_AllReceiveFailure()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("concurrent_close_failure"),
             MockResponses.RecordAckResponse(0, delayMs: 3000)]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(500) };
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), options);
        await stream.IngestRecordAsync("record"u8.ToArray());
        var first = stream.CloseAsync();
        var second = stream.CloseAsync();
        Assert.That(first.IsCompleted, Is.False, "both callers must join the pending close");
        Assert.That(second.IsCompleted, Is.False);
        var error = Assert.ThrowsAsync<ZerobusException>(async () => await first);
        var joinedError = Assert.ThrowsAsync<ZerobusException>(async () => await second);
        Assert.That(joinedError!.ErrorCode, Is.EqualTo(error!.ErrorCode));
        Assert.DoesNotThrowAsync(async () => await stream.CloseAsync());
        Assert.DoesNotThrow(() => stream.Close());
    }

    [Test]
    public async Task CloseAsync_Pending_CancelsCallsWaitingBehindIt()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("cancel_behind_close"), MockResponses.RecordAckResponse(0, delayMs: 3000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        var close = stream.CloseAsync();
        using var cts = new CancellationTokenSource();
        var rejected = new Task[]
        {
            stream.IngestRecordAsync("behind"u8.ToArray()),
            stream.IngestRecordAsync("{}"),
            stream.IngestRecordsAsync(new byte[][] { [1] }),
            stream.IngestRecordsAsync(new[] { "{}" }),
            stream.IngestAvroRecordAsync([1], CancellationToken.None),
            stream.IngestAvroRecordsAsync([[1]], CancellationToken.None),
        };
        foreach (var call in rejected)
        {
            var error = Assert.ThrowsAsync<ZerobusException>(async () => await call.WaitAsync(TimeSpan.FromSeconds(1)));
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        }
        await Task.Run(() =>
        {
            Assert.Throws<ZerobusException>(() => stream.IngestRecord("{}"));
            Assert.Throws<ZerobusException>(() => stream.IngestRecord(new byte[] { 1 }));
            Assert.Throws<ZerobusException>(() => stream.IngestRecord(new ReadOnlySpan<byte>(new byte[] { 1 })));
            Assert.Throws<ZerobusException>(() => stream.IngestRecords(new[] { "{}" }));
            Assert.Throws<ZerobusException>(() => stream.IngestRecords(new byte[][] { [1] }));
            Assert.Throws<ZerobusException>(() => stream.IngestAvroRecord(new byte[] { 1 }));
            Assert.Throws<ZerobusException>(() => stream.IngestAvroRecords([[1]]));
        }).WaitAsync(TimeSpan.FromSeconds(1));
        Task[] behind = [stream.GetUnackedRecordsAsync(cts.Token), stream.FlushAsync(cts.Token), stream.WaitForOffsetAsync(0, cts.Token)];
        Assert.That(behind.Any(t => t.IsCompleted), Is.False, "the calls must wait for the pending close");
        cts.Cancel();
        foreach (var call in behind)
            Assert.CatchAsync<OperationCanceledException>(async () => await call.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.That(close.IsCompleted, Is.False, "cancellation must not wait for the close");
        await close.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task CloseAsync_Retry_DropsFinishedWaits()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("close_retries"), MockResponses.RecordAckResponse(0, delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        for (var attempt = 0; attempt < 4; attempt++)
        {
            using var cts = new CancellationTokenSource();
            var close = stream.CloseAsync(cts.Token);
            Assert.That(close.IsCompleted, Is.False, "the close must still be pending");
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await close);
        }
        var waits = (List<Task>)typeof(ZerobusStream).GetField("_closeWaits", Private)!.GetValue(stream)!;
        Assert.That(waits, Has.Count.EqualTo(1), "finished close waits must not accumulate");
        await stream.CloseAsync().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task CanceledClose_LaterCallsWaitForClose()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("exclusive_close"), MockResponses.RecordAckResponse(0, delayMs: 2000),
             MockResponses.RecordAckResponse(1)]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromSeconds(4) };
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), options);
        var sinceIngest = Stopwatch.StartNew();
        await stream.IngestRecordAsync("record"u8.ToArray());
        using var cts = new CancellationTokenSource();
        var canceledClose = stream.CloseAsync(cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await canceledClose.WaitAsync(TimeSpan.FromSeconds(10)));

        var ingest = stream.IngestRecordAsync("after-close"u8.ToArray());
        var join = stream.CloseAsync();
        await Task.Delay(300);
        Assert.That(ingest.IsCompleted, Is.True, "ingest must be rejected before the native close completes");
        Assert.That(join.IsCompleted, Is.False, "the second close must join the first");
        var rejected = Assert.ThrowsAsync<ZerobusException>(async () => await ingest.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.That(rejected!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        await join.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(sinceIngest.Elapsed, Is.GreaterThanOrEqualTo(TimeSpan.FromMilliseconds(1700)));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task CanceledIngest_AfterScheduling_StillWritesOnce()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("inflight_ingest"), MockResponses.RecordAckResponse(0, delayMs: 2000),
             MockResponses.RecordAckResponse(1)]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { MaxInflightRequests = 1 };
        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), options);
        await stream.IngestRecordAsync("first"u8.ToArray());
        using var cts = new CancellationTokenSource();
        var second = stream.IngestRecordAsync("second"u8.ToArray(), cts.Token);
        await Task.Delay(100);
        Assert.That(second.IsCompleted, Is.False, "the inflight limit must hold the second ingest");
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await second.WaitAsync(TimeSpan.FromSeconds(10)));
        // A flush snapshots records already queued; the blocked ingest is not yet
        // in that snapshot. Wait until the mock receives it before flushing.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (fixture.MockServer.GetWriteCount() < 2 && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2UL));
        await stream.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2UL));
    }

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    [NonParallelizable]
    public async Task CanceledClose_FailureIsObservedOrLogged(bool observeCloseFirst, bool disposeAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("failed_close"), MockResponses.RecordAckResponse(0, delayMs: 3000)]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(500) };
        var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), options);
        await stream.IngestRecordAsync("record"u8.ToArray());
        using var cts = new CancellationTokenSource();
        var first = stream.CloseAsync(cts.Token);
        cts.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await first.WaitAsync(TimeSpan.FromSeconds(10)));

        if (observeCloseFirst)
            Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync().WaitAsync(TimeSpan.FromSeconds(10)));

        using var listener = new DisposeFailureListener();
        var dispose = Task.Run(async () =>
        {
            if (disposeAsync) await stream.DisposeAsync();
            else stream.Dispose();
        });
        await dispose.WaitAsync(TimeSpan.FromSeconds(10));
        await stream.DisposeAsync();
        stream.Dispose();
        Assert.That(listener.Count, Is.EqualTo(observeCloseFirst ? 0 : 1));
        Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
    }

    [TestCase(false)]
    [TestCase(true)]
    [NonParallelizable]
    public async Task Dispose_FailedStream_LogsCloseFailure(bool asynchronous)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("dispose_failed"),
             MockResponses.ErrorResponse(Grpc.Core.StatusCode.InvalidArgument, "record rejected")]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateStreamAsync(CreateTableProperties(), HeadersAuth(), CreateDefaultOptions());
        await stream.IngestRecordAsync("record"u8.ToArray());
        Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync());
        using var listener = new DisposeFailureListener();
        if (asynchronous) await stream.DisposeAsync(); else stream.Dispose();
        await stream.DisposeAsync();
        Assert.That(listener.Count, Is.EqualTo(1));
    }

    private sealed class DisposeFailureListener : TraceListener
    {
        private int _count;
        internal int Count => Volatile.Read(ref _count);
        internal DisposeFailureListener() => Trace.Listeners.Add(this);
        public override void Write(string? message)
        {
            if (message?.Contains("Zerobus stream close failed during disposal", StringComparison.Ordinal) == true)
                Interlocked.Increment(ref _count);
        }
        public override void WriteLine(string? message) => Write(message);
        protected override void Dispose(bool disposing)
        {
            Trace.Listeners.Remove(this);
            base.Dispose(disposing);
        }
    }
}

#pragma warning restore ZEROBUS0001
