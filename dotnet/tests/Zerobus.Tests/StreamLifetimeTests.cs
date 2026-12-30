#if DEBUG
#pragma warning disable ZEROBUS0001 // Exercise both stream implementations.
using System.Reflection;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamLifetimeTests
{
    private static readonly IntPtr FakeHandle = new(42);

    [Test]
    public async Task CloseAndDispose_ReportOrLogFailureAndFreeOnce(
        [Values] bool arrow,
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method,
        [Values] bool failure)
    {
        var closed = false;
        var frees = 0;
        var syncCloses = 0;
        var asyncCloses = 0;
        var nativeCloseCalls = 0;
        ReaderWriterLockSlim? lifetimeLock = null;
        // Close and free run outside the write lock, so a callback cannot deadlock.
        void AssertUnlocked() => Assert.That(lifetimeLock?.IsWriteLockHeld ?? false, Is.False);
        CResult Result(IntPtr ptr, bool async)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            AssertUnlocked();
            if (async) asyncCloses++; else syncCloses++;
            closed = true;
            nativeCloseCalls++;
            return new CResult { Success = !failure || nativeCloseCalls > 1, ErrorCode = 8, GrpcCode = 7, IsRetryable = false };
        }
        bool IsClosed(IntPtr ptr)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            return closed;
        }
        void Free(IntPtr ptr)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            AssertUnlocked();
            frees++;
        }

        InstallHooks(arrow, ptr => Result(ptr, false), ptr => Result(ptr, true), IsClosed, Free);
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        lifetimeLock = LockOf(stream);
        async Task Invoke()
        {
            switch (stream, method)
            {
                case (ZerobusStream s, "Close"): s.Close(); break;
                case (ZerobusStream s, "CloseAsync"): await s.CloseAsync(); break;
                case (ZerobusStream s, "Dispose"): s.Dispose(); break;
                case (ZerobusStream s, "DisposeAsync"): await s.DisposeAsync(); break;
                case (ZerobusArrowStream s, "Close"): s.Close(); break;
                case (ZerobusArrowStream s, "CloseAsync"): await s.CloseAsync(); break;
                case (ZerobusArrowStream s, "Dispose"): s.Dispose(); break;
                case (ZerobusArrowStream s, "DisposeAsync"): await s.DisposeAsync(); break;
                default: throw new InvalidOperationException();
            }
        }

        try
        {
            if (failure && (arrow || !method.StartsWith("Dispose")))
            {
                var error = Assert.ThrowsAsync<ZerobusException>(async () => await Invoke());
                Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
                Assert.That(error.IsRetryable, Is.False);
                Assert.That(error.GrpcCode, Is.EqualTo(7));
            }
            else await Invoke();

            Assert.That(syncCloses, Is.EqualTo(method.EndsWith("Async") ? 0 : 1));
            Assert.That(asyncCloses, Is.EqualTo(method.EndsWith("Async") ? 1 : 0));
            Assert.That(frees, Is.EqualTo(method.StartsWith("Dispose") ? 1 : 0));
            await ((IAsyncDisposable)stream).DisposeAsync();
            ((IDisposable)stream).Dispose();
            Assert.That(frees, Is.EqualTo(1));
            var expectedCloseCalls = failure && !method.StartsWith("Dispose") ? 2 : 1;
            Assert.That(syncCloses + asyncCloses, Is.EqualTo(expectedCloseCalls));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task AlreadyClosed_FirstCloseOrDisposeRunsNativeClose(
        [Values] bool arrow,
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method,
        [Values] bool failure)
    {
        var closes = 0;
        var frees = 0;
        CResult Close(IntPtr _)
        {
            closes++;
            return new CResult { Success = !failure || closes > 1, ErrorCode = 8, GrpcCode = 7, IsRetryable = false };
        }
        InstallHooks(arrow, Close, Close, _ => true, _ => frees++);
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        async Task Invoke()
        {
            if (method == "Close")
            {
                if (stream is ZerobusStream grpc) grpc.Close(); else ((ZerobusArrowStream)stream).Close();
            }
            else if (method == "CloseAsync")
            {
                if (stream is ZerobusStream grpc) await grpc.CloseAsync(); else await ((ZerobusArrowStream)stream).CloseAsync();
            }
            else if (method == "Dispose") ((IDisposable)stream).Dispose();
            else await ((IAsyncDisposable)stream).DisposeAsync();
        }
        try
        {
            if (failure && (arrow || !method.StartsWith("Dispose")))
            {
                var error = Assert.ThrowsAsync<ZerobusException>(async () => await Invoke());
                Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
                Assert.That(error.IsRetryable, Is.False);
            }
            else await Invoke();
            Assert.That(closes, Is.EqualTo(1));
            await ((IAsyncDisposable)stream).DisposeAsync();
            Assert.That(closes, Is.EqualTo(failure && !method.StartsWith("Dispose") ? 2 : 1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task ObservedCloseFailure_RetriesNativeCloseEvenWhenClosed([Values] bool arrow, [Values] bool asyncClose)
    {
        var closes = 0;
        CResult Close(IntPtr _) => new() { Success = ++closes > 1, ErrorCode = 8, GrpcCode = 7 };
        InstallHooks(arrow, Close, Close, _ => true, _ => { });
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        async Task CloseStream()
        {
            if (stream is ZerobusStream grpc)
            {
                if (asyncClose) await grpc.CloseAsync(); else grpc.Close();
            }
            else
            {
                var flight = (ZerobusArrowStream)stream;
                if (asyncClose) await flight.CloseAsync(); else flight.Close();
            }
        }
        try
        {
            Assert.ThrowsAsync<ZerobusException>(async () => await CloseStream());
            await CloseStream();
            Assert.That(closes, Is.EqualTo(2));
            await ((IAsyncDisposable)stream).DisposeAsync();
            Assert.That(closes, Is.EqualTo(2));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task Dispose_DoesNotReportObservedCloseFailureAgain(
        [Values] bool arrow, [Values] bool asyncClose, [Values] bool asyncDispose)
    {
        var table = $"metrics.unit.observed_close_{Guid.NewGuid():N}";
        using var listener = new MetricListener(table, "zerobus.client.errors");
        var closes = 0;
        var frees = 0;
        CResult FailedClose(IntPtr ptr)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            closes++;
            return new CResult { Success = false, ErrorCode = 8, GrpcCode = 7 };
        }
        InstallHooks(arrow, FailedClose, FailedClose, _ => true, _ => frees++);
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        LifetimeOf(stream).RegisterMetrics(table, "json", _ => new StreamStats(0, null, 0, null));

        try
        {
            var closeError = Assert.ThrowsAsync<ZerobusException>(async () => await CloseStreamAsync(stream, asyncClose));
            Assert.That(closeError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
            Assert.That(closeError.GrpcCode, Is.EqualTo(7));

            Assert.DoesNotThrowAsync(async () => await DisposeStreamAsync(stream, asyncDispose));
            Assert.That(closes, Is.EqualTo(2));
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(listener.Snapshot().Sum(measurement => measurement.Value), Is.EqualTo(1));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task Dispose_ReportsDifferentFailureAfterObservedCloseFailure(
        [Values] bool arrow, [Values] bool asyncClose, [Values] bool asyncDispose)
    {
        var table = $"metrics.unit.different_close_{Guid.NewGuid():N}";
        using var listener = new MetricListener(table, "zerobus.client.errors");
        var closes = 0;
        var frees = 0;
        CResult FailedClose(IntPtr ptr)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            closes++;
            return new CResult { Success = false, ErrorCode = 8, GrpcCode = closes == 1 ? 7 : 6 };
        }
        InstallHooks(arrow, FailedClose, FailedClose, _ => true, _ => frees++);
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        LifetimeOf(stream).RegisterMetrics(table, "json", _ => new StreamStats(0, null, 0, null));

        try
        {
            var closeError = Assert.ThrowsAsync<ZerobusException>(async () => await CloseStreamAsync(stream, asyncClose));
            Assert.That(closeError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
            Assert.That(closeError.GrpcCode, Is.EqualTo(7));

            if (arrow)
            {
                var disposeError = Assert.ThrowsAsync<ZerobusException>(
                    async () => await DisposeStreamAsync(stream, asyncDispose));
                Assert.That(disposeError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
                Assert.That(disposeError.GrpcCode, Is.EqualTo(6));
            }
            else
            {
                Assert.DoesNotThrowAsync(async () => await DisposeStreamAsync(stream, asyncDispose));
            }

            Assert.That(closes, Is.EqualTo(2));
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(listener.Snapshot().Sum(measurement => measurement.Value), Is.EqualTo(2));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task PendingClose_RejectWaitAndCancelReleaseLease([Values("reject", "wait", "cancel")] string mode)
    {
        var closeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => true, _ => { },
            _ => closeGate.Task, _ => { }, throwDisposeFailure: false);
        var lease = new CountingLease();
        var invoked = 0;
        using var cts = new CancellationTokenSource();
        var closing = lifetime.CloseAsync(CancellationToken.None);
        var ingest = lifetime.RunCancelableAsync(_ =>
        {
            invoked++;
            lease.Dispose();
            return Task.FromResult(42);
        }, cts.Token, lease, rejectDuringClose: mode == "reject");

        if (mode == "reject")
        {
            var error = Assert.ThrowsAsync<ZerobusException>(async () => await ingest);
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        }
        else if (mode == "cancel")
        {
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await ingest);
        }
        else Assert.That(ingest.IsCompleted, Is.False);

        closeGate.SetResult();
        await closing;
        if (mode == "wait") Assert.That(await ingest, Is.EqualTo(42));
        Assert.That(invoked, Is.EqualTo(mode == "wait" ? 1 : 0));
        Assert.That(lease.Disposals, Is.EqualTo(1));
        await lifetime.DisposeAsync();
    }

    private sealed class CountingLease : IDisposable
    {
        internal int Disposals { get; private set; }
        public void Dispose() => Disposals++;
    }

    [Test]
    public void FinalizerDispose_FreesWithoutClosing([Values] bool arrow)
    {
        var frees = 0;
        var syncCloses = 0;
        var asyncCloses = 0;
        CResult SyncClose(IntPtr _) { syncCloses++; return new CResult { Success = true }; }
        CResult AsyncClose(IntPtr _) { asyncCloses++; return new CResult { Success = true }; }
        void Free(IntPtr ptr) { Assert.That(ptr, Is.EqualTo(FakeHandle)); frees++; }
        InstallHooks(arrow, SyncClose, AsyncClose, _ => false, Free);

        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle, null);
        try
        {
            stream.GetType().GetMethod("Finalize", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)!
                .Invoke(stream, null);
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(syncCloses, Is.Zero);
            Assert.That(asyncCloses, Is.Zero);
        }
        finally
        {
            ((IDisposable)stream).Dispose();
            ClearHooks();
        }
    }

    [Test]
    public void DetachForRecreate_FreesOnceWithoutClosing()
    {
        var frees = 0;
        var closes = 0;
        var factories = 0;
        ReaderWriterLockSlim? lifetimeLock = null;
        NativeInterop.StreamIsClosedForTest = _ => true;
        NativeInterop.StreamCloseForTest = _ => { closes++; return new CResult { Success = true }; };
        NativeInterop.StreamCloseAsyncForTest = _ => { closes++; return new CResult { Success = true }; };
        NativeInterop.StreamFreeForTest = ptr =>
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            // Free runs outside the write lock, so an ack callback that calls the stream cannot deadlock.
            Assert.That(lifetimeLock?.IsWriteLockHeld ?? false, Is.False);
            frees++;
        };
        var stream = new ZerobusStream(FakeHandle, null);
        var disposedStream = new ZerobusStream(FakeHandle, null);
        var emptyStream = new ZerobusStream(IntPtr.Zero, null);
        try
        {
            var lifetime = LifetimeOf(stream);
            lifetimeLock = LockOf(stream);
            var replacement = new object();
            var result = lifetime.DetachForRecreate(() =>
            {
                factories++;
                Assert.That(lifetimeLock.IsWriteLockHeld, Is.False);
                Assert.That(frees, Is.Zero);
                return replacement;
            });
            Assert.That(result, Is.SameAs(replacement));
            Assert.That(factories, Is.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(closes, Is.Zero);
            Assert.That(lifetime.DetachForRecreate(() => { factories++; return replacement; }), Is.SameAs(replacement));

            lifetimeLock = LockOf(disposedStream);
            disposedStream.Dispose();
            Assert.That(LifetimeOf(disposedStream).DetachForRecreate(() => { factories++; return replacement; }), Is.SameAs(replacement));
            Assert.That(LifetimeOf(emptyStream).DetachForRecreate(() => replacement), Is.SameAs(replacement));
            Assert.That(factories, Is.EqualTo(3));
            Assert.That(frees, Is.EqualTo(2));
            Assert.That(closes, Is.EqualTo(1));
        }
        finally
        {
            stream.Dispose();
            disposedStream.Dispose();
            emptyStream.Dispose();
            ClearHooks();
        }
    }

    [Test]
    public void ArrowFinishRecreate_FreesSourceOnceAndKeepsReplacementHandle()
    {
        var source = new IntPtr(0x1001);
        var target = new IntPtr(0x2002);
        var closes = new List<IntPtr>();
        var frees = new List<IntPtr>();
        CResult Close(IntPtr ptr)
        {
            closes.Add(ptr);
            return new CResult { Success = true };
        }
        InstallHooks(arrow: true, Close, Close, _ => false, frees.Add);
        var stream = new ZerobusArrowStream(source);
        var replacement = new ZerobusArrowStream(IntPtr.Zero);
        try
        {
            stream.ClaimRecreate();
            replacement.AdoptRecreatedPointer(target, stats: null);
            stream.FinishRecreate();

            Assert.That(frees, Is.EqualTo(new[] { source }));
            Assert.That(closes, Is.Empty);
            Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
            Assert.That(replacement.IsClosed(), Is.False);
            Assert.That(LifetimeOf(replacement).GetNativePointerForCall(), Is.EqualTo(target));

            replacement.Dispose();
            Assert.That(closes, Is.EqualTo(new[] { target }));
            Assert.That(frees, Is.EqualTo(new[] { source, target }));
        }
        finally
        {
            stream.Dispose();
            replacement.Dispose();
            ClearHooks();
        }
    }

    [Test]
    public void DisposeAsync_FreesOnlyAfterAsyncCloseEnds()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => false, _ => { },
            _ => gate.Task, _ => frees++, throwDisposeFailure: false);

        var dispose = lifetime.DisposeAsync().AsTask();
        Assert.That(dispose.IsCompleted, Is.False);
        Assert.That(frees, Is.Zero);

        gate.SetException(new ZerobusException("close failed", isRetryable: false));
        Assert.DoesNotThrowAsync(async () => await dispose);
        Assert.That(frees, Is.EqualTo(1));
    }

    private static async Task CloseStreamAsync(object stream, bool asyncClose)
    {
        if (stream is ZerobusStream grpc)
        {
            if (asyncClose) await grpc.CloseAsync(); else grpc.Close();
        }
        else
        {
            var arrow = (ZerobusArrowStream)stream;
            if (asyncClose) await arrow.CloseAsync(); else arrow.Close();
        }
    }

    private static async Task DisposeStreamAsync(object stream, bool asyncDispose)
    {
        if (asyncDispose) await ((IAsyncDisposable)stream).DisposeAsync();
        else ((IDisposable)stream).Dispose();
    }

    private static ReaderWriterLockSlim LockOf(object stream) => (ReaderWriterLockSlim)typeof(StreamLifetime)
        .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(LifetimeOf(stream))!;

    private static StreamLifetime LifetimeOf(object stream) => (StreamLifetime)stream.GetType()
        .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;

    private static void InstallHooks(bool arrow, Func<IntPtr, CResult> close, Func<IntPtr, CResult> closeAsync,
        Func<IntPtr, bool> isClosed, Action<IntPtr> free)
    {
        if (arrow)
        {
            NativeArrowInterop.CloseForTest = close;
            NativeArrowInterop.CloseAsyncForTest = closeAsync;
            NativeArrowInterop.IsClosedForTest = isClosed;
            NativeArrowInterop.FreeStreamForTest = free;
        }
        else
        {
            NativeInterop.StreamCloseForTest = close;
            NativeInterop.StreamCloseAsyncForTest = closeAsync;
            NativeInterop.StreamIsClosedForTest = isClosed;
            NativeInterop.StreamFreeForTest = free;
        }
    }

    private static void ClearHooks()
    {
        NativeArrowInterop.CloseForTest = null;
        NativeArrowInterop.CloseAsyncForTest = null;
        NativeArrowInterop.IsClosedForTest = null;
        NativeArrowInterop.FreeStreamForTest = null;
        NativeInterop.StreamCloseForTest = null;
        NativeInterop.StreamCloseAsyncForTest = null;
        NativeInterop.StreamIsClosedForTest = null;
        NativeInterop.StreamFreeForTest = null;
    }
}
#endif
