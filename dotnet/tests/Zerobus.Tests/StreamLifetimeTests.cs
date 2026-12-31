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
    public async Task CloseAndDispose_ReportNativeFailureAndFreeOnce(
        [Values] bool arrow,
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method,
        [Values] bool failure)
    {
        var closed = false;
        var frees = 0;
        var syncCloses = 0;
        var asyncCloses = 0;
        ReaderWriterLockSlim? lifetimeLock = null;
        // Close and free run outside the write lock, so a callback that calls the stream cannot deadlock.
        void AssertUnlocked() => Assert.That(lifetimeLock?.IsWriteLockHeld ?? false, Is.False);
        CResult Result(IntPtr ptr, bool async)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
            AssertUnlocked();
            if (async) asyncCloses++; else syncCloses++;
            closed = true;
            return new CResult { Success = !failure, ErrorCode = 8, GrpcCode = 7, IsRetryable = false };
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
            if (failure)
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
            Assert.That(syncCloses + asyncCloses, Is.EqualTo(1));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    private static IEnumerable<TestCaseData> AlreadyClosedCases()
    {
        foreach (var method in new[] { "Close", "CloseAsync", "Dispose", "DisposeAsync" })
        {
            yield return new TestCaseData(false, method, false);
            yield return new TestCaseData(true, method, false);
            yield return new TestCaseData(true, method, true);
        }
    }

    [TestCaseSource(nameof(AlreadyClosedCases))]
    public async Task AlreadyClosed_PreservesStreamSpecificCloseBehavior(bool arrow, string method, bool failure)
    {
        var closes = 0;
        var frees = 0;
        CResult Close(IntPtr _)
        {
            closes++;
            return new CResult { Success = !failure, ErrorCode = 8, GrpcCode = 7, IsRetryable = false };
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
            if (arrow && failure)
            {
                var error = Assert.ThrowsAsync<ZerobusException>(async () => await Invoke());
                Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
                Assert.That(error.IsRetryable, Is.False);
            }
            else await Invoke();
            Assert.That(closes, Is.EqualTo(arrow ? 1 : 0));
            await ((IAsyncDisposable)stream).DisposeAsync();
            Assert.That(closes, Is.EqualTo(arrow ? 1 : 0));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally
        {
            try { await ((IAsyncDisposable)stream).DisposeAsync(); } catch { }
            ClearHooks();
        }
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
            Assert.That(closes, Is.Zero);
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

    [TestCase(false)]
    [TestCase(true)]
    public async Task Close_ProbeFailureIsReportedBeforeNativeAdmission(bool async)
    {
        var fail = true;
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle,
            _ => fail ? throw new InvalidOperationException("probe failed") : true,
            _ => { }, _ => Task.CompletedTask, _ => frees++, closeAlreadyClosed: false);
        if (async)
            Assert.ThrowsAsync<InvalidOperationException>(async () => await lifetime.CloseAsync(CancellationToken.None));
        else
            Assert.Throws<InvalidOperationException>(lifetime.Close);
        fail = false;
        await lifetime.DisposeAsync();
        Assert.That(frees, Is.EqualTo(1));
    }

    [Test]
    public async Task Close_JoinAfterFailureGetsSameError()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var beforeClaim = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var error = new ZerobusException("close failed", isRetryable: false);
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => true,
            _ => throw error, _ => Task.FromException(error), _ => { }, closeAlreadyClosed: true);
        Task? first = null;
        // Pause the first observer until the second joins; the second reads after the claim.
        StreamLifetime.BeforeCloseErrorClaimForTest = () =>
        {
            if (beforeClaim.TrySetResult())
                release.Task.WaitAsync(timeout).GetAwaiter().GetResult();
            else
            {
                release.TrySetResult();
                try { first!.WaitAsync(timeout).GetAwaiter().GetResult(); } catch (ZerobusException) { }
            }
        };
        first = Task.Run(lifetime.Close);
        try
        {
            await beforeClaim.Task.WaitAsync(timeout);
            var second = lifetime.CloseAsync(CancellationToken.None);
            Assert.That(Assert.ThrowsAsync<ZerobusException>(() => first.WaitAsync(timeout)), Is.SameAs(error));
            Assert.That(Assert.ThrowsAsync<ZerobusException>(() => second.WaitAsync(timeout)), Is.SameAs(error));
        }
        finally
        {
            release.TrySetResult();
            StreamLifetime.BeforeCloseErrorClaimForTest = null;
            try { await first.WaitAsync(timeout); } catch (ZerobusException) { }
            await lifetime.DisposeAsync();
        }
    }

    [Test]
    public async Task CloseAsync_OrdinaryCallbackScopeClaimsFailure()
    {
        var closed = false;
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => closed, _ => { },
            _ =>
            {
                closed = true;
                return Task.FromException(new ZerobusException("close failed", isRetryable: false));
            },
            _ => frees++, closeAlreadyClosed: false);
        Task close;
        using (MultiplexedCallbackScope.Enter())
            close = lifetime.CloseAsync(CancellationToken.None);

        Assert.ThrowsAsync<ZerobusException>(() => close.WaitAsync(TimeSpan.FromSeconds(5)));
        await lifetime.DisposeAsync();
        Assert.That(frees, Is.EqualTo(1));
    }

    [Test]
    public async Task MuxCloseAsync_CallbackObserverFaultsAfterOutsideClaim()
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var error = new ZerobusException("close failed", isRetryable: false);
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => native.Task.IsCompleted,
            _ => { }, _ => Task.CompletedTask, _ => { }, closeAlreadyClosed: true, reportEachJoinedClose: false);
        var outside = lifetime.MuxCloseAsync(admit => { admit(); return native.Task; }, CancellationToken.None);
        native.SetException(error);
        Assert.That(Assert.ThrowsAsync<ZerobusException>(() => outside.WaitAsync(TimeSpan.FromSeconds(5))), Is.SameAs(error));
        Task fromCallback;
        using (MultiplexedCallbackScope.Enter()) fromCallback = lifetime.CloseObserverForTest()();
        Assert.That(Assert.ThrowsAsync<ZerobusException>(() => fromCallback.WaitAsync(TimeSpan.FromSeconds(5))), Is.SameAs(error));
        await lifetime.DisposeAsync();
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeAsync_DoesNotBlockCallerWhileCloseIsRunning(bool arrow)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var returned = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => Volatile.Read(ref closed),
            _ => { entered.TrySetResult(); release.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult(); Volatile.Write(ref closed, true); },
            _ => Task.CompletedTask, _ => Interlocked.Increment(ref frees), closeAlreadyClosed: arrow);
        var close = Task.Run(lifetime.Close);
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var caller = Task.Run(() => returned.TrySetResult(lifetime.DisposeAsync().AsTask()));
            var dispose = await returned.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(dispose.IsCompleted, Is.False);
            Assert.That(frees, Is.Zero);
            release.TrySetResult();
            await close.WaitAsync(TimeSpan.FromSeconds(5));
            await dispose.WaitAsync(TimeSpan.FromSeconds(5));
            await caller.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { release.TrySetResult(); }
    }

    [Test]
    public void DisposeAsync_FreesOnlyAfterAsyncCloseEnds()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => false, _ => { },
            _ => gate.Task, _ => frees++, closeAlreadyClosed: false);

        var dispose = lifetime.DisposeAsync().AsTask();
        Assert.That(dispose.IsCompleted, Is.False);
        Assert.That(frees, Is.Zero);

        gate.SetException(new ZerobusException("close failed", isRetryable: false));
        Assert.ThrowsAsync<ZerobusException>(async () => await dispose);
        Assert.That(frees, Is.EqualTo(1));
    }

    // A failed close still frees the handle, so the dispose is complete: the error
    // is thrown, and the closed-state query then throws ObjectDisposedException.
    [TestCase(false)]
    [TestCase(true)]
    public async Task Dispose_CloseFailure_FreesAndCompletesTheDispose(bool async)
    {
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => false,
            _ => throw new ZerobusException("close failed", isRetryable: false),
            _ => Task.FromException(new ZerobusException("close failed", isRetryable: false)),
            _ => frees++, closeAlreadyClosed: false);

        if (async)
            Assert.ThrowsAsync<ZerobusException>(async () => await lifetime.DisposeAsync());
        else
            Assert.Throws<ZerobusException>(() => lifetime.Dispose(true));
        Assert.That(frees, Is.EqualTo(1));
        Assert.That(() => lifetime.IsClosedNonBlocking(), Throws.InstanceOf<ObjectDisposedException>());
        await lifetime.DisposeAsync();
        lifetime.Dispose(true);
        Assert.That(frees, Is.EqualTo(1));
    }

    // An interrupt while Dispose waits (for a close or an async call) must not skip the free; it is re-armed.
    [Test]
    public void Dispose_InterruptedWhileWaiting_FreesAndRearms([Values] bool waitForClose)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => Volatile.Read(ref closed),
            _ => { entered.TrySetResult(); release.Task.WaitAsync(TimeSpan.FromSeconds(30)).GetAwaiter().GetResult(); Volatile.Write(ref closed, true); },
            _ => Task.CompletedTask, _ => Interlocked.Increment(ref frees), closeAlreadyClosed: false);
        Task pending;
        if (waitForClose)
        {
            pending = Task.Run(lifetime.Close);
            Assert.That(entered.Task.Wait(TimeSpan.FromSeconds(5)), Is.True);
        }
        else
            pending = lifetime.RunCancelableAsync(_ => release.Task, CancellationToken.None);
        try
        {
            Exception? disposeError = null;
            var pendingInterrupt = false;
            var dispose = new Thread(() =>
            {
                try { lifetime.Dispose(true); }
                catch (Exception e) { disposeError = e; }
                // Dispose re-arms the interrupt, so the next blocking call throws it.
                try { Thread.Sleep(TimeSpan.FromSeconds(30)); } catch (ThreadInterruptedException) { pendingInterrupt = true; }
            });
            dispose.Start();
            Assert.That(SpinWait.SpinUntil(
                () => dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(5)), Is.True);
            dispose.Interrupt();
            release.TrySetResult();

            Assert.That(dispose.Join(TimeSpan.FromSeconds(60)), Is.True);
            Assert.That(disposeError, Is.Null);
            Assert.That(pendingInterrupt, Is.True, "The interrupt was lost");
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(pending.Wait(TimeSpan.FromSeconds(5)), Is.True);
        }
        finally { release.TrySetResult(); }
    }

    // An interrupted sync joiner (starter canceled) leaves the failure for a later close.
    [Test]
    public void Close_InterruptedJoiner_LeavesFailureForLaterClose([Values] bool reportEach)
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var error = new ZerobusException("close failed", isRetryable: false);
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => Volatile.Read(ref closed), _ => { },
            async _ =>
            {
                try { await native.Task; }
                finally { Volatile.Write(ref closed, true); }
            },
            _ => { }, closeAlreadyClosed: false, reportEachJoinedClose: reportEach);
        using var cancel = new CancellationTokenSource();
        var starter = lifetime.CloseAsync(cancel.Token);
        try
        {
            Exception? joinError = null;
            var joiner = new Thread(() =>
            {
                try { lifetime.Close(); }
                catch (Exception e) { joinError = e; }
            });
            joiner.Start();
            Assert.That(SpinWait.SpinUntil(
                () => lifetime.CloseHandoffCountForTest == 2 &&
                    joiner.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(5)), Is.True);
            joiner.Interrupt();
            Assert.That(joiner.Join(TimeSpan.FromSeconds(5)), Is.True);
            Assert.That(joinError, Is.InstanceOf<ThreadInterruptedException>());
            cancel.Cancel();
            Assert.That(async () => await starter, Throws.InstanceOf<OperationCanceledException>());

            native.SetException(error);
            // Every observer of the attempt has finished, so none can claim the failure later.
            var attempt = typeof(StreamLifetime).GetField("_attempt", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(lifetime)!;
            var handoffs = (List<Task>)attempt.GetType().GetField("Handoffs", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(attempt)!;
            Assert.That(Task.WhenAll(handoffs.ToArray()).Wait(TimeSpan.FromSeconds(5)), Is.True);
            Assert.That(() => lifetime.Close(), Throws.Exception.SameAs(error));
            Assert.That(() => lifetime.Close(), Throws.Nothing);
        }
        finally
        {
            native.TrySetResult();
            lifetime.Dispose(true);
        }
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
