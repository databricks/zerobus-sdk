using System.Reflection;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ArrowRecreateTests
{
    internal static StreamLifetime Lifetime(ZerobusArrowStream stream) =>
        (StreamLifetime)typeof(ZerobusArrowStream)
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;

    [Test]
    public void Recreate_NullStream_Throws()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var ex = Assert.Throws<ArgumentNullException>(() => sdk.RecreateStream((ZerobusArrowStream)null!));
        Assert.That(ex!.ParamName, Is.EqualTo("stream"));
    }

    [Test]
    public void Recreate_DisposedStreamOrSdk_Throws()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(stream));
        sdk.Dispose();
        using var live = new ZerobusArrowStream(IntPtr.Zero);
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(live));
    }

    [Test]
    public void Recreate_FromNativeCallback_FailsBeforeNativeCall()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        using var callback = new NativeCallbackScope();

        var ex = Assert.Throws<ZerobusException>(() => sdk.RecreateStream(stream));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo(
            "Cannot recreate a stream synchronously from a native callback. Start RecreateStreamAsync on another thread and return from the callback without waiting for it."));
    }

    [Test]
    public void Recreate_OnlyOneClaim_AndFailureReleasesClaim()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        var lifetimeLock = (ReaderWriterLockSlim)typeof(StreamLifetime)
            .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(Lifetime(stream))!;
        stream.ClaimRecreate();
        lifetimeLock.EnterReadLock();
        try
        {
            var ex = Assert.Throws<ZerobusException>(stream.ClaimRecreate);
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(ex.IsRetryable, Is.False);
        }
        finally
        {
            lifetimeLock.ExitReadLock();
            stream.ReleaseRecreate();
        }
        // A failed write-lock barrier must also release the claim.
        lifetimeLock.EnterReadLock();
        try { Assert.Throws<LockRecursionException>(stream.ClaimRecreate); }
        finally { lifetimeLock.ExitReadLock(); }
        stream.ClaimRecreate();
        stream.ReleaseRecreate();

        using var sdk = new ZerobusSdk(IntPtr.Zero);
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(stream));
        stream.ClaimRecreate();
        stream.ReleaseRecreate();
    }

    [Test]
    public async Task RecreateOperation_IgnoresCancellationAfterScheduling_AndBlocksOtherCalls()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var completion = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        try
        {
            stream.ClaimRecreate();
            var operation = stream.WithRecreateOperationAsync(_ => completion.Task, cts.Token);
            var ex = Assert.Throws<ZerobusException>(() => stream.Flush());
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            foreach (var call in new Func<Task>[] { () => stream.FlushAsync(), () => stream.CloseAsync() })
            {
                Task? task = null;
                Assert.DoesNotThrow(() => task = call());
                var asyncError = Assert.ThrowsAsync<ZerobusException>(async () => await task!.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.That(asyncError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
                Assert.That(asyncError.IsRetryable, Is.False);
                Assert.That(asyncError.RawMessage, Is.EqualTo("The source stream is already claimed for recreation."));
            }
            cts.Cancel();
            Assert.That(operation.IsCompleted, Is.False);
            completion.SetResult(7);
            Assert.That(await operation, Is.EqualTo(7));
        }
        finally
        {
            completion.TrySetResult(7);
            stream.ReleaseRecreate();
            ptr.SetValue(Lifetime(stream), IntPtr.Zero);
            await stream.DisposeAsync();
        }
    }

    [Test]
    public async Task RecreateAsync_CancelBeforeScheduling_ReleasesClaim()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var disposed = typeof(StreamLifetime).GetField("_disposed", flags)!;
        var claimed = typeof(StreamLifetime).GetField("_recreateClaimed", flags)!;
        var completion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using var cts = new CancellationTokenSource();
        try
        {
            var pending = Lifetime(stream).RunCancelableAsync(_ => completion.Task, CancellationToken.None);
            var recreate = sdk.RecreateStreamAsync(stream, cts.Token);
            Assert.That(recreate.IsCompleted, Is.False);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await recreate.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(SpinWait.SpinUntil(() => (int)claimed.GetValue(Lifetime(stream))! == 0, TimeSpan.FromSeconds(10)), Is.True);
            stream.ClaimRecreate(); // No manual release before this claim.
            stream.ReleaseRecreate();
            Assert.That(disposed.GetValue(Lifetime(stream)), Is.EqualTo(0));
            completion.SetResult(0);
            await pending.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            completion.TrySetResult(0);
            ptr.SetValue(Lifetime(stream), IntPtr.Zero);
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Test]
    public async Task RecreateAsync_CancelWhileBarrierBlocked_ReleasesClaimAfterBarrier()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var claimed = typeof(StreamLifetime).GetField("_recreateClaimed", flags)!;
        var lifetimeLock = (ReaderWriterLockSlim)typeof(StreamLifetime).GetField("_lifetimeLock", flags)!.GetValue(Lifetime(stream))!;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        using var cts = new CancellationTokenSource();
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var holder = Task.Factory.StartNew(() =>
        {
            lifetimeLock.EnterReadLock();
            try { entered.SetResult(); release.Wait(TimeSpan.FromSeconds(60)); }
            finally { lifetimeLock.ExitReadLock(); }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Task<Task<ZerobusArrowStream>>? invocation = null;
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            invocation = Task.Factory.StartNew(() => sdk.RecreateStreamAsync(stream, cts.Token));
            var recreate = await invocation.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(recreate.IsCompleted, Is.False);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await recreate.WaitAsync(TimeSpan.FromSeconds(10)));
            var busy = Assert.Throws<ZerobusException>(stream.ClaimRecreate);
            Assert.That(busy!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(busy.IsRetryable, Is.False);
            release.Set();
            await holder.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(SpinWait.SpinUntil(() => (int)claimed.GetValue(Lifetime(stream))! == 0, TimeSpan.FromSeconds(10)), Is.True);
            stream.ClaimRecreate();
            stream.ReleaseRecreate();
        }
        finally
        {
            try
            {
                cts.Cancel();
                release.Set();
                await holder.WaitAsync(TimeSpan.FromSeconds(10));
                if (invocation is not null)
                {
                    try { await (await invocation.WaitAsync(TimeSpan.FromSeconds(10))).WaitAsync(TimeSpan.FromSeconds(10)); }
                    catch (OperationCanceledException) { }
                }
            }
            finally
            {
                ptr.SetValue(Lifetime(stream), IntPtr.Zero);
                await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            }
        }
    }

#if DEBUG
    [Test]
    public async Task RecreateAsync_SchedulingFailure_ReleasesClaim()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var disposed = typeof(StreamLifetime).GetField("_disposed", flags)!;
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        try
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw new InvalidOperationException("schedule failed");
            var recreate = sdk.RecreateStreamAsync(stream);
            var error = Assert.ThrowsAsync<InvalidOperationException>(async () => await recreate.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(error!.Message, Is.EqualTo("schedule failed"));
            stream.ClaimRecreate();
            stream.ReleaseRecreate();
            Assert.That(disposed.GetValue(Lifetime(stream)), Is.EqualTo(0));
        }
        finally
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
            ptr.SetValue(Lifetime(stream), IntPtr.Zero);
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }
#endif

    [Test]
    public void FinishRecreate_ZeroPointerAndFailedPendingClose_DisposesSource()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        typeof(StreamLifetime).GetField("_pendingClose", flags)!
            .SetValue(Lifetime(stream), Task.FromException(new InvalidOperationException("close failed")));

        Assert.DoesNotThrow(stream.FinishRecreate);
        Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
        Assert.Throws<ObjectDisposedException>(stream.FinishRecreate);
    }

    [Test]
    public async Task ClaimedSource_CallsFailWithoutWaitingForBarrier()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        var lifetimeLock = (ReaderWriterLockSlim)typeof(StreamLifetime)
            .GetField("_lifetimeLock", flags)!.GetValue(Lifetime(stream))!;
        stream.ClaimRecreate();
        // The recreate barrier holds the write lock while earlier calls finish.
        lifetimeLock.EnterWriteLock();
        try
        {
            // Without the check before the lock, each call blocks on the lifetime lock.
            foreach (var call in new Func<Task>[]
            {
                () => stream.FlushAsync(), () => Task.Run(stream.Flush),
                () => stream.CloseAsync(), () => Task.Run(stream.Close),
                () => Task.Run(() => stream.IngestIpcBatch([])), () => Task.Run(() => stream.IsClosed()),
            })
            {
                var task = Task.Run(call);
                var ex = Assert.ThrowsAsync<ZerobusException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
                Assert.That(ex.IsRetryable, Is.False);
                Assert.That(ex.RawMessage, Is.EqualTo("The source stream is already claimed for recreation."));
            }
        }
        finally
        {
            lifetimeLock.ExitWriteLock();
            stream.ReleaseRecreate();
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Test]
    public async Task RecreateOperation_AfterFailedPendingClose_RunsOnce()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var closeField = typeof(StreamLifetime).GetField("_pendingClose", flags)!;
        var close = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        closeField.SetValue(Lifetime(stream), close.Task);
        var calls = 0;
        try
        {
            stream.ClaimRecreate();
            var recreate = stream.WithRecreateOperationAsync(source =>
            {
                calls++;
                Assert.That(source, Is.EqualTo(new IntPtr(1)));
                return Task.FromResult(7);
            }, CancellationToken.None);
            Assert.That(calls, Is.Zero);
            Assert.That(recreate.IsCompleted, Is.False);
            close.SetException(new InvalidOperationException("close failed"));
            Assert.That(await recreate.WaitAsync(TimeSpan.FromSeconds(10)), Is.EqualTo(7));
            Assert.That(calls, Is.EqualTo(1));
        }
        finally
        {
            close.TrySetResult();
            closeField.SetValue(Lifetime(stream), null);
            stream.ReleaseRecreate();
            ptr.SetValue(Lifetime(stream), IntPtr.Zero);
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Test]
    public void Recreate_NativeNullSdk_ReturnsInvalidPointer([Values] bool useAsync)
    {
        ZerobusException? ex = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(async () => await NativeArrowInterop.RecreateStreamAsync(IntPtr.Zero, IntPtr.Zero))
            : Assert.Throws<ZerobusException>(() => NativeArrowInterop.RecreateStream(IntPtr.Zero, IntPtr.Zero));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo("SDK pointer is null"));
    }
}
