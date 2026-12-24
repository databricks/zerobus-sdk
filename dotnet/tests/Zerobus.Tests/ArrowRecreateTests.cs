using System.Reflection;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ArrowRecreateTests
{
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
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(stream));
    }

    [Test]
    public void Recreate_OnlyOneClaim_AndFailureReleasesClaim()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        stream.ClaimRecreate();
        var ex = Assert.Throws<ZerobusException>(stream.ClaimRecreate);
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        Assert.That(ex.IsRetryable, Is.False);
        stream.ReleaseRecreate();
        stream.ClaimRecreate();
        stream.ReleaseRecreate();

        using var sdk = new ZerobusSdk(IntPtr.Zero);
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(stream));
        stream.ClaimRecreate();
        stream.ReleaseRecreate();
    }

    [Test]
    public void Recreate_SecondClaimFailsWithoutWaitingForTheLock()
    {
        // A running recreate holds the read lock. A second claim must fail with InvalidState
        // before it asks for the write lock; on this thread a lock wait would throw
        // LockRecursionException instead.
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        var lifetimeLock = (ReaderWriterLockSlim)typeof(ZerobusArrowStream)
            .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(stream)!;
        stream.ClaimRecreate();
        lifetimeLock.EnterReadLock();
        try
        {
            var ex = Assert.Throws<ZerobusException>(stream.ClaimRecreate);
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        }
        finally
        {
            lifetimeLock.ExitReadLock();
            stream.ReleaseRecreate();
        }
    }

    [Test]
    public async Task RecreateOperation_IgnoresCancellationAfterScheduling_AndBlocksOtherCalls()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(ZerobusArrowStream).GetField("_ptr", flags)!;
        var completion = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        try
        {
            stream.ClaimRecreate();
            var operation = stream.WithRecreateOperationAsync(_ => completion.Task, cts.Token);
            var ex = Assert.Throws<ZerobusException>(() => stream.Flush());
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            cts.Cancel();
            Assert.That(operation.IsCompleted, Is.False);
            completion.SetResult(7);
            Assert.That(await operation, Is.EqualTo(7));
        }
        finally
        {
            completion.TrySetResult(7);
            stream.ReleaseRecreate();
            ptr.SetValue(stream, IntPtr.Zero);
            await stream.DisposeAsync();
        }
    }

    [Test]
    public async Task RecreateOperation_CancelWhileDraining_DoesNotSchedule()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(ZerobusArrowStream).GetField("_ptr", flags)!;
        var completion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        try
        {
            var run = typeof(ZerobusArrowStream).GetMethods(flags).Single(m => m.Name == "RunAsync" && m.IsGenericMethod);
            Func<IntPtr, Task<long>> start = _ => completion.Task;
            var pending = (Task<long>)run.MakeGenericMethod(typeof(long)).Invoke(stream, [start, CancellationToken.None])!;
            stream.ClaimRecreate();
            var scheduled = false;
            var recreate = stream.WithRecreateOperationAsync(_ => { scheduled = true; return Task.FromResult(1); }, cts.Token);
            Assert.That(recreate.IsCompleted, Is.False);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await recreate);
            Assert.That(scheduled, Is.False);
            completion.SetResult(0);
            await pending;
        }
        finally
        {
            completion.TrySetResult(0);
            stream.ReleaseRecreate();
            ptr.SetValue(stream, IntPtr.Zero);
            await stream.DisposeAsync();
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
