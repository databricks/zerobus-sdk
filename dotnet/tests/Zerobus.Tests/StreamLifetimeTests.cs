#if DEBUG
#pragma warning disable ZEROBUS0001 // Tests the obsolete ZerobusStream directly.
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
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method,
        [Values] bool failure)
    {
        var closed = false;
        var frees = 0;
        var syncCloses = 0;
        var asyncCloses = 0;
        CResult Result(IntPtr ptr, bool async)
        {
            Assert.That(ptr, Is.EqualTo(FakeHandle));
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
            frees++;
        }

        NativeInterop.StreamCloseForTest = ptr => Result(ptr, false);
        NativeInterop.StreamCloseAsyncForTest = ptr => Result(ptr, true);
        NativeInterop.StreamIsClosedForTest = IsClosed;
        NativeInterop.StreamFreeForTest = Free;

        var stream = new ZerobusStream(FakeHandle, null);
        async Task Invoke()
        {
            switch (method)
            {
                case "Close": stream.Close(); break;
                case "CloseAsync": await stream.CloseAsync(); break;
                case "Dispose": stream.Dispose(); break;
                case "DisposeAsync": await stream.DisposeAsync(); break;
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
            await stream.DisposeAsync();
            stream.Dispose();
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(syncCloses + asyncCloses, Is.EqualTo(1));
        }
        finally
        {
            try { await stream.DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public async Task AlreadyClosed_SkipsNativeClose(
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method)
    {
        var closes = 0;
        var frees = 0;
        CResult Close(IntPtr _)
        {
            closes++;
            return new CResult { Success = true };
        }
        NativeInterop.StreamCloseForTest = Close;
        NativeInterop.StreamCloseAsyncForTest = Close;
        NativeInterop.StreamIsClosedForTest = _ => true;
        NativeInterop.StreamFreeForTest = _ => frees++;
        var stream = new ZerobusStream(FakeHandle, null);
        try
        {
            switch (method)
            {
                case "Close": stream.Close(); break;
                case "CloseAsync": await stream.CloseAsync(); break;
                case "Dispose": stream.Dispose(); break;
                default: await stream.DisposeAsync(); break;
            }
            await stream.DisposeAsync();
            Assert.That(closes, Is.Zero);
            Assert.That(frees, Is.EqualTo(1));
        }
        finally
        {
            try { await stream.DisposeAsync(); } catch { }
            ClearHooks();
        }
    }

    [Test]
    public void FinalizerDispose_FreesWithoutClosing()
    {
        var frees = 0;
        var syncCloses = 0;
        var asyncCloses = 0;
        CResult SyncClose(IntPtr _) { syncCloses++; return new CResult { Success = true }; }
        CResult AsyncClose(IntPtr _) { asyncCloses++; return new CResult { Success = true }; }
        void Free(IntPtr ptr) { Assert.That(ptr, Is.EqualTo(FakeHandle)); frees++; }
        NativeInterop.StreamCloseForTest = SyncClose;
        NativeInterop.StreamCloseAsyncForTest = AsyncClose;
        NativeInterop.StreamIsClosedForTest = _ => false;
        NativeInterop.StreamFreeForTest = Free;

        var stream = new ZerobusStream(FakeHandle, null);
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
            stream.Dispose();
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
            lifetimeLock = (ReaderWriterLockSlim)typeof(StreamLifetime)
                .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(lifetime)!;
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
            var error = Assert.Throws<ObjectDisposedException>(() => lifetime.DetachForRecreate(() => { factories++; return replacement; }));
            Assert.That(error!.ObjectName, Is.EqualTo(typeof(ZerobusStream).FullName));

            disposedStream.Dispose();
            Assert.Throws<ObjectDisposedException>(() => LifetimeOf(disposedStream).DetachForRecreate(() => { factories++; return replacement; }));
            Assert.That(LifetimeOf(emptyStream).DetachForRecreate(() => replacement), Is.SameAs(replacement));
            Assert.That(factories, Is.EqualTo(1));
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
    public void DisposeAsync_FreesOnlyAfterAsyncCloseEnds()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var frees = 0;
        var lifetime = new StreamLifetime(new object(), FakeHandle, _ => false, _ => { },
            _ => gate.Task, _ => frees++);

        var dispose = lifetime.DisposeAsync().AsTask();
        Assert.That(dispose.IsCompleted, Is.False);
        Assert.That(frees, Is.Zero);

        gate.SetException(new ZerobusException("close failed", isRetryable: false));
        Assert.ThrowsAsync<ZerobusException>(async () => await dispose);
        Assert.That(frees, Is.EqualTo(1));
    }

    private static StreamLifetime LifetimeOf(object stream) => (StreamLifetime)stream.GetType()
        .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;

    private static void ClearHooks()
    {
        NativeInterop.StreamCloseForTest = null;
        NativeInterop.StreamCloseAsyncForTest = null;
        NativeInterop.StreamIsClosedForTest = null;
        NativeInterop.StreamFreeForTest = null;
    }
}
#endif
