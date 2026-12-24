#if DEBUG
#pragma warning disable ZEROBUS0001 // Exercise both stream implementations.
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

        if (arrow)
        {
            NativeArrowInterop.CloseForTest = ptr => Result(ptr, false);
            NativeArrowInterop.CloseAsyncForTest = ptr => Result(ptr, true);
            NativeArrowInterop.IsClosedForTest = IsClosed;
            NativeArrowInterop.FreeStreamForTest = Free;
        }
        else
        {
            NativeInterop.StreamCloseForTest = ptr => Result(ptr, false);
            NativeInterop.StreamCloseAsyncForTest = ptr => Result(ptr, true);
            NativeInterop.StreamIsClosedForTest = IsClosed;
            NativeInterop.StreamFreeForTest = Free;
        }

        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle);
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

    [Test]
    public async Task AlreadyClosed_PreservesStreamSpecificCloseBehavior(
        [Values] bool arrow,
        [Values("Close", "CloseAsync", "Dispose", "DisposeAsync")] string method,
        [Values] bool failure)
    {
        var closes = 0;
        var frees = 0;
        CResult Close(IntPtr _)
        {
            closes++;
            return new CResult { Success = !failure, ErrorCode = 8, GrpcCode = 7, IsRetryable = false };
        }
        if (arrow)
        {
            NativeArrowInterop.CloseForTest = Close;
            NativeArrowInterop.CloseAsyncForTest = Close;
            NativeArrowInterop.IsClosedForTest = _ => true;
            NativeArrowInterop.FreeStreamForTest = _ => frees++;
        }
        else
        {
            NativeInterop.StreamCloseForTest = Close;
            NativeInterop.StreamCloseAsyncForTest = Close;
            NativeInterop.StreamIsClosedForTest = _ => true;
            NativeInterop.StreamFreeForTest = _ => frees++;
        }
        var stream = arrow ? (object)new ZerobusArrowStream(FakeHandle) : new ZerobusStream(FakeHandle);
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
