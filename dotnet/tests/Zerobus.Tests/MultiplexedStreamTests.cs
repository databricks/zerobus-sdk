#if DEBUG
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class MultiplexedStreamTests
{
    private static readonly IntPtr FakeHandle = new(42);

    // While the native close waits, IsClosed reports true at once instead of
    // waiting behind the close (which can take up to the flush timeout).
    [Test]
    public void IsClosed_ReportsTrueAtOnceWhileACloseRuns()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            entered.TrySetResult();
            gate.Task.GetAwaiter().GetResult();
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => freed++;
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            var close = Task.Run(stream.Close);
            entered.Task.WaitAsync(TimeSpan.FromSeconds(5)).Wait();

            Assert.That(stream.IsClosed(), Is.True);
            // IsClosed returned while the close was still running, so it waited
            // for nothing.
            Assert.That(close.IsCompleted, Is.False);

            gate.TrySetResult();
            Assert.That(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)), Throws.Nothing);
            Assert.That(() => stream.Dispose(), Throws.Nothing);
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    [Test]
    public void IsClosed_ThrowsAfterDispose()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            stream.Dispose();
            Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
        }
        finally
        {
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A blocking multiplexed call from a mux callback scope is rejected before
    // it takes any lock; the headers provider bridge sets that scope.
    [Test]
    public void BlockingMethods_AreRejectedFromMuxCallbackScope()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            using var sdk = new ZerobusSdk(IntPtr.Zero);
            static void AssertRejected(TestDelegate call) =>
                Assert.That(call, Throws.InstanceOf<ZerobusException>()
                    .With.Property(nameof(ZerobusException.ErrorCode))
                    .EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            using (MultiplexedCallbackScope.Enter())
            {
                Assert.That(MultiplexedCallbackScope.InCallback, Is.True);
                AssertRejected(() => stream.Flush());
                AssertRejected(() => stream.IngestJsonRecord("{}"));
                AssertRejected(() => stream.IngestJsonRecords(["{}"]));
                AssertRejected(() => stream.IngestProtoRecord([1]));
                AssertRejected(() => stream.IngestProtoRecords([[1]]));
                AssertRejected(() => stream.WaitForMessageId(0));
                AssertRejected(() => stream.GetUnackedRecords());
                AssertRejected(() => sdk.CreateJsonMultiplexedStream(
                    new TableProperties("catalog.schema.table"), StreamAuth.OAuth("id", "secret"), 1));
            }
            // Outside the scope the calls are allowed again (they run against the
            // test hooks, not the native library).
            Assert.That(MultiplexedCallbackScope.InCallback, Is.False);
            Assert.That(() => stream.Dispose(), Throws.Nothing);
        }
        finally
        {
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // The mux create reports a missing export as RequiresNewerFfi, not as the raw
    // EntryPointNotFoundException. The FFI never took user_data, so the bridge
    // handle is freed once and the provider is not called.
    [Test]
    public void CreateMultiplexedStream_MissingExport_ThrowsRequiresNewerFfiAndFreesHandle()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var provider = new CountingHeadersProvider();
        NativeInterop.AfterStreamAuthCreateEntryForTest = () =>
            throw new EntryPointNotFoundException("binding seam");
        try
        {
            var ex = Assert.Throws<ZerobusException>(() =>
                sdk.CreateJsonMultiplexedStream(new TableProperties("table"), StreamAuth.Headers(provider), 1));
            Assert.Multiple(() =>
            {
                Assert.That(ex!.IsRetryable, Is.False);
                Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
                Assert.That(ex.Message, Does.Contain("does not export zerobus_sdk_create_multiplexed_stream:")
                    .And.Contain($"CreateMultiplexedStream needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
                Assert.That(ex.InnerException, Is.TypeOf<EntryPointNotFoundException>());
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
                Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
                Assert.That(provider.CallCount, Is.Zero);
            });
        }
        finally
        {
            NativeInterop.AfterStreamAuthCreateEntryForTest = null;
        }
    }

    // Dispose holds the native close. IsClosed reports true meanwhile, and throws
    // only once the dispose has finished.
    [Test]
    public void IsClosed_ReportsTrueWhileDisposeRunsAndThrowsAfterIt()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            entered.TrySetResult();
            gate.Task.GetAwaiter().GetResult();
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => freed++;
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            var dispose = Task.Run(() => stream.Dispose());
            entered.Task.WaitAsync(TimeSpan.FromSeconds(5)).Wait();

            Assert.That(stream.IsClosed(), Is.True);
            Assert.That(dispose.IsCompleted, Is.False);

            gate.TrySetResult();
            Assert.That(async () => await dispose.WaitAsync(TimeSpan.FromSeconds(5)), Throws.Nothing);
            Assert.That(freed, Is.EqualTo(1));
            Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
        }
        finally
        {
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A failed close during Dispose (a native error or any other exception) is logged,
    // the handle is freed once, and the stream then reports disposed.
    [TestCase(false)]
    [TestCase(true)]
    public void Dispose_CloseFailure_FreesAndIsClosedThrowsAfterIt(bool nonZerobusException)
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => nonZerobusException
            ? throw new InvalidOperationException("close failed")
            : new CResult { Success = false };
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => freed++;
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            Assert.That(stream.Dispose, Throws.Nothing);
            Assert.That(freed, Is.EqualTo(1));
            Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
        }
        finally
        {
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A second Dispose that joins a rejected Dispose does not return while the stream
    // is open: it disposes again and closes the stream.
    [Test]
    public void Dispose_JoinedRejectedDispose_RetriesAndCloses()
    {
        using var closeEntered = new ManualResetEventSlim();
        using var releaseClose = new ManualResetEventSlim();
        var closes = 0;
        var freed = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            if (Interlocked.Increment(ref closes) > 1) return new CResult { Success = true };
            closeEntered.Set();
            releaseClose.Wait(TimeSpan.FromSeconds(120));
            return new CResult { Success = false, ErrorCode = (int)ZerobusErrorCode.BlockingInAckCallback };
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            var first = Task.Run(() => Assert.Throws<ZerobusException>(stream.Dispose));
            Assert.That(closeEntered.Wait(TimeSpan.FromSeconds(120)), Is.True);
            Exception? secondError = null;
            var second = new Thread(() =>
            {
                try { stream.Dispose(); }
                catch (Exception e) { secondError = e; }
            });
            second.Start();
            // The second Dispose blocks only in its join on the first one.
            Assert.That(SpinWait.SpinUntil(
                () => second.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            releaseClose.Set();

            Assert.That(first.Wait(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(first.Result!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(second.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.Multiple(() =>
            {
                Assert.That(secondError, Is.Null);
                Assert.That(closes, Is.EqualTo(2));
                Assert.That(freed, Is.EqualTo(1));
                Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
            });
        }
        finally
        {
            releaseClose.Set();
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A dispose whose native close reports BlockingInAckCallback is undone: the
    // exception escapes, the handle is not freed, and a later dispose closes once.
    [Test]
    public void Dispose_RejectedWithBlockingInAckCallback_DoesNotFreeAndKeepsStreamOpen()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ =>
            new CResult { Success = false, ErrorCode = (int)ZerobusErrorCode.BlockingInAckCallback };
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => freed++;
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            var ex = Assert.Throws<ZerobusException>(stream.Dispose);
            Assert.Multiple(() =>
            {
                Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
                Assert.That(freed, Is.EqualTo(0));
                Assert.That(stream.IsClosed(), Is.False);
            });

            NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
            Assert.That(stream.Dispose, Throws.Nothing);
            Assert.That(freed, Is.EqualTo(1));
            Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
        }
        finally
        {
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A missing async export faults the returned task, like on the ordinary
    // streams; it does not throw at the call.
    [Test]
    public void MissingAsyncExport_FaultsReturnedTask()
    {
        NativeInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException("missing");
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { StructSize = CResult.Create().StructSize, Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            var flush = stream.FlushAsync(CancellationToken.None);
            var ex = Assert.ThrowsAsync<ZerobusException>(() => flush.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.That(ex!.Message, Does.Contain("does not export zerobus_multiplexed_stream_flush_async:")
                .And.Contain($"async multiplexed flush needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
            Assert.That(ex.InnerException, Is.TypeOf<EntryPointNotFoundException>());
        }
        finally
        {
            stream.Dispose();
            NativeInterop.BeforeAsyncScheduleForTest = null;
            ClearMuxHooks();
        }
    }

    private static void ClearMuxHooks()
    {
        NativeInterop.MultiplexedIsClosedForTest = null;
        NativeInterop.MultiplexedCloseForTest = null;
        NativeInterop.MultiplexedFreeForTest = null;
    }

    private sealed class CountingHeadersProvider : IHeadersProvider
    {
        public int CallCount { get; private set; }

        public IDictionary<string, string> GetHeaders()
        {
            CallCount++;
            return new Dictionary<string, string>();
        }
    }
}
#endif
