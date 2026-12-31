#if DEBUG
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.InteropServices;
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

            // A watchdog turns a regression (IsClosed waiting for the close) into a
            // failure instead of a hang.
            var probe = Task.Run(stream.IsClosed);
            Assert.That(probe.Wait(TimeSpan.FromSeconds(30)), Is.True, "IsClosed waited for the close");
            Assert.That(probe.Result, Is.True);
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
            gate.TrySetResult();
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

    // A managed rejection carries the FFI's ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK
    // text, so a RawMessage matcher sees one string whichever layer rejects the call.
    [Test]
    public void BlockingRejection_UsesTheFfiMessage()
    {
        using (MultiplexedCallbackScope.Enter())
        {
            var ex = Assert.Throws<ZerobusException>(MultiplexedCallbackScope.ThrowIfInCallback);
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(ex.IsRetryable, Is.False);
            Assert.That(ex.RawMessage, Is.EqualTo(
                "Synchronous stream creates and recreates, and blocking multiplexed stream calls, cannot run inside an ack callback, the mux headers provider callback, or an async completion callback"));
        }
    }

    // A sync recreate from a mux callback would wait for the callback's own close.
    [Test]
    public void SyncRecreate_FromMuxCallbackScope_FailsBeforeNativeCall()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
#pragma warning disable ZEROBUS0001 // The typed stream wraps the legacy stream.
        var grpc = new JsonZerobusStream(new ZerobusStream(IntPtr.Zero, null));
#pragma warning restore ZEROBUS0001
        using var arrow = new ZerobusArrowStream(IntPtr.Zero);
        try
        {
            using (MultiplexedCallbackScope.Enter())
            {
                foreach (var recreate in new TestDelegate[]
                {
                    () => sdk.RecreateStream(grpc),
                    () => sdk.RecreateStream(arrow),
                })
                {
                    var ex = Assert.Throws<ZerobusException>(recreate);
                    Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
                    Assert.That(ex.IsRetryable, Is.False);
                    Assert.That(ex.RawMessage, Does.StartWith("Cannot recreate a stream synchronously from a native callback."));
                }
            }
        }
        finally { grpc.Dispose(); }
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
                // Ordinary sync creates too; the async creates stay allowed.
                AssertRejected(() => sdk.CreateJsonStream(
                    new TableProperties("catalog.schema.table"), StreamAuth.OAuth("id", "secret")));
                AssertRejected(() => sdk.CreateAvroStream(
                    new TableProperties("catalog.schema.table"), StreamAuth.OAuth("id", "secret")));
                // The string-argument and provider/token overloads are obsolete; they still
                // reach the sync create guards that these rows cover.
#pragma warning disable ZEROBUS0001 // Covers the legacy create guards.
                AssertRejected(() => sdk.CreateStream(
                    new TableProperties("catalog.schema.table"), "id", "secret"));
                AssertRejected(() => sdk.CreateJsonStreamWithHeadersProvider(
                    "catalog.schema.table", NSubstitute.Substitute.For<IHeadersProvider>()));
                AssertRejected(() => sdk.CreateJsonStreamWithPersonalAccessToken(
                    new TableProperties("catalog.schema.table"), "token"));
#pragma warning restore ZEROBUS0001
                AssertRejected(() => sdk.CreateArrowStream(
                    new ArrowTableProperties("catalog.schema.table", new byte[] { 1, 2, 3 }),
                    StreamAuth.OAuth("id", "secret")));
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

            var probe = Task.Run(stream.IsClosed);
            Assert.That(probe.Wait(TimeSpan.FromSeconds(30)), Is.True, "IsClosed waited for the dispose");
            Assert.That(probe.Result, Is.True);
            Assert.That(dispose.IsCompleted, Is.False);

            gate.TrySetResult();
            Assert.That(async () => await dispose.WaitAsync(TimeSpan.FromSeconds(5)), Throws.Nothing);
            Assert.That(freed, Is.EqualTo(1));
            Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
        }
        finally
        {
            gate.TrySetResult();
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

    // A Dispose that joins a rejected Dispose does not return while the stream is open; it retries.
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

    // A DisposeAsync whose native close reports BlockingInAckCallback is undone too:
    // the stream admits async calls again, and a later DisposeAsync frees once.
    [Test]
    public async Task DisposeAsync_RejectedWithBlockingInAckCallback_ReopensTheStream()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.FromException(
            new ZerobusException("blocked", false, ZerobusErrorCode.BlockingInAckCallback, null));
        NativeInterop.MultiplexedFlushAsyncForTest = _ => Task.CompletedTask;
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => freed++;
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
                await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(freed, Is.EqualTo(0));
            Assert.That(async () => await stream.FlushAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5)),
                Throws.Nothing);

            NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.CompletedTask;
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.CompletedTask;
            stream.Dispose();
            NativeInterop.MultiplexedCloseAsyncForTest = null;
            NativeInterop.MultiplexedFlushAsyncForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    // A close failure is reported once across Close and CloseAsync: once a caller has
    // received it, later close calls succeed without a second native close, and Dispose
    // does not log it again.
    [TestCase("sync")]
    [TestCase("async")]
    public async Task CloseFailure_IsReportedOnceAcrossCloseAndCloseAsync(string first)
    {
        var syncCloses = 0;
        var asyncCloses = 0;
        var freed = 0;
        var closed = false;
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            Interlocked.Increment(ref syncCloses);
            Volatile.Write(ref closed, true);
            return new CResult { StructSize = CResult.Create().StructSize, Success = false };
        };
        NativeInterop.MultiplexedCloseAsyncForTest = _ =>
        {
            Interlocked.Increment(ref asyncCloses);
            Volatile.Write(ref closed, true);
            return Task.FromException(new ZerobusException("close failed", isRetryable: false));
        };
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            Task CloseAsync() => stream.CloseAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));
            if (first == "sync")
            {
                Assert.That(() => stream.Close(), Throws.InstanceOf<ZerobusException>());
                Assert.That(syncCloses, Is.EqualTo(1));
                Assert.That(async () => await CloseAsync(), Throws.Nothing);
                Assert.That(asyncCloses, Is.EqualTo(0), "a reported close failure must not start a new native close");
                Assert.That(() => stream.Close(), Throws.Nothing);
                Assert.That(syncCloses, Is.EqualTo(1));
            }
            else
            {
                Assert.That(async () => await CloseAsync(), Throws.InstanceOf<ZerobusException>());
                Assert.That(asyncCloses, Is.EqualTo(1));
                Assert.That(async () => await CloseAsync(), Throws.Nothing);
                Assert.That(asyncCloses, Is.EqualTo(1), "a reported close failure must not start a new native close");
                Assert.That(() => stream.Close(), Throws.Nothing);
                Assert.That(syncCloses, Is.EqualTo(0));
            }
            Assert.That(stream.IsClosed(), Is.True);

            // Dispose after the observed failure must not log the close error again.
            var lines = new TraceLines();
            Trace.Listeners.Add(lines);
            try { Assert.That(() => stream.Dispose(), Throws.Nothing); }
            finally { Trace.Listeners.Remove(lines); }
            Assert.That(lines.Lines, Is.Empty);
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            // Dispose while the hooks still stand, so a failed assertion cannot
            // leave the fake handle to the finalizer. A second Dispose is a no-op.
            stream.Dispose();
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedCloseAsyncForTest = null;
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
        }
    }

    [TestCase(true, false)]
    [TestCase(true, true)]
    [TestCase(false, false)]
    [TestCase(false, true)]
    public async Task ConcurrentSyncCloseAndCloseAsync_ElectOneAttempt(bool syncWinner, bool failure)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var closes = 0;
        var frees = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            Interlocked.Increment(ref closes);
            entered.TrySetResult();
            release.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
            Volatile.Write(ref closed, true);
            return new CResult { Success = !failure, ErrorCode = 8 };
        };
        NativeInterop.MultiplexedCloseAsyncForTest = async _ =>
        {
            Interlocked.Increment(ref closes);
            entered.TrySetResult();
            await release.Task;
            Volatile.Write(ref closed, true);
            if (failure) throw new ZerobusException("close failed", false);
        };
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            Task sync;
            Task asyncClose;
            if (syncWinner)
            {
                sync = Task.Run(stream.Close);
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                asyncClose = stream.CloseAsync(CancellationToken.None);
            }
            else
            {
                asyncClose = stream.CloseAsync(CancellationToken.None);
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                sync = Task.Run(stream.Close);
            }
            // Both callers must join the attempt before the close may finish.
            Assert.That(SpinWait.SpinUntil(() => LifetimeOf(stream).CloseHandoffCountForTest == 2,
                TimeSpan.FromSeconds(10)), Is.True, "both callers must join the close attempt");
            release.TrySetResult();
            try { await Task.WhenAll(sync, asyncClose).WaitAsync(TimeSpan.FromSeconds(5)); } catch (ZerobusException) { }
            Assert.That(new[] { sync, asyncClose }.Count(t => t.IsFaulted), Is.EqualTo(failure ? 1 : 0));
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { release.TrySetResult(); stream.Dispose(); ClearMuxHooks(); }
    }

    // A CloseAsync started from a mux ack callback, or from a federated token supplier (native
    // callback scope only), does not claim the close failure, so the later main-path close
    // still reports it, once.
    [Test]
    public async Task CloseAsyncFromSdkCallback_LeavesFailureForLaterClose([Values] bool tokenSupplier)
    {
        var closes = 0;
        var freed = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closes) > 0;
        NativeInterop.MultiplexedCloseAsyncForTest = _ =>
        {
            Interlocked.Increment(ref closes);
            return Task.FromException(new ZerobusException("close failed", isRetryable: false));
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        var callback = new HookAckCallback();
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        Task? fromCallback = null;
        callback.Hook = () => fromCallback = stream.CloseAsync(CancellationToken.None);
        try
        {
            if (tokenSupplier)
            {
                using (new NativeCallbackScope()) callback.Hook!();
            }
            else Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck)(1, native.UserData);
            Assert.That(fromCallback, Is.Not.Null, "the callback did not start a close");
            Assert.That(async () => await fromCallback!.WaitAsync(TimeSpan.FromSeconds(5)),
                Throws.InstanceOf<ZerobusException>(), "the callback's close must see its failure");

            Assert.That(async () => await stream.CloseAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5)),
                Throws.InstanceOf<ZerobusException>());
            Assert.That(closes, Is.EqualTo(1), "the failure must not start a second native close");
            Assert.That(() => stream.Close(), Throws.Nothing);
        }
        finally
        {
            registration.Release();
            stream.Dispose();
            ClearMuxHooks();
        }
        Assert.That(freed, Is.EqualTo(1));
    }

    [Test]
    public async Task DisposeAsync_WhileCloseAsyncWaitsForAdmission_ClosesAndTraces()
    {
        var beforeAdmission = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closes = 0;
        var frees = 0;
        ZerobusMultiplexedStream.BeforeCloseAdmissionForTest = () =>
        {
            beforeAdmission.TrySetResult();
            release.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        };
        ZerobusMultiplexedStream.DisposeStartedForTest = () => disposing.TrySetResult();
        NativeInterop.MultiplexedIsClosedForTest = _ => true;
        NativeInterop.MultiplexedCloseAsyncForTest = _ =>
        {
            Interlocked.Increment(ref closes);
            return Task.FromException(new ZerobusException("stored failure", false));
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        var lines = new TraceLines();
        Trace.Listeners.Add(lines);
        try
        {
            var close = Task.Run(() => stream.CloseAsync(CancellationToken.None));
            await beforeAdmission.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var dispose = stream.DisposeAsync().AsTask();
            await disposing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            release.TrySetResult();
            // The close was never admitted, so its caller gets the rejection and Dispose closes.
            Assert.CatchAsync<ObjectDisposedException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)));
            await dispose.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(lines.Lines, Has.Count.EqualTo(1));
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally
        {
            release.TrySetResult();
            Trace.Listeners.Remove(lines);
            ZerobusMultiplexedStream.BeforeCloseAdmissionForTest = null;
            ZerobusMultiplexedStream.DisposeStartedForTest = null;
            stream.Dispose(); ClearMuxHooks();
        }
    }

    [Test]
    public async Task CloseAsync_LoserCanCancelWhileWinnerPausedAfterPublish()
    {
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        StreamLifetime.ClosePublishedForTest = () =>
        {
            published.TrySetResult();
            release.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        };
        NativeInterop.MultiplexedIsClosedForTest = _ => true;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.CompletedTask;
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            var winner = Task.Run(() => stream.CloseAsync(CancellationToken.None));
            await published.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var cts = new CancellationTokenSource();
            var loser = stream.CloseAsync(cts.Token);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await loser.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.That(winner.IsCompleted, Is.False);
            release.TrySetResult();
            await winner.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally { release.TrySetResult(); StreamLifetime.ClosePublishedForTest = null; stream.Dispose(); ClearMuxHooks(); }
    }

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task CloseFailure_ConcurrentDispose_ReportsOnlyToClose(bool disposeAsync, bool disposeBeforeFailure)
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var frees = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedCloseAsyncForTest = _ => native.Task;
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        ZerobusMultiplexedStream.DisposeStartedForTest = () => disposing.TrySetResult();
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        var lines = new TraceLines(); Trace.Listeners.Add(lines);
        try
        {
            var close = stream.CloseAsync(CancellationToken.None);
            Task? dispose = null;
            if (disposeBeforeFailure)
            {
                dispose = disposeAsync ? stream.DisposeAsync().AsTask() : Task.Run(stream.Dispose);
                await disposing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            Volatile.Write(ref closed, true);
            native.TrySetException(new ZerobusException("close failed", false));
            Assert.ThrowsAsync<ZerobusException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)));
            dispose ??= disposeAsync ? stream.DisposeAsync().AsTask() : Task.Run(stream.Dispose);
            await dispose.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(lines.Lines, Is.Empty);
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { native.TrySetResult(); Trace.Listeners.Remove(lines); ZerobusMultiplexedStream.DisposeStartedForTest = null; stream.Dispose(); ClearMuxHooks(); }
    }

    [Test]
    public async Task CanceledClose_LaterCloseReportsFailureOnce()
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = false;
        var closes = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedCloseAsyncForTest = _ => { closes++; return native.Task; };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        try
        {
            using var cts = new CancellationTokenSource();
            var close = stream.CloseAsync(cts.Token);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)));
            Volatile.Write(ref closed, true);
            native.SetException(new ZerobusException("close failed", false));
            Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5)));
            await stream.CloseAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(closes, Is.EqualTo(1));
        }
        finally { native.TrySetResult(); stream.Dispose(); ClearMuxHooks(); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task NativeScheduleAdmission_OnlyAcceptedFailureIsTraced(bool admitted)
    {
        BoolAsyncCallback? callback = null;
        var callbackData = IntPtr.Zero;
        var disposeCloses = 0;
        var frees = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => true;
        NativeInterop.MultiplexedCloseScheduleForTest = (BoolAsyncCallback completion, IntPtr userData, ref CResult result) =>
        {
            if (!admitted) { result.Success = false; result.ErrorCode = 8; return false; }
            callback = completion;
            callbackData = userData;
            return true;
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        var lines = new TraceLines(); Trace.Listeners.Add(lines);
        try
        {
            using var cts = new CancellationTokenSource();
            var close = stream.CloseAsync(cts.Token);
            if (admitted)
            {
                cts.Cancel();
                Assert.CatchAsync<OperationCanceledException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)));
                NativeInterop.BeforeMuxDoneResultForTest = () => throw new InvalidOperationException("callback conversion failed");
                callback!(true, IntPtr.Zero, callbackData);
            }
            else Assert.ThrowsAsync<ZerobusException>(async () => await close.WaitAsync(TimeSpan.FromSeconds(5)));
            NativeInterop.MultiplexedCloseAsyncForTest = _ => { disposeCloses++; return Task.CompletedTask; };
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(lines.Lines.Count, Is.EqualTo(admitted ? 1 : 0));
            Assert.That(disposeCloses, Is.EqualTo(admitted ? 0 : 1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally
        {
            Trace.Listeners.Remove(lines); stream.Dispose();
            NativeInterop.BeforeMuxDoneResultForTest = null;
            NativeInterop.MultiplexedCloseScheduleForTest = null; ClearMuxHooks();
        }
    }

    [Test]
    public async Task RetryProbe_DisposeWaitsAndSecondCallerJoins()
    {
        var probe = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var probes = 0;
        var frees = 0;
        var calls = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ =>
        {
            if (Interlocked.Increment(ref probes) == 1)
            {
                probe.TrySetResult();
                release.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
            }
            return false;
        };
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Interlocked.Increment(ref calls) == 1
            ? Task.FromException(new ZerobusException("first close failed", false)) : Task.CompletedTask;
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        ZerobusMultiplexedStream.DisposeStartedForTest = () => disposing.TrySetResult();
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        try
        {
            Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync(CancellationToken.None));
            var retry = Task.Run(() => stream.CloseAsync(CancellationToken.None));
            await probe.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var join = stream.CloseAsync(CancellationToken.None);
            var dispose = stream.DisposeAsync().AsTask();
            await disposing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(frees, Is.Zero);
            Assert.That(probes, Is.EqualTo(1));
            release.TrySetResult();
            // Dispose began before the retry was admitted: both callers get the rejection,
            // and Dispose runs the native close itself.
            Assert.CatchAsync<ObjectDisposedException>(async () => await retry.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.CatchAsync<ObjectDisposedException>(async () => await join.WaitAsync(TimeSpan.FromSeconds(5)));
            await dispose.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(calls, Is.EqualTo(2));
        }
        finally { release.TrySetResult(); ZerobusMultiplexedStream.DisposeStartedForTest = null; stream.Dispose(); ClearMuxHooks(); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeAsync_FallsBackToBlockingCloseBeforeFreeWhenScheduleFails(bool scheduleThrows)
    {
        var calls = new List<string>();
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseScheduleForTest = (BoolAsyncCallback _, IntPtr _, ref CResult result) =>
        {
            calls.Add("schedule");
            if (scheduleThrows) throw new EntryPointNotFoundException();
            result.Success = false;
            result.ErrorCode = 8;
            return false;
        };
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            calls.Add("close");
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedFreeForTest = _ => calls.Add("free");
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        try
        {
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(calls, Is.EqualTo(new[] { "schedule", "close", "free" }));
        }
        finally
        {
            stream.Dispose();
            NativeInterop.MultiplexedCloseScheduleForTest = null;
            ClearMuxHooks();
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeAsync_TracesAnyCloseFailureAndFrees(bool nonZerobus)
    {
        var frees = 0;
        var blockingCloses = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.FromException(nonZerobus
            ? new InvalidOperationException("close failure") : new ZerobusException("close failure", false));
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            Interlocked.Increment(ref blockingCloses);
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        var lines = new TraceLines(); Trace.Listeners.Add(lines);
        try
        {
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(lines.Lines, Has.Count.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
            Assert.That(blockingCloses, Is.Zero);
            Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
        }
        finally { Trace.Listeners.Remove(lines); stream.Dispose(); ClearMuxHooks(); }
    }

    [Test]
    public async Task RejectedDispose_JoinersRetryUntilHandleFreed()
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joining = 0;
        var frees = 0;
        var closed = false;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedCloseAsyncForTest = _ => { closeEntered.TrySetResult(); return native.Task; };
        NativeInterop.MultiplexedCloseForTest = _ => { Volatile.Write(ref closed, true); return new CResult { Success = true }; };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        ZerobusMultiplexedStream.DisposeJoinedForTest = () => { if (Interlocked.Increment(ref joining) == 2) joined.TrySetResult(); };
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        try
        {
            var first = stream.DisposeAsync().AsTask();
            var asyncJoin = stream.DisposeAsync().AsTask();
            var syncJoin = Task.Run(stream.Dispose);
            await joined.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // The first close must reach the native export before the test changes it.
            await closeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            NativeInterop.MultiplexedCloseAsyncForTest = _ => { Volatile.Write(ref closed, true); return Task.CompletedTask; };
            native.SetException(new ZerobusException("rejected", false, ZerobusErrorCode.BlockingInAckCallback, null));
            var error = Assert.ThrowsAsync<ZerobusException>(async () => await first.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            await Task.WhenAll(asyncJoin, syncJoin).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(frees, Is.EqualTo(1));
            await stream.DisposeAsync();
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { native.TrySetResult(); ZerobusMultiplexedStream.DisposeJoinedForTest = null; stream.Dispose(); ClearMuxHooks(); }
    }

    // A listener that disposes the stream with DisposeAsync while the close error is traced
    // must not block: DisposeAsync ends the dispose before it traces.
    [Test]
    public async Task DisposeAsync_CloseErrorTraceListenerDisposingStream_DoesNotBlock()
    {
        var freed = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.FromException(new ZerobusException("close failed", false));
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        var nestedFinished = false;
        using var listener = new ReentrantDisposeListener(() =>
            nestedFinished = stream.DisposeAsync().AsTask().Wait(TimeSpan.FromSeconds(30)));
        try
        {
            Trace.Listeners.Add(listener);
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(60));
            Assert.That(nestedFinished, Is.True, "DisposeAsync blocked in a trace listener");
            Assert.That(listener.NestedDisposeReturned, Is.True);
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            ClearMuxHooks();
        }
    }

    // A missing async export faults the returned task, as on ordinary streams; the call does not throw.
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

    // Dispose waits for a native async call whose caller already canceled its wait.
    [Test]
    public void Dispose_WaitsForNativeWorkAfterCallerCanceledWait()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var freed = 0;
        NativeInterop.MultiplexedFlushAsyncForTest = _ => gate.Task;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            using var cts = new CancellationTokenSource();
            var flush = stream.FlushAsync(cts.Token);
            cts.Cancel();
            Assert.That(async () => await flush, Throws.InstanceOf<OperationCanceledException>());

            var dispose = new Thread(() => stream.Dispose());
            dispose.Start();
            Assert.That(SpinWait.SpinUntil(
                () => dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(Volatile.Read(ref freed), Is.Zero);

            gate.TrySetResult();
            Assert.That(dispose.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            gate.TrySetResult();
            NativeInterop.MultiplexedFlushAsyncForTest = null;
            ClearMuxHooks();
        }
    }

    // An interrupt during the drain must not skip the teardown; it is re-armed after.
    [Test]
    public void Dispose_InterruptedWhileDraining_StillTearsDownAndRearms()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closes = 0;
        var freed = 0;
        NativeInterop.MultiplexedFlushAsyncForTest = _ => gate.Task;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            Interlocked.Increment(ref closes);
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        try
        {
            var stream = new ZerobusMultiplexedStream();
            stream.Initialize(FakeHandle);
            _ = stream.FlushAsync(CancellationToken.None);

            Exception? disposeError = null;
            var pendingInterrupt = false;
            var dispose = new Thread(() =>
            {
                try { stream.Dispose(); }
                catch (Exception e) { disposeError = e; }
                // Dispose re-arms the interrupt, so the next blocking call throws it.
                try { Thread.Sleep(TimeSpan.FromSeconds(30)); } catch (ThreadInterruptedException) { pendingInterrupt = true; }
            });
            dispose.Start();
            Assert.That(SpinWait.SpinUntil(
                () => dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            dispose.Interrupt();
            gate.TrySetResult();

            Assert.That(dispose.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(disposeError, Is.Null);
            Assert.That(pendingInterrupt, Is.True, "The interrupt was lost");
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            gate.TrySetResult();
            NativeInterop.MultiplexedFlushAsyncForTest = null;
            ClearMuxHooks();
        }
    }

    // An interrupt while the lifetime dispose waits for its write lock, behind a blocking call,
    // must not skip the teardown either.
    [Test]
    public void Dispose_InterruptedWaitingForLifetimeLock_StillTearsDownAndRearms()
    {
        var closes = 0;
        var freed = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            Interlocked.Increment(ref closes);
            return new CResult { Success = true };
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        // Stand in for a blocking Flush, which holds the read lock for its native call.
        var lifetimeLock = (ReaderWriterLockSlim)typeof(StreamLifetime)
            .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(LifetimeOf(stream))!;
        lifetimeLock.EnterReadLock();
        var held = true;
        try
        {
            Exception? disposeError = null;
            var pendingInterrupt = false;
            var dispose = new Thread(() =>
            {
                try { stream.Dispose(); }
                catch (Exception e) { disposeError = e; }
                try { Thread.Sleep(TimeSpan.FromSeconds(30)); } catch (ThreadInterruptedException) { pendingInterrupt = true; }
            });
            dispose.Start();
            Assert.That(SpinWait.SpinUntil(
                () => dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            dispose.Interrupt();
            lifetimeLock.ExitReadLock();
            held = false;

            Assert.That(dispose.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(disposeError, Is.Null);
            Assert.That(pendingInterrupt, Is.True, "The interrupt was lost");
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            if (held) lifetimeLock.ExitReadLock();
            ClearMuxHooks();
        }
    }

    // A rejected dispose reopens the stream under the async gate. A pending interrupt must not
    // skip the reopen while an async operation holds that gate, or a later dispose waits forever.
    [Test]
    public void Dispose_RejectedWithPendingInterruptAndContendedGate_ReopensAndRearms()
    {
        var freed = 0;
        var closeRejected = false;
        var stream = new ZerobusMultiplexedStream();
        var gate = typeof(ZerobusMultiplexedStream)
            .GetField("_asyncGate", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
        using var gateHeld = new ManualResetEventSlim();
        using var releaseGate = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            lock (gate)
            {
                gateHeld.Set();
                releaseGate.Wait();
            }
        });
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ =>
        {
            // Stand in for an async ingest that holds the gate, and leave an interrupt pending.
            holder.Start();
            gateHeld.Wait();
            Thread.CurrentThread.Interrupt();
            Volatile.Write(ref closeRejected, true);
            return new CResult { Success = false, ErrorCode = (int)ZerobusErrorCode.BlockingInAckCallback };
        };
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        try
        {
            stream.Initialize(FakeHandle);
            Exception? disposeError = null;
            var pendingInterrupt = false;
            var dispose = new Thread(() =>
            {
                try { stream.Dispose(); }
                catch (Exception e) { disposeError = e; }
                try { Thread.Sleep(TimeSpan.FromSeconds(30)); } catch (ThreadInterruptedException) { pendingInterrupt = true; }
            });
            dispose.Start();
            // After the rejected close, the next wait is the reopen's Monitor.Enter on the gate.
            Assert.That(SpinWait.SpinUntil(
                () => Volatile.Read(ref closeRejected) && dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            releaseGate.Set();
            Assert.That(holder.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(dispose.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.That(disposeError, Is.InstanceOf<ZerobusException>());
            Assert.That(((ZerobusException)disposeError!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(pendingInterrupt, Is.True, "The interrupt was lost");
            Assert.That(freed, Is.EqualTo(0));

            NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
            var second = Task.Run(stream.Dispose);
            Assert.That(second.Wait(TimeSpan.FromSeconds(120)), Is.True, "A later dispose hung");
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            releaseGate.Set();
            ClearMuxHooks();
        }
    }

    // A listener that disposes the stream while a close error is traced must not block.
    [Test]
    public void Dispose_CloseErrorTraceListenerDisposingStream_DoesNotBlock()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => throw new InvalidOperationException("close failed");
        var freed = 0;
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freed);
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(FakeHandle);
        using var listener = new ReentrantDisposeListener(() => stream.Dispose());
        try
        {
            Trace.Listeners.Add(listener);
            var dispose = Task.Run(() => stream.Dispose());
            Assert.That(dispose.Wait(TimeSpan.FromSeconds(120)), Is.True, "Dispose blocked in a trace listener");
            Assert.That(listener.NestedDisposeReturned, Is.True);
            Assert.That(freed, Is.EqualTo(1));
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            ClearMuxHooks();
        }
    }

    private static StreamLifetime LifetimeOf(ZerobusMultiplexedStream stream) =>
        (StreamLifetime)typeof(ZerobusMultiplexedStream)
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void AckDelegate(long messageId, IntPtr data);

    private sealed class HookAckCallback : IMultiplexedAckCallback
    {
        public Action? Hook { get; set; }
        public void OnAck(long messageId) => Hook?.Invoke();
        public void OnError(long messageId, string message) { }
    }

    private sealed class ReentrantDisposeListener(Action disposeStream) : TraceListener
    {
        private int _armed = 1;
        public volatile bool NestedDisposeReturned;

        public override void TraceEvent(TraceEventCache? eventCache, string source, TraceEventType eventType,
            int id, string? message)
        {
            if (Interlocked.Exchange(ref _armed, 0) != 1) return;
            disposeStream();
            NestedDisposeReturned = true;
        }

        public override void Write(string? message) { }
        public override void WriteLine(string? message) { }
    }

    // An invalid JSON batch faults its task; the call itself does not throw.
    [TestCase(true)]
    [TestCase(false)]
    public void JsonBatchAsync_InvalidRecord_FaultsTaskBeforeDisposedCheck(bool nulRecord)
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var inner = new ZerobusMultiplexedStream();
        inner.Initialize(FakeHandle);
        var stream = new JsonZerobusMultiplexedStream(inner);
        stream.Dispose();
        try
        {
            var records = nulRecord ? new string[] { null! } : ["{\0}"];
            var task = stream.IngestRecordsAsync(records);
            Assert.That(async () => await task, nulRecord
                ? Throws.InstanceOf<ArgumentNullException>()
                : Throws.InstanceOf<ArgumentException>());
        }
        finally
        {
            ClearMuxHooks();
        }
    }

    [Test]
    public void JsonBatchAsync_EncodesValidatedReferences()
    {
        string[] records = ["{\"text\":\"original\"}"];
        string? encoded = null;
        NativeInterop.BeforeAsyncScheduleForTest = () => records[0] = "{\0}";
        NativeInterop.MultiplexedJsonBatchEncodedForTest = pointers =>
        {
            encoded = Marshal.PtrToStringUTF8(Marshal.ReadIntPtr(pointers));
            throw new InvalidOperationException();
        };
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var inner = new ZerobusMultiplexedStream();
        inner.Initialize(FakeHandle);
        var stream = new JsonZerobusMultiplexedStream(inner);
        try
        {
            Assert.ThrowsAsync<InvalidOperationException>(() => stream.IngestRecordsAsync(records));
            Assert.That(encoded, Is.EqualTo("{\"text\":\"original\"}"));
        }
        finally
        {
            NativeInterop.BeforeAsyncScheduleForTest = null;
            NativeInterop.MultiplexedJsonBatchEncodedForTest = null;
            stream.Dispose();
            ClearMuxHooks();
        }
    }

    // A canceled async create is cleaned up inside the callback scope, also with flow suppressed.
    [TestCase(false)]
    [TestCase(true)]
    public void CanceledAsyncCreate_CleanupRunsOutsideCallbackScope(bool suppressFlow)
    {
        var created = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        var freed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        NativeInterop.SdkCreateMultiplexedStreamAsyncForTest = () => created.Task;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        // The cleanup disposes the stream asynchronously, so it closes through the async export.
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.CompletedTask;
        NativeInterop.MultiplexedFreeForTest = _ => freed.TrySetResult();
        try
        {
            using var sdk = new ZerobusSdk(IntPtr.Zero);
            using var cts = new CancellationTokenSource();
            using (MultiplexedCallbackScope.EnterFlowing())
            using (IDisposable? suppressed = suppressFlow ? ExecutionContext.SuppressFlow() : null)
            {
                var create = sdk.CreateJsonMultiplexedStreamAsync(
                    new TableProperties("catalog.schema.table"), StreamAuth.OAuth("id", "secret"), 1,
                    cancellationToken: cts.Token);
                cts.Cancel();
                Assert.That(async () => await create, Throws.InstanceOf<OperationCanceledException>());

                // The cleanup must finish while the callback scope is still active.
                created.TrySetResult(FakeHandle);
                Assert.That(freed.Task.Wait(TimeSpan.FromSeconds(120)), Is.True,
                    "The canceled create was not cleaned up inside the callback scope");
            }
        }
        finally
        {
            created.TrySetResult(FakeHandle);
            NativeInterop.SdkCreateMultiplexedStreamAsyncForTest = null;
            ClearMuxHooks();
        }
    }

    private static void ClearMuxHooks()
    {
        NativeInterop.MultiplexedIsClosedForTest = null;
        NativeInterop.MultiplexedCloseForTest = null;
        NativeInterop.MultiplexedCloseAsyncForTest = null;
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

    private sealed class TraceLines : TraceListener
    {
        internal readonly ConcurrentQueue<string> Lines = new();
        public override void Write(string? message) { }
        public override void WriteLine(string? message) => Lines.Enqueue(message ?? "");
    }
}
#endif
