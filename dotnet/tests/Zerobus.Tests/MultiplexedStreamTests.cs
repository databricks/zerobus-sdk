#if DEBUG
using System.Diagnostics;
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

    // Dispose waits for a native async call whose caller already canceled its wait,
    // and frees the handle only after that call completes.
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

    // An interrupt while the disposing thread waits for a native async call must not
    // skip the native close and free. The interrupt is re-raised after the teardown.
    [Test]
    public void Dispose_InterruptedWhileDraining_StillTearsDownAndRethrows()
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
            var dispose = new Thread(() =>
            {
                try { stream.Dispose(); }
                catch (Exception e) { disposeError = e; }
            });
            dispose.Start();
            Assert.That(SpinWait.SpinUntil(
                () => dispose.ThreadState.HasFlag(System.Threading.ThreadState.WaitSleepJoin),
                TimeSpan.FromSeconds(120)), Is.True);
            dispose.Interrupt();
            gate.TrySetResult();

            Assert.That(dispose.Join(TimeSpan.FromSeconds(120)), Is.True);
            Assert.Multiple(() =>
            {
                Assert.That(disposeError, Is.InstanceOf<ThreadInterruptedException>());
                Assert.That(closes, Is.EqualTo(1));
                Assert.That(freed, Is.EqualTo(1));
                Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
            });
        }
        finally
        {
            gate.TrySetResult();
            NativeInterop.MultiplexedFlushAsyncForTest = null;
            ClearMuxHooks();
        }
    }

    // A trace listener that disposes the stream on the thread reporting a close error
    // must return at once: the error is traced only after the dispose is marked done.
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
            Assert.Multiple(() =>
            {
                Assert.That(listener.NestedDisposeReturned, Is.True);
                Assert.That(freed, Is.EqualTo(1));
            });
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            ClearMuxHooks();
        }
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

    // An invalid JSON batch faults its task before the disposed check, as the protobuf
    // batch does: the call itself does not throw.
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

    // A canceled async create cleans up its stream after the caller stops waiting. The
    // cleanup must not inherit the headers provider's callback scope, or its Dispose is
    // rejected and the handle leaks.
    [Test]
    public void CanceledAsyncCreate_CleanupRunsOutsideCallbackScope()
    {
        var created = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        var freed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        NativeInterop.SdkCreateMultiplexedStreamAsyncForTest = () => created.Task;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => freed.TrySetResult();
        try
        {
            using var sdk = new ZerobusSdk(IntPtr.Zero);
            using var cts = new CancellationTokenSource();
            using (MultiplexedCallbackScope.EnterFlowing())
            {
                var create = sdk.CreateJsonMultiplexedStreamAsync(
                    new TableProperties("catalog.schema.table"), StreamAuth.OAuth("id", "secret"), 1,
                    cancellationToken: cts.Token);
                cts.Cancel();
                Assert.That(async () => await create, Throws.InstanceOf<OperationCanceledException>());

                // The native create completes after the caller stopped waiting; the
                // cleanup must dispose the stream while the scope is still active.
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
