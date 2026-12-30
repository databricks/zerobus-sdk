#if DEBUG
using System.Collections.Concurrent;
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
            release.TrySetResult();
            try { await Task.WhenAll(sync, asyncClose).WaitAsync(TimeSpan.FromSeconds(5)); } catch (ZerobusException) { }
            Assert.That(new[] { sync, asyncClose }.Count(t => t.IsFaulted), Is.EqualTo(failure ? 1 : 0));
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { release.TrySetResult(); stream.Dispose(); ClearMuxHooks(); }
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
    public async Task DisposeAsync_TracesAnyCloseFailureAndFrees(bool nonZerobus)
    {
        var frees = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.FromException(nonZerobus
            ? new InvalidOperationException("close failure") : new ZerobusException("close failure", false));
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref frees);
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        var lines = new TraceLines(); Trace.Listeners.Add(lines);
        try
        {
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(lines.Lines, Has.Count.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
            Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
        }
        finally { Trace.Listeners.Remove(lines); stream.Dispose(); ClearMuxHooks(); }
    }

    [Test]
    public async Task RejectedDispose_JoinersRetryUntilHandleFreed()
    {
        var native = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joining = 0;
        var frees = 0;
        var closed = false;
        NativeInterop.MultiplexedIsClosedForTest = _ => Volatile.Read(ref closed);
        NativeInterop.MultiplexedCloseAsyncForTest = _ => native.Task;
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
