using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class MultiplexedAckCallbackTests
{
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void AckDelegate(long messageId, IntPtr data);
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void ErrorDelegate(long messageId, IntPtr message, IntPtr data);
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void FreeDelegate(IntPtr data);

    private sealed class TestHeadersProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>
        {
            ["authorization"] = "Bearer test",
            ["x-databricks-zerobus-table-name"] = "test_table",
        };
    }

#if DEBUG
    private static void ClearMuxTestHooks()
    {
        NativeInterop.MultiplexedIsClosedForTest = null;
        NativeInterop.MultiplexedCloseForTest = null;
        NativeInterop.MultiplexedCloseAsyncForTest = null;
        NativeInterop.MultiplexedFreeForTest = null;
        NativeInterop.MultiplexedFlushAsyncForTest = null;
        NativeInterop.MultiplexedWaitForMessageIdForTest = null;
    }
#endif

    private sealed class Callback : IMultiplexedAckCallback
    {
        public List<long> Acks { get; } = [];
        public List<(long, string)> Errors { get; } = [];
        public Action? Hook { get; set; }
        public bool Throw { get; set; }
        public void OnAck(long messageId) { Acks.Add(messageId); Hook?.Invoke(); if (Throw) throw new InvalidOperationException("ack failure"); }
        public void OnError(long messageId, string message) { Errors.Add((messageId, message)); Hook?.Invoke(); if (Throw) throw new InvalidOperationException("error failure"); }
    }

    [Test]
    [NonParallelizable]
    public void Trampolines_CopyErrorAndContainExceptions()
    {
        var callback = new Callback { Throw = true };
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        var onAck = Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck);
        var onError = Marshal.GetDelegateForFunctionPointer<ErrorDelegate>(native.OnError);
        var free = Marshal.GetDelegateForFunctionPointer<FreeDelegate>(native.Free);
        var text = Marshal.StringToCoTaskMemUTF8("échec 😀");
        var logger = new NativeLogBridgeTests.StubLoggerFactory();
        try
        {
            ZerobusSdk.SetLoggerFactory(logger);
            onAck(-10, native.UserData);
            onError(-11, text, native.UserData);
            callback.Throw = false;
            onAck(7, native.UserData);
            Assert.That(callback.Acks, Is.EqualTo(new long[] { -10, 7 }));
            Assert.That(callback.Errors, Is.EqualTo(new[] { (-11L, "échec 😀") }));
            Assert.That(logger.Entries, Is.EqualTo(new[]
            {
                ("Databricks.Zerobus", LogLevel.Error, "Zerobus: IMultiplexedAckCallback.OnAck threw for message ID -10."),
                ("Databricks.Zerobus", LogLevel.Error, "Zerobus: IMultiplexedAckCallback.OnError threw for message ID -11."),
            }));
        }
        finally
        {
            ZerobusSdk.SetLoggerFactory(null);
            Marshal.FreeCoTaskMem(text);
            free(native.UserData);
        }
    }

    [Test]
    [NonParallelizable]
    public void Trampoline_TraceFallbackContainsListenerFailure()
    {
        var callback = new Callback { Throw = true };
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        var recorded = new NativeStreamStatBridgeTests.RecordingTraceListener();
        var throwing = new NativeStreamStatBridgeTests.RecordingTraceListener(throws: true);
        ZerobusSdk.SetLoggerFactory(null);
        Trace.Listeners.Add(recorded);
        Trace.Listeners.Add(throwing);
        try
        {
            var onAck = Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck);
            Assert.DoesNotThrow(() => onAck(-1, native.UserData));
            Assert.That(recorded.Lines, Has.Some.Contains("IMultiplexedAckCallback.OnAck threw for message ID -1."));
        }
        finally
        {
            Trace.Listeners.Remove(throwing);
            Trace.Listeners.Remove(recorded);
            registration.Release();
        }
    }

    [Test]
    public void CallbackGuard_RejectsMuxOperationsBeforeLock()
    {
        var stream = new ZerobusMultiplexedStream();
        var callback = new Callback();
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        var errors = new List<Exception?>();
        try
        {
            // Check the blocking guard through both callback trampolines.
            callback.Hook = () =>
            {
                try { stream.Flush(); errors.Add(null); }
                catch (Exception error) { errors.Add(error); }
            };
            var onAck = Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck);
            var onError = Marshal.GetDelegateForFunctionPointer<ErrorDelegate>(native.OnError);
            onAck(-1, native.UserData);
            callback.Hook = () =>
            {
                try { stream.Dispose(); errors.Add(null); }
                catch (Exception error) { errors.Add(error); }
            };
            onError(-2, IntPtr.Zero, native.UserData);
            callback.Hook = () =>
            {
                try { _ = stream.DisposeAsync(); errors.Add(null); }
                catch (Exception error) { errors.Add(error); }
            };
            onAck(-5, native.UserData);
            Assert.That(errors, Has.Count.EqualTo(3));
            foreach (var error in errors)
            {
                Assert.That(error, Is.TypeOf<ZerobusException>());
                Assert.That(((ZerobusException)error!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
                Assert.That(((ZerobusException)error).IsRetryable, Is.False);
                Assert.That(((ZerobusException)error).RawMessage, Is.EqualTo(MultiplexedCallbackScope.BlockingMessage));
            }
            // A normal callback leaves no flag behind.
            Assert.That(MultiplexedCallbackScope.InCallback, Is.False);

            // A throwing callback leaves no flag behind either.
            callback.Hook = null;
            callback.Throw = true;
            Assert.DoesNotThrow(() => onAck(-3, native.UserData));
            Assert.DoesNotThrow(() => onError(-4, IntPtr.Zero, native.UserData));
            Assert.That(MultiplexedCallbackScope.InCallback, Is.False);
        }
        finally { registration.Release(); stream.Dispose(); }
    }

    private sealed class OrdinaryHookCallback : IAckCallback
    {
        public Action? Hook { get; set; }
        public void OnAck(long offset) => Hook?.Invoke();
        public void OnError(long offset, string message) => Hook?.Invoke();
    }

    // Same check as CallbackGuard_RejectsMuxOperationsBeforeLock, but the hook runs from the
    // ordinary IAckCallback trampoline. That trampoline sets only AckCallbackRegistration's
    // thread flag, so the guard must read that term to reject these calls.
    [Test]
    public void CallbackGuard_RejectsMuxOperationsFromOrdinaryAckTrampoline()
    {
        var stream = new ZerobusMultiplexedStream();
        var callback = new OrdinaryHookCallback();
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);
        var registration = AckCallbackRegistration.Attach(callback, ref native)!;
        var errors = new List<Exception?>();
        try
        {
            callback.Hook = () =>
            {
                try { stream.Flush(); errors.Add(null); }
                catch (Exception error) { errors.Add(error); }
            };
            var onAck = Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.AckOnAck);
            var onError = Marshal.GetDelegateForFunctionPointer<ErrorDelegate>(native.AckOnError);
            onAck(-1, native.AckUserData);
            callback.Hook = () =>
            {
                try { stream.Dispose(); errors.Add(null); }
                catch (Exception error) { errors.Add(error); }
            };
            onError(-2, IntPtr.Zero, native.AckUserData);
            Assert.That(errors, Has.Count.EqualTo(2));
            foreach (var error in errors)
            {
                Assert.That(error, Is.TypeOf<ZerobusException>());
                Assert.That(((ZerobusException)error!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
                Assert.That(((ZerobusException)error).IsRetryable, Is.False);
            }
            Assert.That(MultiplexedCallbackScope.InCallback, Is.False);
        }
        finally { registration.Release(); stream.Dispose(); }
    }

#if DEBUG
    private static readonly IntPtr FakeHandle = new(42);

    [Test]
    [NonParallelizable]
    public async Task DisposeAsync_FromCallbackRejectsBeforeCloseAndFree()
    {
        var closes = 0;
        var frees = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => { closes++; return Task.CompletedTask; };
        NativeInterop.MultiplexedFreeForTest = _ => frees++;
        var stream = new ZerobusMultiplexedStream(); stream.Initialize(FakeHandle);
        var callback = new Callback();
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        Exception? error = null;
        callback.Hook = () =>
        {
            try { _ = stream.DisposeAsync(); }
            catch (Exception ex) { error = ex; }
        };
        try
        {
            Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck)(1, native.UserData);
            Assert.That(error, Is.TypeOf<ZerobusException>());
            Assert.That(((ZerobusException)error!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(((ZerobusException)error).IsRetryable, Is.False);
            Assert.That(closes, Is.Zero);
            Assert.That(frees, Is.Zero);
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(closes, Is.EqualTo(1));
            Assert.That(frees, Is.EqualTo(1));
        }
        finally { await stream.DisposeAsync(); ClearMuxTestHooks(); registration.Release(); }
    }

    // IsClosed is allowed from a mux ack callback: it must not hit the callback
    // guard. The result is recorded inside the trampoline and asserted after it.
    [Test]
    [NonParallelizable]
    public void IsClosed_FromAckTrampoline_IsAllowed()
    {
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseForTest = _ => new CResult { Success = true };
        NativeInterop.MultiplexedFreeForTest = _ => { };
        var stream = new ZerobusMultiplexedStream();
        var callback = new Callback();
        var registration = MultiplexedAckCallbackRegistration.Create(callback)!;
        var native = registration.NativeParameters;
        Exception? error = null;
        var closed = true;
        try
        {
            stream.Initialize(FakeHandle);
            callback.Hook = () =>
            {
                try { closed = stream.IsClosed(); }
                catch (Exception ex) { error = ex; }
            };
            Marshal.GetDelegateForFunctionPointer<AckDelegate>(native.OnAck)(-1, native.UserData);
            Assert.That(error, Is.Null);
            Assert.That(closed, Is.False);
            Assert.That(MultiplexedCallbackScope.InCallback, Is.False);
        }
        finally
        {
            // Dispose while the hooks still stand: they stand in for the native
            // close and free of the fake handle.
            stream.Dispose();
            ClearMuxTestHooks();
            registration.Release();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task DisposeAsync_DrainsPendingNativeFlushBeforeCloseAndFree()
    {
        var flushCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var events = new List<string>();
        NativeInterop.MultiplexedIsClosedForTest = _ => false;
        NativeInterop.MultiplexedCloseAsyncForTest = _ =>
        {
            events.Add(flushCompletion.Task.IsCompleted ? "close" : "close before flush end");
            return Task.CompletedTask;
        };
        NativeInterop.MultiplexedFreeForTest = _ =>
            events.Add(flushCompletion.Task.IsCompleted ? "free" : "free before flush end");
        NativeInterop.MultiplexedFlushAsyncForTest = _ => flushCompletion.Task;
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(new IntPtr(1));
        try
        {
            var flush = stream.FlushAsync(CancellationToken.None);
            var dispose = stream.DisposeAsync();
            Assert.That(dispose.IsCompleted, Is.False, "dispose must wait for the native flush task");
            Assert.That(events, Is.Empty, "the handle must stay alive while flush is pending");
            // The native mux is still open, but the draining dispose admits no new calls.
            Assert.That(SpinWait.SpinUntil(stream.IsClosed, TimeSpan.FromSeconds(30)), Is.True);
            Assert.Throws<ObjectDisposedException>(() => stream.FlushAsync(CancellationToken.None));
            Assert.That(events, Is.Empty, "the handle must stay alive while flush is pending");

            flushCompletion.TrySetResult();
            await flush;
            await dispose;
            Assert.Throws<ObjectDisposedException>(() => stream.FlushAsync(CancellationToken.None));
            Assert.That(events, Is.EqualTo(new[] { "close", "free" }));
        }
        finally
        {
            flushCompletion.TrySetResult();
            await stream.DisposeAsync();
            ClearMuxTestHooks();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task DisposeAsyncDoesNotBlockCallerWhileSyncCallHoldsLifetimeLock()
    {
        using var releaseWait = new ManualResetEventSlim();
        var waitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposeReturned = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var freeCount = 0;
        NativeInterop.MultiplexedIsClosedForTest = _ => true;
        NativeInterop.MultiplexedCloseAsyncForTest = _ => Task.CompletedTask;
        NativeInterop.MultiplexedFreeForTest = _ => Interlocked.Increment(ref freeCount);
        NativeInterop.MultiplexedWaitForMessageIdForTest = (_, _) =>
        {
            waitEntered.TrySetResult();
            releaseWait.Wait();
        };
        var stream = new ZerobusMultiplexedStream();
        stream.Initialize(new IntPtr(1));

        var wait = Task.Run(() => stream.WaitForMessageId(1));
        try
        {
            await waitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var disposeCaller = Task.Run(() => disposeReturned.TrySetResult(stream.DisposeAsync().AsTask()));
            var dispose = await disposeReturned.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(dispose.IsCompleted, Is.False);
            Assert.That(freeCount, Is.Zero);

            releaseWait.Set();
            await wait.WaitAsync(TimeSpan.FromSeconds(10));
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            await disposeCaller.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(freeCount, Is.EqualTo(1));
        }
        finally
        {
            releaseWait.Set();
            await stream.DisposeAsync();
            ClearMuxTestHooks();
        }
    }
#endif

    [Test]
    public void Registration_RootsCallbackUntilFreeHook()
    {
        var (native, weak) = CreateRegistration();
        Collect();
        Assert.That(weak.IsAlive, Is.True);
        Marshal.GetDelegateForFunctionPointer<FreeDelegate>(native.Free)(native.UserData);
        Collect();
        Assert.That(weak.IsAlive, Is.False);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ((IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) Native, WeakReference Weak) CreateRegistration()
    {
        var callback = new Callback();
        return (MultiplexedAckCallbackRegistration.Create(callback)!.NativeParameters, new WeakReference(callback));
    }

    [Test]
    public void AsyncMuxArgumentValidation_FaultsReturnedTask()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var create = sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 0);
        Assert.That(create.IsFaulted, Is.True);
        Assert.That(async () => await create, Throws.InstanceOf<ArgumentOutOfRangeException>());

        var stream = new JsonZerobusMultiplexedStream(new ZerobusMultiplexedStream());
        var ingest = stream.IngestRecordAsync("bad\0record");
        Assert.That(ingest.IsFaulted, Is.True);
        Assert.That(async () => await ingest, Throws.InstanceOf<ArgumentException>());
    }

    // Async mux creates may start inside an ack callback; only the sync creates are rejected.
    // The stub SDK's own error may fault the task, but never with the callback rejection.
    [Test]
    public async Task AsyncCreates_StartFromAckCallbackScope()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using (MultiplexedCallbackScope.Enter())
        {
            Assert.That(MultiplexedCallbackScope.InCallback, Is.True);
            var json = sdk.CreateJsonMultiplexedStreamAsync(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1);
            var proto = sdk.CreateProtoMultiplexedStreamAsync(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1);
            Assert.That(json, Is.Not.Null);
            Assert.That(proto, Is.Not.Null);
            foreach (var create in new Task[] { json, proto })
            {
                Exception? error = null;
                try { await create.WaitAsync(TimeSpan.FromSeconds(5)); }
                catch (Exception caught) { error = caught; }
                Assert.That(error is ZerobusException { ErrorCode: ZerobusErrorCode.BlockingInAckCallback },
                    Is.False, "an async create must not be rejected from an ack callback");
            }
        }
        Assert.That(MultiplexedCallbackScope.InCallback, Is.False);
    }

    [TestCase(false)]
    [TestCase(true)]
    public void FailedNativeCreate_ReleasesRegistration(bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var weak = FailedCreate(sdk, useAsync);
        Collect();
        Assert.That(weak.IsAlive, Is.False);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailedCreate(ZerobusSdk sdk, bool useAsync)
    {
        var callback = new Callback();
        var weak = new WeakReference(callback);
        var options = new MultiplexedStreamOptions { AckCallback = callback };
        var ex = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(() => sdk.CreateJsonMultiplexedStreamAsync(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1, options))
            : Assert.Throws<ZerobusException>(() => sdk.CreateJsonMultiplexedStream(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1, options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        return weak;
    }

    [TestCase(false)]
    [TestCase(true)]
    public void FailedNativeAsyncCreate_ReleasesAuthBridges(bool federated)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var provider = new TestHeadersProvider();
        Func<string> supplier = () => "idp-token";
        var auth = federated ? StreamAuth.Federated(supplier) : StreamAuth.Headers(provider);
        var ex = Assert.ThrowsAsync<ZerobusException>(
            () => sdk.CreateJsonMultiplexedStreamAsync(new TableProperties("table"), auth, 1));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
#if DEBUG
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
#endif
    }

#if DEBUG
    [TestCase(false, false, "CreateMultiplexedStream")]
    [TestCase(true, false, "CreateJsonMultiplexedStreamAsync")]
    [TestCase(true, true, "CreateProtoMultiplexedStreamAsync")]
    [NonParallelizable]
    public void MissingMuxCreateExport_MapsErrorAndReleasesCallbacks(bool useAsync, bool proto, string feature)
    {
        var provider = new TestHeadersProvider();
        // A missing export fails at binding, after the entry flag is set.
        NativeInterop.AfterStreamAuthCreateEntryForTest = () => throw new EntryPointNotFoundException("missing");
        try
        {
            var weak = MissingCreateExport(provider, useAsync, proto, feature);
            Collect();
            Assert.That(weak.IsAlive, Is.False);
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        }
        finally { NativeInterop.AfterStreamAuthCreateEntryForTest = null; }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference MissingCreateExport(
        TestHeadersProvider provider, bool useAsync, bool proto, string feature)
    {
        var callback = new Callback();
        var weak = new WeakReference(callback);
        var options = default(CStreamConfigurationOptions);
        var auth = StreamAuth.Headers(provider);
        byte[] descriptor = proto ? [1] : [];
        var ex = Assert.Throws<ZerobusException>(() =>
        {
            if (useAsync)
                _ = NativeInterop.SdkCreateMultiplexedStreamAsync(IntPtr.Zero, "table", descriptor, auth, 1, ref options, callback);
            else
                _ = NativeInterop.SdkCreateMultiplexedStream(IntPtr.Zero, "table", descriptor, auth, 1, ref options, callback);
        });
        var export = useAsync ? "zerobus_sdk_create_multiplexed_stream_async" : "zerobus_sdk_create_multiplexed_stream";
        Assert.That(ex!.Message, Does.Contain($"does not export {export}:")
            .And.Contain($"{feature} needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.InnerException, Is.TypeOf<EntryPointNotFoundException>());
        return weak;
    }

    [TestCase(false)]
    [TestCase(true)]
    [NonParallelizable]
    public void BeforeNativeEntry_ReleasesRegistration(bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        NativeInterop.BeforeStreamAuthCreateCallForTest = () => throw new InvalidOperationException("before entry");
        try
        {
            var weak = BeforeEntryCreate(sdk, useAsync);
            Collect();
            Assert.That(weak.IsAlive, Is.False);
        }
        finally { NativeInterop.BeforeStreamAuthCreateCallForTest = null; }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference BeforeEntryCreate(ZerobusSdk sdk, bool useAsync)
    {
        var callback = new Callback();
        var weak = new WeakReference(callback);
        if (useAsync)
            Assert.ThrowsAsync<InvalidOperationException>(() => sdk.CreateJsonMultiplexedStreamAsync(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1,
                new MultiplexedStreamOptions { AckCallback = callback }));
        else
            Assert.Throws<InvalidOperationException>(() => sdk.CreateJsonMultiplexedStream(
                new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1,
                new MultiplexedStreamOptions { AckCallback = callback }));
        return weak;
    }
#endif

    private static void Collect() { GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect(); }
}
