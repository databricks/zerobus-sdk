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
            // One rejected blocking operation per trampoline covers the guard;
            // the full rejected-call list is pinned in the integration tests.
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
            Assert.That(errors, Has.Count.EqualTo(2));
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
            NativeInterop.MultiplexedIsClosedForTest = null;
            NativeInterop.MultiplexedCloseForTest = null;
            NativeInterop.MultiplexedFreeForTest = null;
            registration.Release();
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
    public void FailedNativeCreate_ReleasesRegistration()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var weak = FailedCreate(sdk);
        Collect();
        Assert.That(weak.IsAlive, Is.False);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailedCreate(ZerobusSdk sdk)
    {
        var callback = new Callback();
        var weak = new WeakReference(callback);
        var options = new MultiplexedStreamOptions { AckCallback = callback };
        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateJsonMultiplexedStream(
            new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1, options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        return weak;
    }

#if DEBUG
    [Test]
    [NonParallelizable]
    public void BeforeNativeEntry_ReleasesRegistration()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        NativeInterop.BeforeStreamAuthCreateCallForTest = () => throw new InvalidOperationException("before entry");
        try
        {
            var weak = BeforeEntryCreate(sdk);
            Collect();
            Assert.That(weak.IsAlive, Is.False);
        }
        finally { NativeInterop.BeforeStreamAuthCreateCallForTest = null; }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference BeforeEntryCreate(ZerobusSdk sdk)
    {
        var callback = new Callback();
        var weak = new WeakReference(callback);
        Assert.Throws<InvalidOperationException>(() => sdk.CreateJsonMultiplexedStream(
            new TableProperties("table"), StreamAuth.OAuth("id", "secret"), 1,
            new MultiplexedStreamOptions { AckCallback = callback }));
        return weak;
    }
#endif

    private static void Collect() { GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect(); }
}
