using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

// The FFI owns the GCHandle after native create is entered. Its free hook releases
// it only after the last native owner and callback have finished, even on failure.
internal sealed unsafe class MultiplexedAckCallbackRegistration
{
    private readonly IMultiplexedAckCallback _callback;
    private GCHandle _handle;

    private MultiplexedAckCallbackRegistration(IMultiplexedAckCallback callback)
    {
        _callback = callback;
        _handle = GCHandle.Alloc(this);
    }

    internal static MultiplexedAckCallbackRegistration? Create(IMultiplexedAckCallback? callback) =>
        callback is null ? null : new(callback);

    internal (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) NativeParameters => (
        (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, void>)&OnAckNative,
        (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, IntPtr, void>)&OnErrorNative,
        GCHandle.ToIntPtr(_handle),
        (IntPtr)(delegate* unmanaged[Cdecl]<IntPtr, void>)&FreeNative);

    // Call only when native create was not entered, or by its free hook.
    internal void Release() => _handle.Free();

    private static MultiplexedAckCallbackRegistration? Resolve(IntPtr data) =>
        data == IntPtr.Zero ? null : GCHandle.FromIntPtr(data).Target as MultiplexedAckCallbackRegistration;

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnAckNative(long messageId, IntPtr data)
    {
        using var scope = MultiplexedCallbackScope.Enter();
        try { Resolve(data)?._callback.OnAck(messageId); }
        catch (Exception ex) { ReportFailure("OnAck", messageId, ex); }
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnErrorNative(long messageId, IntPtr message, IntPtr data)
    {
        using var scope = MultiplexedCallbackScope.Enter();
        try
        {
            var text = Marshal.PtrToStringUTF8(message) ?? string.Empty;
            Resolve(data)?._callback.OnError(messageId, text);
        }
        catch (Exception ex) { ReportFailure("OnError", messageId, ex); }
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void FreeNative(IntPtr data)
    {
        try { Resolve(data)?.Release(); }
        catch { /* An exception must not cross the native boundary. */ }
    }

    private static void ReportFailure(string method, long messageId, Exception ex)
    {
        try
        {
            var message = $"Zerobus: IMultiplexedAckCallback.{method} threw for message ID {messageId}.";
            if (!NativeLogBridge.TryLogManagedCallbackFailure(message, ex))
                Trace.TraceError($"{message} {ex}");
        }
        catch { /* A logger or trace listener must not unwind into native code. */ }
    }
}
