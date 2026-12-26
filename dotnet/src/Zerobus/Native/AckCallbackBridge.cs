// Bridges a managed IAckCallback to the FFI ack callbacks (ack_on_ack / ack_on_error).
// Each native stream owns one reference to an AckCallbackRegistration. The registration
// roots itself through a GCHandle that the native stream receives as ack_user_data, so the
// managed callback stays alive while the native code can call it.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Reference-counted owner of an <see cref="IAckCallback"/> and its <see cref="GCHandle"/>.
/// The creating operation holds one reference. Each <see cref="ZerobusStream"/> that wraps a
/// native stream holds one more, released after the native stream is freed; a recreate
/// acquires one before the native recreate. The GCHandle is freed when the count reaches zero.
/// </summary>
internal sealed unsafe class AckCallbackRegistration
{
    [ThreadStatic] private static bool t_inCallback;

    private readonly IAckCallback _callback;
    private GCHandle _handle;
    private int _refCount;

    internal static bool InCallback => t_inCallback;

    private AckCallbackRegistration(IAckCallback callback)
    {
        _callback = callback;
        _handle = GCHandle.Alloc(this);
        _refCount = 1;
    }

    /// <summary>
    /// Registers <paramref name="callback"/> in <paramref name="config"/>. Returns null, and
    /// leaves <paramref name="config"/> without callbacks, when there is no callback.
    /// The returned registration holds one reference that the caller must release or hand over.
    /// </summary>
    internal static AckCallbackRegistration? Attach(IAckCallback? callback, ref CStreamConfigurationOptions config)
    {
        if (callback is null)
            return null;

        var registration = new AckCallbackRegistration(callback);
        config.AckOnAck = (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, void>)&OnAckNative;
        config.AckOnError = (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, IntPtr, void>)&OnErrorNative;
        config.AckUserData = GCHandle.ToIntPtr(registration._handle);
        return registration;
    }

    /// <summary>Adds a reference. Call only while holding a live reference.</summary>
    internal void AddRef()
    {
        if (Interlocked.Increment(ref _refCount) == 1)
            throw new InvalidOperationException("The ack callback registration was already released.");
    }

    /// <summary>Drops a reference; the last release frees the GCHandle.</summary>
    internal void Release()
    {
        if (Interlocked.Decrement(ref _refCount) == 0)
            _handle.Free();
    }

    private static AckCallbackRegistration? Resolve(IntPtr userData)
    {
        if (userData == IntPtr.Zero)
            return null;
        return GCHandle.FromIntPtr(userData).Target as AckCallbackRegistration;
    }

    // Exceptions must not unwind into native code. Trampolines catch everything and report it.
    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnAckNative(long offset, IntPtr userData)
    {
        var wasInCallback = t_inCallback;
        t_inCallback = true;
        try
        {
            Resolve(userData)?._callback.OnAck(offset);
        }
        catch (Exception ex)
        {
            ReportFailure("OnAck", offset, ex);
        }
        finally
        {
            t_inCallback = wasInCallback;
        }
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnErrorNative(long offset, IntPtr message, IntPtr userData)
    {
        var wasInCallback = t_inCallback;
        t_inCallback = true;
        try
        {
            var text = Marshal.PtrToStringUTF8(message) ?? string.Empty;
            Resolve(userData)?._callback.OnError(offset, text);
        }
        catch (Exception ex)
        {
            ReportFailure("OnError", offset, ex);
        }
        finally
        {
            t_inCallback = wasInCallback;
        }
    }

    // Runs inside [UnmanagedCallersOnly] entry points, so no exception may leave it: not from
    // building the message, the logger bridge (including its type initializer), or a trace
    // listener.
    private static void ReportFailure(string method, long offset, Exception ex)
    {
        try
        {
            var message = $"Zerobus: IAckCallback.{method} threw for offset {offset}.";
            if (!NativeLogBridge.TryLogManagedCallbackFailure(message, ex))
                Trace.TraceError($"{message} {ex}");
        }
        catch
        {
        }
    }
}
