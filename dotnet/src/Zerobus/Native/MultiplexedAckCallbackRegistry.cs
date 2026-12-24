// Bridges a managed IMultiplexedAckCallback to the ack parameters of the
// multiplexed create functions.

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Maps the integer key passed to the FFI as the mux <c>ack_user_data</c> to its
/// <see cref="IMultiplexedAckCallback"/>.
/// </summary>
/// <remarks>
/// Unlike <see cref="AckCallbackRegistry"/>, the FFI tells us when to drop a key:
/// it calls <c>free_ack_user_data</c> exactly once, after the last sub-stream
/// releases the callback, also when the create fails. So there is no reference
/// count, and the stream never releases the key itself; the SDK releases it
/// only when a create fails before the native call.
/// </remarks>
internal static class MultiplexedAckCallbackRegistry
{
    private static readonly ConcurrentDictionary<long, IMultiplexedAckCallback> s_callbacks = new();
    private static long s_nextKey;

    [ThreadStatic]
    private static bool t_inCallback;

    /// <summary>
    /// True while this thread runs an <see cref="IMultiplexedAckCallback"/> method.
    /// The mux streams check it before any lock, so a blocking call from a
    /// callback fails at once instead of waiting behind a Close or Dispose.
    /// </summary>
    internal static bool InCallback => t_inCallback;

    /// <summary>Registers <paramref name="callback"/> and returns its key, or 0 for null.</summary>
    public static long Register(IMultiplexedAckCallback? callback)
    {
        if (callback is null)
            return 0;
        var key = Interlocked.Increment(ref s_nextKey);
        s_callbacks[key] = callback;
        return key;
    }

    /// <summary>The number of registered callbacks (tests).</summary>
    internal static int Count => s_callbacks.Count;

    /// <summary>The ack parameters of a mux create call for <paramref name="key"/>; all zero for key 0.</summary>
    public static unsafe (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) NativeParameters(long key)
    {
        if (key == 0)
            return (IntPtr.Zero, IntPtr.Zero, IntPtr.Zero, IntPtr.Zero);
        return (
            (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, void>)&OnAckNative,
            (IntPtr)(delegate* unmanaged[Cdecl]<long, IntPtr, IntPtr, void>)&OnErrorNative,
            (IntPtr)key,
            (IntPtr)(delegate* unmanaged[Cdecl]<IntPtr, void>)&FreeNative);
    }

    /// <summary>Delivers an ack to the callback registered under <paramref name="key"/>.</summary>
    internal static void DispatchAck(long key, long messageId)
    {
        if (!s_callbacks.TryGetValue(key, out var callback))
            return;
        var outer = t_inCallback;
        t_inCallback = true;
        try
        {
            callback.OnAck(messageId);
        }
        catch (Exception ex)
        {
            CallbackDispatch.LogException($"IMultiplexedAckCallback.OnAck(message ID {messageId})", ex);
        }
        finally
        {
            t_inCallback = outer;
        }
    }

    /// <summary>Delivers an error to the callback registered under <paramref name="key"/>.</summary>
    internal static void DispatchError(long key, long messageId, string message)
    {
        if (!s_callbacks.TryGetValue(key, out var callback))
            return;
        var outer = t_inCallback;
        t_inCallback = true;
        try
        {
            callback.OnError(messageId, message);
        }
        catch (Exception ex)
        {
            CallbackDispatch.LogException($"IMultiplexedAckCallback.OnError(message ID {messageId})", ex);
        }
        finally
        {
            t_inCallback = outer;
        }
    }

    /// <summary>Drops <paramref name="key"/>; what the FFI's free hook does.</summary>
    internal static void Release(long key)
    {
        if (key != 0)
            s_callbacks.TryRemove(key, out _);
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnAckNative(long messageId, IntPtr userData)
    {
        try
        {
            DispatchAck((long)userData, messageId);
        }
        catch
        {
            // Never let an exception unwind across the native boundary.
        }
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnErrorNative(long messageId, IntPtr errorMessage, IntPtr userData)
    {
        try
        {
            // errorMessage is valid only during this call, so copy it first.
            DispatchError((long)userData, messageId, CallbackDispatch.Utf8OrEmpty(errorMessage));
        }
        catch
        {
            // Never let an exception unwind across the native boundary.
        }
    }

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void FreeNative(IntPtr userData)
    {
        try
        {
            Release((long)userData);
        }
        catch
        {
            // Never let an exception unwind across the native boundary.
        }
    }
}
