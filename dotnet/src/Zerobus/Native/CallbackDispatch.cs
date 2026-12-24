// Shared by the ack callback registries: what runs when a user callback is
// delivered across the native boundary.

using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static class CallbackDispatch
{
    /// <summary>Copies a native UTF-8 message, valid only during the callback; null gives "".</summary>
    public static string Utf8OrEmpty(IntPtr text) =>
        text == IntPtr.Zero ? string.Empty : Marshal.PtrToStringUTF8(text) ?? string.Empty;

    /// <summary>
    /// Reports an exception a user callback threw and the SDK swallowed. Trace
    /// is built in and does nothing unless the application adds a listener.
    /// </summary>
    public static void LogException(string callback, Exception ex)
    {
        try
        {
            NativeLogBridge.LogError($"{callback} threw", ex);
            Trace.TraceError($"Zerobus: {callback} threw: {ex}");
        }
        catch
        {
            // A failing trace listener must not unwind across the native boundary either.
        }
    }
}
