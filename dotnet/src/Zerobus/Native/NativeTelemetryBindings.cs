using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

[StructLayout(LayoutKind.Sequential)]
internal struct CStreamStats
{
    public nuint StructSize;
    public ulong RecordsInFlight;
    public long LastAckedOffset;
    public ulong Reconnects;
    public IntPtr LastErrorMessage;
    public ulong LastErrorTimestampMs;
    public int LastErrorCode;
    public int LastErrorGrpcCode;
    public long LastErrorRetryDelayMs;
    public byte LastErrorIsRetryable;
}

internal static partial class NativeMethods
{
    [LibraryImport(LibName, EntryPoint = "zerobus_stream_stats")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial byte StreamStats(IntPtr stream, ref CStreamStats stats);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_stats")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial byte ArrowStreamStats(IntPtr stream, ref CStreamStats stats);

    [LibraryImport(LibName, EntryPoint = "zerobus_set_log_callback")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial byte SetLogCallback(int level, IntPtr callback, IntPtr userData, IntPtr freeUserData);

    [LibraryImport(LibName, EntryPoint = "zerobus_enable_stream_metrics")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void EnableStreamMetrics();

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_metric")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial ulong StreamMetric(int kind);
}
