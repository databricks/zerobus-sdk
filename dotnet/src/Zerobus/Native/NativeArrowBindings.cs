using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

[StructLayout(LayoutKind.Sequential)]
internal struct CArrowStreamConfigurationOptions
{
    public nuint StructSize;
    public ulong MaxInflightBatches;
    [MarshalAs(UnmanagedType.U1)] public bool Recovery;
    public ulong RecoveryTimeoutMs;
    public ulong RecoveryBackoffMs;
    public uint RecoveryRetries;
    public ulong ServerLackOfAckTimeoutMs;
    public ulong FlushTimeoutMs;
    public ulong ConnectionTimeoutMs;
    public int IpcCompression;
    [MarshalAs(UnmanagedType.U1)] public bool HasStreamPausedMaxWaitTimeMs;
    public ulong StreamPausedMaxWaitTimeMs;
    public int DictionaryHandling;
    public uint Reserved0;
    [MarshalAs(UnmanagedType.U1)] public bool HasCreateRetries;
    public uint CreateRetries;
    public ulong StatsExporterId;
}

[StructLayout(LayoutKind.Sequential)]
internal struct CArrowBatchArray
{
    public IntPtr Batches;
    public IntPtr Lengths;
    public nuint Count;
}

[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void CreateArrowStreamAsyncCallback(IntPtr stream, IntPtr result, IntPtr userData);

[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void ArrowBatchArrayAsyncCallback(CArrowBatchArray batches, IntPtr result, IntPtr userData);

internal static partial class NativeMethods
{
    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth")]
    internal static extern unsafe IntPtr SdkCreateArrowStreamWithAuth(IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName, byte* schema, nuint schemaLen,
        ref CStreamAuth auth, ref CArrowStreamConfigurationOptions options, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern unsafe bool SdkCreateArrowStreamWithAuthAsync(IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName, byte* schema, nuint schemaLen,
        ref CStreamAuth auth, ref CArrowStreamConfigurationOptions options,
        CreateArrowStreamAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_recreate_arrow_stream_with_copy")]
    internal static extern IntPtr SdkRecreateArrowStream(IntPtr sdk, IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_recreate_arrow_stream_with_copy_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool SdkRecreateArrowStreamAsync(IntPtr sdk, IntPtr stream,
        CreateArrowStreamAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_free")]
    internal static extern void ArrowStreamFree(IntPtr stream);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_batch")]
    internal static extern unsafe long ArrowStreamIngestBatch(IntPtr stream, byte* bytes, nuint len, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_batch_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern unsafe bool ArrowStreamIngestBatchAsync(IntPtr stream, byte* bytes, nuint len,
        OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    // The FFI consumes the ArrowArray and ArrowSchema contents, not their struct allocations.
    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_c_data")]
    internal static extern long ArrowStreamIngestCData(IntPtr stream, IntPtr array, IntPtr schema, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_c_data_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamIngestCDataAsync(IntPtr stream, IntPtr array, IntPtr schema,
        OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_wait_for_offset")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamWaitForOffset(IntPtr stream, long offset, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_wait_for_offset_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamWaitForOffsetAsync(IntPtr stream, long offset,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_flush")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamFlush(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_flush_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamFlushAsync(IntPtr stream,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_close")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamClose(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_close_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamCloseAsync(IntPtr stream,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_get_unacked_batches")]
    internal static extern CArrowBatchArray ArrowStreamGetUnackedBatches(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_get_unacked_batches_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamGetUnackedBatchesAsync(IntPtr stream,
        ArrowBatchArrayAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_free_batch_array")]
    internal static extern void ArrowFreeBatchArray(CArrowBatchArray batches);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_is_closed")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowStreamIsClosed(IntPtr stream);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_get_default_config")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ArrowGetDefaultConfig(ref CArrowStreamConfigurationOptions options);
}
