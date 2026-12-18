using System.Runtime.CompilerServices;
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
    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static unsafe partial IntPtr SdkCreateArrowStreamWithAuth(IntPtr sdk,
        string tableName, byte* schema, nuint schemaLen,
        ref CStreamAuth auth, ref CArrowStreamConfigurationOptions options, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static unsafe partial bool SdkCreateArrowStreamWithAuthAsync(IntPtr sdk,
        string tableName, byte* schema, nuint schemaLen,
        ref CStreamAuth auth, ref CArrowStreamConfigurationOptions options,
        CreateArrowStreamAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_recreate_arrow_stream")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial IntPtr SdkRecreateArrowStream(IntPtr sdk, IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_recreate_arrow_stream_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool SdkRecreateArrowStreamAsync(IntPtr sdk, IntPtr stream,
        CreateArrowStreamAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void ArrowStreamFree(IntPtr stream);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_ingest_batch")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static unsafe partial long ArrowStreamIngestBatch(IntPtr stream, byte* bytes, nuint len, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_ingest_batch_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static unsafe partial bool ArrowStreamIngestBatchAsync(IntPtr stream, byte* bytes, nuint len,
        OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    // The FFI consumes the ArrowArray and ArrowSchema contents, not their struct allocations.
    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_ingest_c_data")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial long ArrowStreamIngestCData(IntPtr stream, IntPtr array, IntPtr schema, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_ingest_c_data_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamIngestCDataAsync(IntPtr stream, IntPtr array, IntPtr schema,
        OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_wait_for_offset")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamWaitForOffset(IntPtr stream, long offset, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_wait_for_offset_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamWaitForOffsetAsync(IntPtr stream, long offset,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_flush")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamFlush(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_flush_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamFlushAsync(IntPtr stream,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_close")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamClose(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_close_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamCloseAsync(IntPtr stream,
        BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_get_unacked_batches")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial CArrowBatchArray ArrowStreamGetUnackedBatches(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_get_unacked_batches_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamGetUnackedBatchesAsync(IntPtr stream,
        ArrowBatchArrayAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_free_batch_array")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void ArrowFreeBatchArray(CArrowBatchArray batches);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_stream_is_closed")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowStreamIsClosed(IntPtr stream);

    [LibraryImport(LibName, EntryPoint = "zerobus_arrow_get_default_config")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool ArrowGetDefaultConfig(ref CArrowStreamConfigurationOptions options);
}
