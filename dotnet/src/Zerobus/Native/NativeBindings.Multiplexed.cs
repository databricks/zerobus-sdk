// P/Invoke declarations for multiplexed streams (Beta). The ack callback
// parameters take function pointers from MultiplexedAckCallbackRegistry.

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeMethods
{
    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_multiplexed_stream")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial IntPtr SdkCreateMultiplexedStream(
        IntPtr sdk,
        IntPtr tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        CStreamAuth* auth,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_multiplexed_stream_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool SdkCreateMultiplexedStreamAsync(
        IntPtr sdk,
        IntPtr tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        CStreamAuth* auth,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        CreateStreamAsyncCallback callback,
        IntPtr callbackUserData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void MultiplexedStreamFree(IntPtr mux);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_is_closed")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamIsClosed(IntPtr mux);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_record")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long MultiplexedStreamIngestProtoRecord(IntPtr mux, byte* data, nuint dataLen, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_json_record", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial long MultiplexedStreamIngestJsonRecord(
        IntPtr mux, string jsonData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long MultiplexedStreamIngestProtoRecords(
        IntPtr mux, byte** records, nuint* recordLens, nuint numRecords, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_json_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long MultiplexedStreamIngestJsonRecords(
        IntPtr mux, IntPtr* jsonRecords, nuint numRecords, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_wait_for_message_id")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamWaitForMessageId(IntPtr mux, long messageId, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_flush")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamFlush(IntPtr mux, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_close")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamClose(IntPtr mux, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_get_unacked_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial CRecordArray MultiplexedStreamGetUnackedRecords(IntPtr mux, ref CResult result);

    // The async ingests take the FFI's MessageIdAsyncCallback, which has the
    // same ABI as OffsetAsyncCallback.

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_record_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool MultiplexedStreamIngestProtoRecordAsync(
        IntPtr mux, byte* data, nuint dataLen, OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_json_record_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamIngestJsonRecordAsync(
        IntPtr mux, string jsonData, OffsetAsyncCallback callback,
        IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool MultiplexedStreamIngestProtoRecordsAsync(
        IntPtr mux, byte** records, nuint* recordLens, nuint numRecords, OffsetAsyncCallback callback,
        IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_ingest_json_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool MultiplexedStreamIngestJsonRecordsAsync(
        IntPtr mux, IntPtr* jsonRecords, nuint numRecords, OffsetAsyncCallback callback, IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_wait_for_message_id_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamWaitForMessageIdAsync(
        IntPtr mux, long messageId, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_flush_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamFlushAsync(
        IntPtr mux, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_close_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamCloseAsync(
        IntPtr mux, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_multiplexed_stream_get_unacked_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool MultiplexedStreamGetUnackedRecordsAsync(
        IntPtr mux, RecordArrayAsyncCallback callback, IntPtr userData, ref CResult result);
}
