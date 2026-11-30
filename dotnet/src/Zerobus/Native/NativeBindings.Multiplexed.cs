// P/Invoke declarations for multiplexed streams (Beta). The ack callback
// parameters take function pointers from MultiplexedAckCallbackRegistry.

using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeMethods
{
    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_multiplexed_stream")]
    public static extern unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_multiplexed_stream_with_headers_provider")]
    public static extern unsafe IntPtr SdkCreateMultiplexedStreamWithHeadersProvider(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        HeadersProviderCallback headersCallback,
        IntPtr userData,
        HeadersProviderFreeCallback? freeUserData,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_multiplexed_stream_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateMultiplexedStreamAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        CreateStreamAsyncCallback callback,
        IntPtr callbackUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_multiplexed_stream_with_headers_provider_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateMultiplexedStreamWithHeadersProviderAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        HeadersProviderCallback headersCallback,
        IntPtr userData,
        HeadersProviderFreeCallback? freeUserData,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
        CreateStreamAsyncCallback callback,
        IntPtr callbackUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_free")]
    public static extern void MultiplexedStreamFree(IntPtr mux);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_is_closed")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamIsClosed(IntPtr mux);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_record")]
    public static extern unsafe long MultiplexedStreamIngestProtoRecord(IntPtr mux, byte* data, nuint dataLen, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_json_record")]
    public static extern long MultiplexedStreamIngestJsonRecord(
        IntPtr mux, [MarshalAs(UnmanagedType.LPUTF8Str)] string jsonData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_records")]
    public static extern unsafe long MultiplexedStreamIngestProtoRecords(
        IntPtr mux, byte** records, nuint* recordLens, nuint numRecords, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_json_records")]
    public static extern unsafe long MultiplexedStreamIngestJsonRecords(
        IntPtr mux, IntPtr* jsonRecords, nuint numRecords, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_wait_for_message_id")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamWaitForMessageId(IntPtr mux, long messageId, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_flush")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamFlush(IntPtr mux, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_close")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamClose(IntPtr mux, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_get_unacked_records")]
    public static extern CRecordArray MultiplexedStreamGetUnackedRecords(IntPtr mux, ref CResult result);

    // The async ingests take the FFI's MessageIdAsyncCallback, which has the
    // same ABI as OffsetAsyncCallback.

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_record_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool MultiplexedStreamIngestProtoRecordAsync(
        IntPtr mux, byte* data, nuint dataLen, OffsetAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_json_record_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamIngestJsonRecordAsync(
        IntPtr mux, [MarshalAs(UnmanagedType.LPUTF8Str)] string jsonData, OffsetAsyncCallback callback,
        IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_proto_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool MultiplexedStreamIngestProtoRecordsAsync(
        IntPtr mux, byte** records, nuint* recordLens, nuint numRecords, OffsetAsyncCallback callback,
        IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_ingest_json_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool MultiplexedStreamIngestJsonRecordsAsync(
        IntPtr mux, IntPtr* jsonRecords, nuint numRecords, OffsetAsyncCallback callback, IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_wait_for_message_id_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamWaitForMessageIdAsync(
        IntPtr mux, long messageId, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_flush_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamFlushAsync(
        IntPtr mux, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_close_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamCloseAsync(
        IntPtr mux, BoolAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_multiplexed_stream_get_unacked_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool MultiplexedStreamGetUnackedRecordsAsync(
        IntPtr mux, RecordArrayAsyncCallback callback, IntPtr userData, ref CResult result);
}
