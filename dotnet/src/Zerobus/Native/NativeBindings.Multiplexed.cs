// P/Invoke declarations for multiplexed streams (Beta).
// Ack callbacks are not exposed in this layer.

using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeMethods
{
    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_multiplexed_stream")]
    public static extern unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdk,
        IntPtr tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        ref CStreamAuth auth,
        nuint streamCount,
        ref CStreamConfigurationOptions options,
        IntPtr ackOnAck,
        IntPtr ackOnError,
        IntPtr ackUserData,
        IntPtr freeAckUserData,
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
}
