// Safe wrappers around the multiplexed-stream P/Invoke calls (Beta). Valid
// message IDs can be negative, so success always comes from the CResult,
// never from the sign of a return value.

using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

internal static partial class NativeInterop
{
    /// <summary>The FFI's return value for an empty batch (with success set).</summary>
    private const long EmptyBatch = -2;

    /// <summary>
    /// The native arrays of one batch call: the record pointers, and for
    /// protobuf the lengths. Both hold at least one slot, so no pointer the FFI
    /// gets is null; an empty batch still reaches the core, which reports a
    /// closed stream. JSON records are encoded into native memory, so nothing
    /// is pinned for them. Protobuf records are pinned for the call, not copied:
    /// the FFI copies each record, and a copy here would be a second one.
    /// </summary>
    private sealed unsafe class BatchBuffers : IDisposable
    {
        // Pinned for an empty protobuf record, so its pointer is not null.
        private static readonly byte[] EmptyRecord = new byte[1];

        private readonly int _count;
        private readonly GCHandle[]? _pins;
        private IntPtr* _pointers;
        private nuint* _lengths;

        private BatchBuffers(int count, bool proto)
        {
            _count = count;
            var slots = (nuint)Math.Max(count, 1);
            try
            {
                _pointers = (IntPtr*)NativeMemory.AllocZeroed(slots, (nuint)sizeof(IntPtr));
                if (proto)
                {
                    _lengths = (nuint*)NativeMemory.AllocZeroed(slots, (nuint)sizeof(nuint));
                    _pins = new GCHandle[count];
                }
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        public nuint Count => (nuint)_count;

        public IntPtr* Pointers => _pointers;

        public nuint* Lengths => _lengths;

        public static BatchBuffers Proto(byte[][] records)
        {
            var batch = new BatchBuffers(records.Length, proto: true);
            try
            {
                for (var i = 0; i < records.Length; i++)
                {
                    // Read each element once, so the length always matches the
                    // pinned buffer even if the caller replaces the element.
                    var record = records[i];
                    ArgumentNullException.ThrowIfNull(record, nameof(records));
                    batch._lengths[i] = (nuint)record.Length;
                    batch._pins![i] = GCHandle.Alloc(record.Length == 0 ? EmptyRecord : record, GCHandleType.Pinned);
                    batch._pointers[i] = batch._pins[i].AddrOfPinnedObject();
                }
                return batch;
            }
            catch
            {
                batch.Dispose();
                throw;
            }
        }

        public static BatchBuffers Json(string[] records)
        {
            var batch = new BatchBuffers(records.Length, proto: false);
            try
            {
                for (var i = 0; i < records.Length; i++)
                {
                    var record = records[i];
                    ArgumentNullException.ThrowIfNull(record, nameof(records));
                    NativeString.Validate(record);
                    // Null-terminated UTF-8; the FFI needs no length array for JSON.
                    var size = Encoding.UTF8.GetByteCount(record);
                    var utf8 = (byte*)NativeMemory.Alloc((nuint)size + 1);
                    batch._pointers[i] = (IntPtr)utf8;
                    Encoding.UTF8.GetBytes(record, new Span<byte>(utf8, size));
                    utf8[size] = 0;
                }
                return batch;
            }
            catch
            {
                batch.Dispose();
                throw;
            }
        }

        public void Dispose()
        {
            if (_pins is not null)
            {
                for (var i = 0; i < _pins.Length; i++)
                {
                    if (_pins[i].IsAllocated)
                        _pins[i].Free();
                }
            }
            else if (_pointers is not null)
            {
                // JSON: each slot is a native copy, or null if not yet encoded.
                for (var i = 0; i < _count; i++)
                    NativeMemory.Free((void*)_pointers[i]);
            }
            NativeMemory.Free(_pointers);
            _pointers = null;
            NativeMemory.Free(_lengths);
            _lengths = null;
        }
    }

    private static long? BatchId(long id) => id == EmptyBatch ? null : id;

    // --- Create ---

    private unsafe delegate T NativeCreate<T>(
        IntPtr tableName,
        byte* descriptor,
        nuint descriptorLen,
        CStreamAuth* auth,
        (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack,
        ref CResult result);

    // Builds the native arguments for both creates and calls `create` once.
    // After the call the FFI owns the provider handle (auth.user_data) and the
    // ack key, also on a rejected create; before it, they are freed here.
    private static unsafe T CallCreate<T>(
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        IMultiplexedAckCallback? callback,
        ref CResult result,
        NativeCreate<T> create)
    {
        using var nativeAuth = NativeStreamAuth.Create(auth);
        IntPtr tablePtr = Marshal.StringToCoTaskMemUTF8(tableName);
        long ackKey = 0;
        try
        {
            fixed (byte* descPtr = descriptor.Span)
            fixed (CStreamAuth* authPtr = &nativeAuth.Value)
            {
                ackKey = MultiplexedAckCallbackRegistry.Register(callback);
                var ack = MultiplexedAckCallbackRegistry.NativeParameters(ackKey);
                var created = create(tablePtr, descPtr, (nuint)descriptor.Length, authPtr, ack, ref result);
                nativeAuth.TransferOwnership();
                ackKey = 0;
                return created;
            }
        }
        finally
        {
            MultiplexedAckCallbackRegistry.Release(ackKey);
            Marshal.FreeCoTaskMem(tablePtr);
        }
    }

    public static unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        CStreamConfigurationOptions options,
        IMultiplexedAckCallback? callback)
    {
        var result = CResult.Create();
        var mux = CallCreate(tableName, descriptor, auth, callback, ref result,
            (IntPtr table, byte* desc, nuint descLen, CStreamAuth* nativeAuth,
                (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack, ref CResult res) =>
                NativeMethods.SdkCreateMultiplexedStream(
                    sdkPtr, table, desc, descLen, nativeAuth, (nuint)streamCount, ref options,
                    ack.OnAck, ack.OnError, ack.UserData, ack.Free, ref res));
        if (mux == IntPtr.Zero)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Failed to create multiplexed stream", isRetryable: false);
        }
        return mux;
    }

    private static unsafe CreateStreamAsyncCallback CreatedCallback(TaskCompletionSource<IntPtr> tcs) =>
        (mux, result, _) => ApplyResult(tcs, (CResult*)result, mux);

    public static unsafe Task<IntPtr> SdkCreateMultiplexedStreamAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        CStreamConfigurationOptions options,
        IMultiplexedAckCallback? callback)
    {
        return ScheduleAsync<IntPtr, CreateStreamAsyncCallback>(CreatedCallback,
            (CreateStreamAsyncCallback completion, ref CResult result) =>
                CallCreate(tableName, descriptor, auth, callback, ref result,
                    (IntPtr table, byte* desc, nuint descLen, CStreamAuth* nativeAuth,
                        (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack, ref CResult res) =>
                        NativeMethods.SdkCreateMultiplexedStreamAsync(
                            sdkPtr, table, desc, descLen, nativeAuth, (nuint)streamCount, ref options,
                            ack.OnAck, ack.OnError, ack.UserData, ack.Free, completion, IntPtr.Zero, ref res)),
            "multiplexed stream creation");
    }

    // --- Blocking calls ---

    public static unsafe long MultiplexedIngestProtoRecord(IntPtr mux, ReadOnlySpan<byte> data)
    {
        var result = CResult.Create();
        long id;
        fixed (byte* dataPtr = data)
        {
            // An empty span pins to a null pointer, which the FFI accepts with
            // length 0.
            id = NativeMethods.MultiplexedStreamIngestProtoRecord(mux, dataPtr, (nuint)data.Length, ref result);
        }
        ThrowIfFailed(ref result);
        return id;
    }

    public static long MultiplexedIngestJsonRecord(IntPtr mux, string json)
    {
        NativeString.Validate(json);
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecord(mux, json, ref result);
        ThrowIfFailed(ref result);
        return id;
    }

    public static unsafe long? MultiplexedIngestProtoRecords(IntPtr mux, byte[][] records)
    {
        using var batch = BatchBuffers.Proto(records);
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestProtoRecords(
            mux, (byte**)batch.Pointers, batch.Lengths, batch.Count, ref result);
        ThrowIfFailed(ref result);
        return BatchId(id);
    }

    public static unsafe long? MultiplexedIngestJsonRecords(IntPtr mux, string[] records)
    {
        using var batch = BatchBuffers.Json(records);
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecords(mux, batch.Pointers, batch.Count, ref result);
        ThrowIfFailed(ref result);
        return BatchId(id);
    }

    public static void MultiplexedWaitForMessageId(IntPtr mux, long messageId)
    {
        var result = CResult.Create();
        NativeMethods.MultiplexedStreamWaitForMessageId(mux, messageId, ref result);
        ThrowIfFailed(ref result);
    }

    public static void MultiplexedFlush(IntPtr mux)
    {
        var result = CResult.Create();
        NativeMethods.MultiplexedStreamFlush(mux, ref result);
        ThrowIfFailed(ref result);
    }

    public static void MultiplexedClose(IntPtr mux)
    {
        var result = CResult.Create();
        NativeMethods.MultiplexedStreamClose(mux, ref result);
        ThrowIfFailed(ref result);
    }

    public static ReadOnlyMemory<byte>[] MultiplexedGetUnackedRecords(IntPtr mux)
    {
        var result = CResult.Create();
        var array = NativeMethods.MultiplexedStreamGetUnackedRecords(mux, ref result);
        if (!result.Success)
        {
            NativeMethods.FreeRecordArray(array);
            ThrowIfFailed(ref result);
        }
        return ConvertRecordArrayAndFree(array);
    }

    // --- Async calls ---
    // Each roots its completion delegate until the Task completes. A false
    // return means invalid arguments, and the callback never runs.

    private delegate bool Schedule<TCallback>(TCallback callback, ref CResult result);

    private static Task<T> ScheduleAsync<T, TCallback>(
        Func<TaskCompletionSource<T>, TCallback> makeCallback,
        Schedule<TCallback> schedule,
        string what)
        where TCallback : Delegate
    {
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callback = makeCallback(tcs);
        var handle = GCHandle.Alloc(callback);
        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            scheduled = schedule(callback, ref scheduleResult);
        }
        catch
        {
            handle.Free();
            throw;
        }
        if (!scheduled)
        {
            tcs.TrySetException(ToException(ref scheduleResult)
                ?? new ZerobusException($"Failed to schedule {what}", isRetryable: false));
        }
        // TaskScheduler.Default, so a stopped custom scheduler cannot keep the
        // completion delegate rooted.
        _ = tcs.Task.ContinueWith(
            _ => handle.Free(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return tcs.Task;
    }

    private static unsafe OffsetAsyncCallback IdCallback(TaskCompletionSource<long?> tcs) =>
        (id, result, _) => ApplyResult(tcs, (CResult*)result, BatchId(id));

    private static unsafe OffsetAsyncCallback SingleIdCallback(TaskCompletionSource<long> tcs) =>
        (id, result, _) => ApplyResult(tcs, (CResult*)result, id);

    private static unsafe BoolAsyncCallback DoneCallback(TaskCompletionSource<bool> tcs) =>
        (_, result, _) => ApplyResult(tcs, (CResult*)result, true);

    public static unsafe Task<long> MultiplexedIngestProtoRecordAsync(IntPtr mux, ReadOnlyMemory<byte> data)
    {
        // The FFI copies the record before the call returns, so pinning for the
        // call is enough.
        return ScheduleAsync<long, OffsetAsyncCallback>(SingleIdCallback,
            (OffsetAsyncCallback callback, ref CResult result) =>
            {
                fixed (byte* dataPtr = data.Span)
                {
                    // An empty array pins to a null pointer, which the FFI
                    // accepts with length 0.
                    return NativeMethods.MultiplexedStreamIngestProtoRecordAsync(
                        mux, dataPtr, (nuint)data.Length, callback, IntPtr.Zero, ref result);
                }
            }, "async ingest");
    }

    public static Task<long> MultiplexedIngestJsonRecordAsync(IntPtr mux, string json)
    {
        NativeString.Validate(json);
        return ScheduleAsync<long, OffsetAsyncCallback>(SingleIdCallback,
            (OffsetAsyncCallback callback, ref CResult result) =>
                NativeMethods.MultiplexedStreamIngestJsonRecordAsync(mux, json, callback, IntPtr.Zero, ref result),
            "async ingest");
    }

    public static unsafe Task<long?> MultiplexedIngestProtoRecordsAsync(IntPtr mux, byte[][] records)
    {
        return ScheduleAsync<long?, OffsetAsyncCallback>(IdCallback,
            (OffsetAsyncCallback callback, ref CResult result) =>
            {
                using var batch = BatchBuffers.Proto(records);
                return NativeMethods.MultiplexedStreamIngestProtoRecordsAsync(
                    mux, (byte**)batch.Pointers, batch.Lengths, batch.Count, callback, IntPtr.Zero, ref result);
            }, "async batch ingest");
    }

    public static unsafe Task<long?> MultiplexedIngestJsonRecordsAsync(IntPtr mux, string[] records)
    {
        return ScheduleAsync<long?, OffsetAsyncCallback>(IdCallback,
            (OffsetAsyncCallback callback, ref CResult result) =>
            {
                using var batch = BatchBuffers.Json(records);
                return NativeMethods.MultiplexedStreamIngestJsonRecordsAsync(
                    mux, batch.Pointers, batch.Count, callback, IntPtr.Zero, ref result);
            }, "async batch ingest");
    }

    public static Task MultiplexedWaitForMessageIdAsync(IntPtr mux, long messageId)
    {
        return ScheduleAsync<bool, BoolAsyncCallback>(DoneCallback,
            (BoolAsyncCallback callback, ref CResult result) =>
                NativeMethods.MultiplexedStreamWaitForMessageIdAsync(mux, messageId, callback, IntPtr.Zero, ref result),
            "async wait");
    }

    public static Task MultiplexedFlushAsync(IntPtr mux)
    {
        return ScheduleAsync<bool, BoolAsyncCallback>(DoneCallback,
            (BoolAsyncCallback callback, ref CResult result) =>
                NativeMethods.MultiplexedStreamFlushAsync(mux, callback, IntPtr.Zero, ref result),
            "async flush");
    }

    public static Task MultiplexedCloseAsync(IntPtr mux)
    {
        return ScheduleAsync<bool, BoolAsyncCallback>(DoneCallback,
            (BoolAsyncCallback callback, ref CResult result) =>
                NativeMethods.MultiplexedStreamCloseAsync(mux, callback, IntPtr.Zero, ref result),
            "async close");
    }

    public static Task<ReadOnlyMemory<byte>[]> MultiplexedGetUnackedRecordsAsync(IntPtr mux)
    {
        return ScheduleAsync<ReadOnlyMemory<byte>[], RecordArrayAsyncCallback>(
            tcs => (records, result, _) =>
            {
                // Runs on a native thread: nothing may escape, and the task
                // must complete either way.
                try
                {
                    unsafe
                    {
                        var r = (CResult*)result;
                        if (r->Success)
                            tcs.TrySetResult(ConvertRecordArrayAndFree(records));
                        else
                            tcs.TrySetException(ToException(r));
                    }
                }
                catch (Exception ex)
                {
                    tcs.TrySetException(ex);
                }
            },
            (RecordArrayAsyncCallback callback, ref CResult result) =>
                NativeMethods.MultiplexedStreamGetUnackedRecordsAsync(mux, callback, IntPtr.Zero, ref result),
            "async get_unacked_records");
    }
}
