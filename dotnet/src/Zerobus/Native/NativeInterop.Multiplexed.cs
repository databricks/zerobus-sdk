// Safe wrappers around the multiplexed-stream P/Invoke calls (Beta). Valid
// message IDs can be negative, so success always comes from the CResult,
// never from the sign of a return value.

using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

internal static partial class NativeInterop
{
#if DEBUG
    internal static Func<IntPtr, CResult>? MultiplexedCloseForTest;
    internal static Func<IntPtr, bool>? MultiplexedIsClosedForTest;
    internal static Func<IntPtr, Task>? MultiplexedCloseAsyncForTest;
    internal delegate bool CloseScheduleForTest(BoolAsyncCallback callback, IntPtr userData, ref CResult result);
    internal static CloseScheduleForTest? MultiplexedCloseScheduleForTest;
    internal static Action? BeforeMuxDoneResultForTest;
    internal static Action<IntPtr>? MultiplexedFreeForTest;
    internal static Func<IntPtr, Task>? MultiplexedFlushAsyncForTest;
    internal static Action<IntPtr>? MultiplexedJsonBatchEncodedForTest;
    internal static Action<IntPtr, long>? MultiplexedWaitForMessageIdForTest;
    internal static Func<Task<IntPtr>>? SdkCreateMultiplexedStreamAsyncForTest;
#endif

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
        internal static readonly byte[] EmptyRecord = new byte[1];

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
                    if (record is null)
                        throw new ArgumentNullException(nameof(records), $"Batch record at index {i} is null.");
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

        public static BatchBuffers Json(string[] records, bool checkedNul = false)
        {
            ArgumentNullException.ThrowIfNull(records);
            var batch = new BatchBuffers(records.Length, proto: false);
            try
            {
                for (var i = 0; i < records.Length; i++)
                {
                    var record = records[i];
                    if (record is null)
                        throw new ArgumentNullException(nameof(records), $"Batch record at index {i} is null.");
                    if (!checkedNul && record.Contains('\0'))
                        throw new ArgumentException($"Batch record at index {i} must not contain a NUL character.", nameof(records));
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

    private static void ThrowIfFailed(ref CResult result, string fallback)
    {
        ThrowIfFailed(ref result);
        if (!result.Success)
            throw new ZerobusException(fallback, isRetryable: false);
    }

    // --- Create ---

    private unsafe delegate T MuxCreateCall<T>(
        IntPtr sdkPtr, IntPtr tablePtr, byte* descPtr, nuint descLength,
        ref CStreamAuth auth, nuint streamCount, ref CStreamConfigurationOptions options,
        (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack, ref CResult result);

    private static unsafe T CallCreate<T>(
        IntPtr sdkPtr, string tableName, ReadOnlySpan<byte> descriptor, StreamAuth auth,
        int streamCount, ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback,
        MuxCreateCall<T> call, string export, string feature, ref CResult result)
    {
        CheckStreamAuthSize();
        CheckPatSupport(auth);
        var nativeAuth = default(CStreamAuth);
        var tablePtr = IntPtr.Zero;
        var entered = false;
        MultiplexedAckCallbackRegistration? registration = null;
        T output;
        try
        {
            nativeAuth = ToNativeStreamAuth(auth, mux: true);
            tablePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            registration = MultiplexedAckCallbackRegistration.Create(callback);
            var ack = registration?.NativeParameters ?? default;
            fixed (byte* descPtr = descriptor)
            {
#if DEBUG
                BeforeStreamAuthCreateCallForTest?.Invoke();
#endif
                entered = true;
#if DEBUG
                AfterStreamAuthCreateEntryForTest?.Invoke();
#endif
                output = call(sdkPtr, tablePtr, descPtr, (nuint)descriptor.Length, ref nativeAuth,
                    (nuint)streamCount, ref options, ack, ref result);
            }
        }
        // The missing-export catch comes first: NotEntered is also true for a
        // missing export, so the generic catch would hide the newer-FFI error.
        catch (EntryPointNotFoundException e) when (entered)
        {
            // A missing export fails at binding, so the FFI never took user_data.
            FreeUserDataBeforeEntry(in nativeAuth);
            registration?.Release();
            throw NativeMethods.RequiresNewerFfi(export, feature, e);
        }
        catch (Exception e) when (NotEntered(entered, e))
        {
            FreeUserDataBeforeEntry(in nativeAuth);
            registration?.Release();
            if (e is EntryPointNotFoundException missing)
                throw NativeMethods.RequiresNewerFfi(export, feature, missing);
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tablePtr);
            FreeStreamAuthStrings(in nativeAuth);
        }
        return output;
    }

    public static unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdkPtr, string tableName, ReadOnlySpan<byte> descriptor, StreamAuth auth,
        int streamCount, ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback)
    {
        var result = CResult.Create();
        var mux = CallCreate(sdkPtr, tableName, descriptor, auth, streamCount, ref options, callback,
            static (IntPtr sdk, IntPtr table, byte* desc, nuint length, ref CStreamAuth nativeAuth,
                nuint count, ref CStreamConfigurationOptions nativeOptions,
                (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack, ref CResult nativeResult) =>
                NativeMethods.SdkCreateMultiplexedStream(sdk, table, desc, length, ref nativeAuth, count,
                    ref nativeOptions, ack.OnAck, ack.OnError, ack.UserData, ack.Free, ref nativeResult),
            "zerobus_sdk_create_multiplexed_stream", "CreateMultiplexedStream", ref result);
        if (mux == IntPtr.Zero)
            throw ToException(ref result) ?? new ZerobusException("Failed to create multiplexed stream", isRetryable: false);
        return mux;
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
        ThrowIfFailed(ref result, "Ingest failed with unknown error");
        return id;
    }

    public static long MultiplexedIngestJsonRecord(IntPtr mux, string json)
    {
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecord(mux, json, ref result);
        ThrowIfFailed(ref result, "Ingest failed with unknown error");
        return id;
    }

    // The largest protobuf batch that takes the stack-allocated path.
    internal static unsafe int SmallProtoBatchMaxRecords => StackAllocThresholdBytes / (IntPtr.Size + sizeof(nuint));

    public static unsafe long? MultiplexedIngestProtoRecords(IntPtr mux, byte[][] records)
    {
        // Small batches pin and stack-allocate like StreamIngestProtoRecords, so
        // the hot path allocates no managed wrapper and no native arrays.
        // Large and empty batches use BatchBuffers, which the async batch path also uses.
        if (records.Length > 0 && records.Length <= SmallProtoBatchMaxRecords)
            return MultiplexedIngestProtoRecordsSmall(mux, records);
        using var batch = BatchBuffers.Proto(records);
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestProtoRecords(
            mux, (byte**)batch.Pointers, batch.Lengths, batch.Count, ref result);
        ThrowIfFailed(ref result, "Batch ingest failed with unknown error");
        return records.Length == 0 ? null : id;
    }

    private static unsafe long? MultiplexedIngestProtoRecordsSmall(IntPtr mux, byte[][] records)
    {
        var handles = new GCHandle[records.Length];
        var ptrs = stackalloc IntPtr[records.Length];
        var lens = stackalloc nuint[records.Length];
        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Read each element once, so the length always matches the
                // pinned buffer even if the caller replaces the element.
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record.Length == 0 ? BatchBuffers.EmptyRecord : record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }
            var result = CResult.Create();
            var id = NativeMethods.MultiplexedStreamIngestProtoRecords(
                mux, (byte**)ptrs, lens, (nuint)records.Length, ref result);
            ThrowIfFailed(ref result, "Batch ingest failed with unknown error");
            return id;
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }
    }

    public static unsafe long? MultiplexedIngestJsonRecords(IntPtr mux, string[] records)
    {
        using var batch = BatchBuffers.Json(records);
        var result = CResult.Create();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecords(mux, batch.Pointers, batch.Count, ref result);
        ThrowIfFailed(ref result, "Batch ingest failed with unknown error");
        return records.Length == 0 ? null : id;
    }

    public static void MultiplexedWaitForMessageId(IntPtr mux, long messageId)
    {
#if DEBUG
        if (MultiplexedWaitForMessageIdForTest is { } test) { test(mux, messageId); return; }
#endif
        var result = CResult.Create();
        NativeMethods.MultiplexedStreamWaitForMessageId(mux, messageId, ref result);
        ThrowIfFailed(ref result, "Wait failed with unknown error");
    }

    public static void MultiplexedFlush(IntPtr mux)
    {
        var result = CResult.Create();
        NativeMethods.MultiplexedStreamFlush(mux, ref result);
        ThrowIfFailed(ref result, "Flush failed with unknown error");
    }

    internal static bool MultiplexedIsClosed(IntPtr mux)
    {
#if DEBUG
        if (MultiplexedIsClosedForTest is { } test) return test(mux);
#endif
        return NativeMethods.MultiplexedStreamIsClosed(mux);
    }

    internal static void MultiplexedFree(IntPtr mux)
    {
#if DEBUG
        if (MultiplexedFreeForTest is { } test) { test(mux); return; }
#endif
        NativeMethods.MultiplexedStreamFree(mux);
    }

    public static void MultiplexedClose(IntPtr mux)
    {
        var result = CResult.Create();
#if DEBUG
        if (MultiplexedCloseForTest is { } test)
            result = test(mux);
        else
#endif
            NativeMethods.MultiplexedStreamClose(mux, ref result);
        ThrowIfFailed(ref result, "Close failed with unknown error");
    }

    public static ReadOnlyMemory<byte>[] MultiplexedGetUnackedRecords(IntPtr mux)
    {
        var result = CResult.Create();
        var array = NativeMethods.MultiplexedStreamGetUnackedRecords(mux, ref result);
        if (!result.Success)
        {
            NativeMethods.FreeRecordArray(array);
            ThrowIfFailed(ref result, "Failed to get unacknowledged records");
        }
        return ConvertRecordArrayAndFree(array);
    }

    // --- Async calls ---

    // Each async call passes one static completion callback and its task in user_data, as a
    // GCHandle that the callback frees. So a call allocates only the task and the handle.
    private delegate bool ScheduleMuxCall<TState, TCallback>(
        TState state, TCallback callback, IntPtr userData, ref CResult result)
        where TCallback : Delegate;

    private static Task<T> ScheduleMuxAsync<T, TState, TCallback>(
        TState state,
        TCallback completion,
        ScheduleMuxCall<TState, TCallback> schedule,
        string export,
        string feature,
        Action? onScheduled = null)
        where TCallback : Delegate
    {
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handle = GCHandle.Alloc(tcs);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = schedule(state, completion, GCHandle.ToIntPtr(handle), ref result);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, export, feature, e);
            throw;
        }

        if (!scheduled)
        {
            // The FFI rejected the call and will not run the callback.
            handle.Free();
            tcs.TrySetException(ToException(ref result)
                ?? new ZerobusException($"Failed to schedule {feature}", isRetryable: false));
        }
        else
        {
            onScheduled?.Invoke();
        }
        return tcs.Task;
    }

    // Takes the task from user_data and frees its handle; the FFI runs a callback once.
    private static TaskCompletionSource<T> TakeCompletion<T>(IntPtr userData)
    {
        var handle = GCHandle.FromIntPtr(userData);
        var tcs = (TaskCompletionSource<T>)handle.Target!;
        handle.Free();
        return tcs;
    }

    private static readonly unsafe CreateMultiplexedStreamAsyncCallback MuxCreateCompletion = (mux, result, userData) =>
    {
        var tcs = TakeCompletion<IntPtr>(userData);
        try { ApplyResult(tcs, (CResult*)result, mux); }
        catch (Exception ex) { tcs.TrySetException(ex); }
    };

    private static readonly unsafe OffsetAsyncCallback MuxIdCompletion = (id, result, userData) =>
    {
        var tcs = TakeCompletion<long>(userData);
        try { ApplyResult(tcs, (CResult*)result, id); }
        catch (Exception ex) { tcs.TrySetException(ex); }
    };

    private static readonly unsafe OffsetAsyncCallback MuxBatchIdCompletion = (id, result, userData) =>
    {
        var tcs = TakeCompletion<long?>(userData);
        try { ApplyResult(tcs, (CResult*)result, id == -2 ? null : id); }
        catch (Exception ex) { tcs.TrySetException(ex); }
    };

    private static readonly unsafe BoolAsyncCallback MuxDoneCompletion = (_, result, userData) =>
    {
        var tcs = TakeCompletion<bool>(userData);
        try
        {
#if DEBUG
            BeforeMuxDoneResultForTest?.Invoke();
#endif
            ApplyResult(tcs, (CResult*)result, true);
        }
        catch (Exception ex) { tcs.TrySetException(ex); }
    };

    private static readonly unsafe RecordArrayAsyncCallback MuxRecordsCompletion = (records, result, userData) =>
    {
        var tcs = TakeCompletion<ReadOnlyMemory<byte>[]>(userData);
        try
        {
            var nativeResult = (CResult*)result;
            if (!nativeResult->Success)
            {
                NativeMethods.FreeRecordArray(records);
                tcs.TrySetException(ToException(nativeResult));
            }
            else
            {
                tcs.TrySetResult(ConvertRecordArrayAndFree(records));
            }
        }
        catch (Exception ex) { tcs.TrySetException(ex); }
    };

    public static unsafe Task<IntPtr> SdkCreateMultiplexedStreamAsync(
        IntPtr sdkPtr, string tableName, ReadOnlySpan<byte> descriptor, StreamAuth auth,
        int streamCount, ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback)
    {
#if DEBUG
        if (SdkCreateMultiplexedStreamAsyncForTest is { } test) return test();
#endif
        // A schedule lambda cannot capture ref and span parameters; copy them (once per create).
        var descriptorCopy = descriptor.ToArray();
        var optionsCopy = options;
        // A JSON create has no descriptor; a proto create needs one.
        var feature = descriptorCopy.Length == 0
            ? "CreateJsonMultiplexedStreamAsync"
            : "CreateProtoMultiplexedStreamAsync";
        return ScheduleMuxAsync<IntPtr, object?, CreateMultiplexedStreamAsyncCallback>(
            null, MuxCreateCompletion,
            (object? _, CreateMultiplexedStreamAsyncCallback completion, IntPtr userData, ref CResult result) =>
                CallCreate(sdkPtr, tableName, descriptorCopy, auth, streamCount, ref optionsCopy, callback,
                    (IntPtr sdk, IntPtr table, byte* desc, nuint length, ref CStreamAuth nativeAuth,
                        nuint count, ref CStreamConfigurationOptions nativeOptions,
                        (IntPtr OnAck, IntPtr OnError, IntPtr UserData, IntPtr Free) ack, ref CResult nativeResult) =>
                        NativeMethods.SdkCreateMultiplexedStreamAsync(sdk, table, desc, length, ref nativeAuth,
                            count, ref nativeOptions, ack.OnAck, ack.OnError, ack.UserData, ack.Free,
                            completion, userData, ref nativeResult),
                    "zerobus_sdk_create_multiplexed_stream_async", feature, ref result),
            "zerobus_sdk_create_multiplexed_stream_async", feature);
    }

    public static unsafe Task<long> MultiplexedIngestProtoRecordAsync(IntPtr mux, byte[] data) =>
        ScheduleMuxAsync<long, (IntPtr Mux, byte[] Data), OffsetAsyncCallback>((mux, data), MuxIdCompletion,
            static ((IntPtr Mux, byte[] Data) call, OffsetAsyncCallback completion, IntPtr userData, ref CResult result) =>
            {
                fixed (byte* dataPtr = call.Data)
                    return NativeMethods.MultiplexedStreamIngestProtoRecordAsync(
                        call.Mux, dataPtr, (nuint)call.Data.Length, completion, userData, ref result);
            }, "zerobus_multiplexed_stream_ingest_proto_record_async", "async multiplexed ingest");

    public static Task<long> MultiplexedIngestJsonRecordAsync(IntPtr mux, string json) =>
        ScheduleMuxAsync<long, (IntPtr Mux, string Json), OffsetAsyncCallback>((mux, json), MuxIdCompletion,
            static ((IntPtr Mux, string Json) call, OffsetAsyncCallback completion, IntPtr userData, ref CResult result) =>
                NativeMethods.MultiplexedStreamIngestJsonRecordAsync(
                    call.Mux, call.Json, completion, userData, ref result),
            "zerobus_multiplexed_stream_ingest_json_record_async", "async multiplexed ingest");

    public static unsafe Task<long?> MultiplexedIngestProtoRecordsAsync(IntPtr mux, byte[][] records) =>
        ScheduleMuxAsync<long?, (IntPtr Mux, byte[][] Records), OffsetAsyncCallback>((mux, records), MuxBatchIdCompletion,
            static ((IntPtr Mux, byte[][] Records) call, OffsetAsyncCallback completion, IntPtr userData, ref CResult result) =>
            {
                if (call.Records.Length > 0 && call.Records.Length <= SmallProtoBatchMaxRecords)
                    return ScheduleProtoRecordsSmall(call.Mux, call.Records, completion, userData, ref result);
                using var batch = BatchBuffers.Proto(call.Records);
                return NativeMethods.MultiplexedStreamIngestProtoRecordsAsync(
                    call.Mux, (byte**)batch.Pointers, batch.Lengths, batch.Count, completion, userData, ref result);
            }, "zerobus_multiplexed_stream_ingest_proto_records_async", "async multiplexed batch ingest");

    // The FFI copies the records before the call returns, so the pins last for this call.
    private static unsafe bool ScheduleProtoRecordsSmall(
        IntPtr mux, byte[][] records, OffsetAsyncCallback completion, IntPtr userData, ref CResult result)
    {
        var handles = new GCHandle[records.Length];
        var ptrs = stackalloc IntPtr[records.Length];
        var lens = stackalloc nuint[records.Length];
        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record.Length == 0 ? BatchBuffers.EmptyRecord : record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }
            return NativeMethods.MultiplexedStreamIngestProtoRecordsAsync(
                mux, (byte**)ptrs, lens, (nuint)records.Length, completion, userData, ref result);
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }
    }

    public static unsafe Task<long?> MultiplexedIngestJsonRecordsAsync(IntPtr mux, string[] records) =>
        ScheduleMuxAsync<long?, (IntPtr Mux, string[] Records), OffsetAsyncCallback>((mux, records), MuxBatchIdCompletion,
            static ((IntPtr Mux, string[] Records) call, OffsetAsyncCallback completion, IntPtr userData, ref CResult result) =>
            {
                using var batch = BatchBuffers.Json(call.Records, checkedNul: true);
#if DEBUG
                MultiplexedJsonBatchEncodedForTest?.Invoke((IntPtr)batch.Pointers);
#endif
                return NativeMethods.MultiplexedStreamIngestJsonRecordsAsync(
                    call.Mux, batch.Pointers, batch.Count, completion, userData, ref result);
            }, "zerobus_multiplexed_stream_ingest_json_records_async", "async multiplexed batch ingest");

    public static Task MultiplexedWaitForMessageIdAsync(IntPtr mux, long messageId) =>
        ScheduleMuxAsync<bool, (IntPtr Mux, long MessageId), BoolAsyncCallback>((mux, messageId), MuxDoneCompletion,
            static ((IntPtr Mux, long MessageId) call, BoolAsyncCallback completion, IntPtr userData, ref CResult result) =>
                NativeMethods.MultiplexedStreamWaitForMessageIdAsync(
                    call.Mux, call.MessageId, completion, userData, ref result),
            "zerobus_multiplexed_stream_wait_for_message_id_async", "async multiplexed wait");

    public static Task MultiplexedFlushAsync(IntPtr mux)
    {
#if DEBUG
        if (MultiplexedFlushAsyncForTest is { } test) return test(mux);
#endif
        return ScheduleMuxAsync<bool, IntPtr, BoolAsyncCallback>(mux, MuxDoneCompletion,
            static (IntPtr call, BoolAsyncCallback completion, IntPtr userData, ref CResult result) =>
                NativeMethods.MultiplexedStreamFlushAsync(call, completion, userData, ref result),
            "zerobus_multiplexed_stream_flush_async", "async multiplexed flush");
    }

    public static Task MultiplexedCloseAsync(IntPtr mux, Action? onScheduled = null)
    {
#if DEBUG
        if (MultiplexedCloseAsyncForTest is { } test) { onScheduled?.Invoke(); return test(mux); }
#endif
        return ScheduleMuxAsync<bool, IntPtr, BoolAsyncCallback>(mux, MuxDoneCompletion,
            static (IntPtr call, BoolAsyncCallback completion, IntPtr userData, ref CResult result) =>
            {
#if DEBUG
                if (MultiplexedCloseScheduleForTest is { } schedule) return schedule(completion, userData, ref result);
#endif
                return NativeMethods.MultiplexedStreamCloseAsync(call, completion, userData, ref result);
            },
            "zerobus_multiplexed_stream_close_async", "async multiplexed close", onScheduled);
    }

    internal static async Task MultiplexedCloseForDisposeAsync(IntPtr mux)
    {
        var admitted = false;
        try
        {
            await MultiplexedCloseAsync(mux, () => admitted = true).ConfigureAwait(false);
        }
        catch (Exception ex) when (!admitted && ex is not ZerobusException { ErrorCode: ZerobusErrorCode.BlockingInAckCallback })
        {
            // The dispose worker must try to drain the stream before it frees the handle.
            // A scheduling failure (such as a missing export) has not started a close.
            MultiplexedClose(mux);
        }
    }

    public static Task<ReadOnlyMemory<byte>[]> MultiplexedGetUnackedRecordsAsync(IntPtr mux) =>
        ScheduleMuxAsync<ReadOnlyMemory<byte>[], IntPtr, RecordArrayAsyncCallback>(mux, MuxRecordsCompletion,
            static (IntPtr call, RecordArrayAsyncCallback completion, IntPtr userData, ref CResult result) =>
                NativeMethods.MultiplexedStreamGetUnackedRecordsAsync(call, completion, userData, ref result),
            "zerobus_multiplexed_stream_get_unacked_records_async", "async get unacknowledged multiplexed records");
}
