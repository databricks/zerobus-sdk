// Safe wrappers around the multiplexed-stream P/Invoke calls (Beta). Valid
// message IDs can be negative, so success always comes from the CResult,
// never from the sign of a return value.

using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

internal static partial class NativeInterop
{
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

        public static BatchBuffers Json(string[] records)
        {
            var batch = new BatchBuffers(records.Length, proto: false);
            try
            {
                for (var i = 0; i < records.Length; i++)
                {
                    var record = records[i];
                    if (record is null)
                        throw new ArgumentNullException(nameof(records), $"Batch record at index {i} is null.");
                    if (record.Contains('\0'))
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

    public static unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdkPtr, string tableName, ReadOnlySpan<byte> descriptor, StreamAuth auth,
        int streamCount, ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback)
    {
        CheckStreamAuthSize();
        CheckPatSupport(auth);
        var result = CResult.Create();
        var nativeAuth = default(CStreamAuth);
        var tablePtr = IntPtr.Zero;
        var entered = false;
        MultiplexedAckCallbackRegistration? registration = null;
        IntPtr mux;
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
                mux = NativeMethods.SdkCreateMultiplexedStream(
                    sdkPtr, tablePtr, descPtr, (nuint)descriptor.Length, ref nativeAuth,
                    (nuint)streamCount, ref options, ack.OnAck, ack.OnError, ack.UserData, ack.Free, ref result);
            }
        }
        // The missing-export catch comes first: NotEntered is also true for a
        // missing export, so the generic catch would hide the newer-FFI error.
        catch (EntryPointNotFoundException e) when (entered)
        {
            // A missing export fails at binding, so the FFI never took user_data.
            FreeUserDataBeforeEntry(in nativeAuth);
            registration?.Release();
            throw NativeMethods.RequiresNewerFfi(
                "zerobus_sdk_create_multiplexed_stream", "CreateMultiplexedStream", e);
        }
        catch (Exception e) when (NotEntered(entered, e))
        {
            FreeUserDataBeforeEntry(in nativeAuth);
            registration?.Release();
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tablePtr);
            FreeStreamAuthStrings(in nativeAuth);
        }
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

#if DEBUG
    // Test hooks: replace the native mux close, is-closed and free, like
    // StreamCloseForTest and its companions.
    internal static Func<IntPtr, CResult>? MultiplexedCloseForTest;
    internal static Func<IntPtr, bool>? MultiplexedIsClosedForTest;
    internal static Action<IntPtr>? MultiplexedFreeForTest;
#endif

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
}
