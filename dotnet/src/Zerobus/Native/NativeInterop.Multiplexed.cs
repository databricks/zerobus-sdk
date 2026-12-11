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

    /// <summary>CStreamAuthKind values from zerobus.h.</summary>
    private const uint AuthKindHeadersProvider = 1;
    private const uint AuthKindOAuth = 2;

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

    private static void ThrowIfFailed(ref CResult result, string fallback)
    {
        ThrowIfFailed(ref result);
        if (!result.Success)
            throw new ZerobusException(fallback, isRetryable: false);
    }

    // --- Create ---

    public static unsafe IntPtr SdkCreateMultiplexedStream(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        HeadersProviderBridge? bridge,
        int streamCount,
        CStreamConfigurationOptions options,
        IMultiplexedAckCallback? callback)
    {
        IntPtr tablePtr = IntPtr.Zero;
        IntPtr clientId = IntPtr.Zero;
        IntPtr clientSecret = IntPtr.Zero;
        try
        {
            tablePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            // Zero the whole struct, padding included, so the FFI never reads
            // stack garbage from a field this code does not set.
            var storage = stackalloc byte[sizeof(CStreamAuth)];
            new Span<byte>(storage, sizeof(CStreamAuth)).Clear();
            var nativeAuth = (CStreamAuth*)storage;
            nativeAuth->StructSize = (nuint)sizeof(CStreamAuth);
            if (bridge is not null)
            {
                nativeAuth->Kind = AuthKindHeadersProvider;
                nativeAuth->HeadersCallback = Marshal.GetFunctionPointerForDelegate(bridge.Callback);
                nativeAuth->FreeUserData = Marshal.GetFunctionPointerForDelegate(bridge.FreeCallback);
            }
            else
            {
                // MultiplexedHeadersBridge returns null only for OAuth.
                var oauth = (StreamAuth.OAuthCredentials)auth;
                clientId = Marshal.StringToCoTaskMemUTF8(oauth.ClientId);
                clientSecret = Marshal.StringToCoTaskMemUTF8(oauth.ClientSecret);
                nativeAuth->Kind = AuthKindOAuth;
                nativeAuth->ClientId = clientId;
                nativeAuth->ClientSecret = clientSecret;
            }

            var result = new CResult();
            IntPtr mux;
            fixed (byte* descPtr = descriptor.Span)
            {
                // After the call the FFI owns the provider handle (auth.user_data)
                // and the ack key, also on a rejected create; before it, they are
                // freed here.
                var handle = bridge is null ? default : GCHandle.Alloc(bridge);
                long ackKey = 0;
                var transferred = false;
                try
                {
                    nativeAuth->UserData = bridge is null ? IntPtr.Zero : GCHandle.ToIntPtr(handle);
                    ackKey = MultiplexedAckCallbackRegistry.Register(callback);
                    var ack = MultiplexedAckCallbackRegistry.NativeParameters(ackKey);
                    mux = NativeMethods.SdkCreateMultiplexedStream(
                        sdkPtr, tablePtr, descPtr, (nuint)descriptor.Length, nativeAuth,
                        (nuint)streamCount, ref options, ack.OnAck, ack.OnError, ack.UserData, ack.Free, ref result);
                    transferred = true;
                }
                finally
                {
                    if (!transferred)
                    {
                        if (handle.IsAllocated)
                            handle.Free();
                        MultiplexedAckCallbackRegistry.Release(ackKey);
                    }
                }
            }
            if (mux == IntPtr.Zero)
            {
                ThrowIfFailed(ref result);
                throw new ZerobusException("Failed to create multiplexed stream", isRetryable: false);
            }
            return mux;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tablePtr);
            Marshal.FreeCoTaskMem(clientId);
            Marshal.FreeCoTaskMem(clientSecret);
        }
    }

    // --- Blocking calls ---

    public static unsafe long MultiplexedIngestProtoRecord(IntPtr mux, ReadOnlySpan<byte> data)
    {
        var result = new CResult();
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
        var result = new CResult();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecord(mux, json, ref result);
        ThrowIfFailed(ref result, "Ingest failed with unknown error");
        return id;
    }

    public static unsafe long? MultiplexedIngestProtoRecords(IntPtr mux, byte[][] records)
    {
        using var batch = BatchBuffers.Proto(records);
        var result = new CResult();
        var id = NativeMethods.MultiplexedStreamIngestProtoRecords(
            mux, (byte**)batch.Pointers, batch.Lengths, batch.Count, ref result);
        ThrowIfFailed(ref result, "Batch ingest failed with unknown error");
        return BatchId(id);
    }

    public static unsafe long? MultiplexedIngestJsonRecords(IntPtr mux, string[] records)
    {
        using var batch = BatchBuffers.Json(records);
        var result = new CResult();
        var id = NativeMethods.MultiplexedStreamIngestJsonRecords(mux, batch.Pointers, batch.Count, ref result);
        ThrowIfFailed(ref result, "Batch ingest failed with unknown error");
        return BatchId(id);
    }

    public static void MultiplexedWaitForMessageId(IntPtr mux, long messageId)
    {
        var result = new CResult();
        NativeMethods.MultiplexedStreamWaitForMessageId(mux, messageId, ref result);
        ThrowIfFailed(ref result, "Wait failed with unknown error");
    }

    public static void MultiplexedFlush(IntPtr mux)
    {
        var result = new CResult();
        NativeMethods.MultiplexedStreamFlush(mux, ref result);
        ThrowIfFailed(ref result, "Flush failed with unknown error");
    }

    public static void MultiplexedClose(IntPtr mux)
    {
        var result = new CResult();
        NativeMethods.MultiplexedStreamClose(mux, ref result);
        ThrowIfFailed(ref result, "Close failed with unknown error");
    }

    public static ReadOnlyMemory<byte>[] MultiplexedGetUnackedRecords(IntPtr mux)
    {
        var result = new CResult();
        var array = NativeMethods.MultiplexedStreamGetUnackedRecords(mux, ref result);
        if (!result.Success)
        {
            NativeMethods.FreeRecordArray(array);
            ThrowIfFailed(ref result, "Failed to get unacknowledged records");
        }
        return ConvertRecordArrayAndFree(array);
    }
}
