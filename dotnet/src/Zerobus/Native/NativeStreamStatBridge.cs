// Counts Arrow stream statistics into System.Diagnostics.Metrics counters. The native stats
// callback calls the trampoline on IO threads; the per-stream recorder is its user data.

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Owns the SDK meter and its Arrow stream counters, and the trampoline the native stats callback calls.
/// </summary>
/// <remarks>
/// The trampoline runs on native IO threads and may run concurrently. It only adds to counters with
/// tags precomputed by <see cref="StreamStatRecorder"/>. It never calls the SDK and never blocks.
/// </remarks>
internal static unsafe class NativeStreamStatBridge
{
    private static readonly Meter s_meter = new(ZerobusMetrics.MeterName, SdkVersion.Version);

    internal static readonly Counter<long> RecordsSent = s_meter.CreateCounter<long>(
        "zerobus.client.records.sent", "{record}",
        "Records in Arrow batches handed to the transport. A retry counts the records it resends.");

    internal static readonly Counter<long> BytesSent = s_meter.CreateCounter<long>(
        "zerobus.client.bytes.sent", "By",
        "Encoded payload bytes handed to the transport, excluding transport framing and schema. "
        + "With ArrowIpcCompression.Lz4Frame or Zstd (the default), the size after IPC compression.");

    internal static readonly Counter<long> BytesUncompressed = s_meter.CreateCounter<long>(
        "zerobus.client.bytes.uncompressed", "By",
        "Arrow IPC buffer bytes before compression, excluding metadata and padding.");

    internal static readonly Counter<long> BatchesAcked = s_meter.CreateCounter<long>(
        "zerobus.client.batches.acked", "{batch}",
        "Batches acknowledged by the server.");

    internal static readonly Counter<long> Reconnects = s_meter.CreateCounter<long>(
        "zerobus.client.reconnects", "{reconnect}",
        "Stream reconnects. The reason tag is transient_failure, server_rotation, or unknown.");

    /// <summary>True when a listener enabled at least one instrument of the meter.</summary>
    internal static bool AnyEnabled =>
        RecordsSent.Enabled || BytesSent.Enabled || BytesUncompressed.Enabled
        || BatchesAcked.Enabled || Reconnects.Enabled;

    /// <summary>The trampoline function pointer, the value passed to the native options.</summary>
    internal static delegate* unmanaged[Cdecl]<CStreamStat*, void*, void> NativeCallback =>
        (delegate* unmanaged[Cdecl]<CStreamStat*, void*, void>)&OnStatNative;

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static void OnStatNative(CStreamStat* stat, void* userData)
    {
        try
        {
            // The recorder frees its handle only after the last native free returns, and no callback runs after
            // that, so the target is alive.
            var recorder = (StreamStatRecorder?)GCHandle.FromIntPtr((IntPtr)userData).Target;
            recorder?.Record(stat);
        }
        catch (Exception ex)
        {
            // Never let an exception unwind across the native boundary. A failing trace listener must not either.
            try
            {
                Trace.TraceError($"Zerobus: native stats callback threw: {ex}");
            }
            catch
            {
                // Ignored: nothing else can report this failure.
            }
        }
    }
}

/// <summary>
/// The per-stream counter state. It is the user data of one Arrow stream and of every stream recreated
/// from it. A managed reference count frees its GCHandle after the last native free.
/// </summary>
internal sealed class StreamStatRecorder
{
    // Field end offsets: a field is read only if the native struct_size covers its end.
    private static readonly int KindEnd = Marshal.OffsetOf<CStreamStat>(nameof(CStreamStat.Kind)).ToInt32() + sizeof(int);
    private static readonly int ReasonEnd = Marshal.OffsetOf<CStreamStat>(nameof(CStreamStat.Reason)).ToInt32() + sizeof(int);
    private static readonly int RecordsEnd = Marshal.OffsetOf<CStreamStat>(nameof(CStreamStat.Records)).ToInt32() + sizeof(ulong);
    private static readonly int ApproximateBytesEnd = Marshal.OffsetOf<CStreamStat>(nameof(CStreamStat.ApproximateWireBytes)).ToInt32() + sizeof(ulong);
    private static readonly int UncompressedBytesEnd = Marshal.OffsetOf<CStreamStat>(nameof(CStreamStat.UncompressedBytes)).ToInt32() + sizeof(ulong);

    // Tags are built once per stream, so the callback path does not allocate.
    private readonly KeyValuePair<string, object?>[] _tableTags;
    private readonly KeyValuePair<string, object?>[] _transientReconnectTags;
    private readonly KeyValuePair<string, object?>[] _rotationReconnectTags;
    private readonly KeyValuePair<string, object?>[] _unknownReconnectTags;

    private int _refs;
    private GCHandle _handle;

#if DEBUG
    // Recorders whose handle is not yet freed, with their table; tests read them to check
    // that every create and recreate path drops its reference.
    private static readonly ConcurrentDictionary<StreamStatRecorder, string> LiveRecorders = new();
    private static readonly ConcurrentDictionary<string, int> CreatedRecorders = new();

    internal static int LiveCountForTests(string table) => LiveRecorders.Values.Count(t => t == table);

    internal static int CreatedCountForTests(string table) => CreatedRecorders.GetValueOrDefault(table);
#endif

    private StreamStatRecorder(string table)
    {
        _tableTags = [new("zerobus.table", table)];
        _transientReconnectTags = [new("zerobus.table", table), new("reason", "transient_failure")];
        _rotationReconnectTags = [new("zerobus.table", table), new("reason", "server_rotation")];
        _unknownReconnectTags = [new("zerobus.table", table), new("reason", "unknown")];
        // The creating stream holds the first reference.
        _refs = 1;
        _handle = GCHandle.Alloc(this);
#if DEBUG
        LiveRecorders[this] = table;
        CreatedRecorders.AddOrUpdate(table, 1, static (_, n) => n + 1);
#endif
    }

    /// <summary>The GCHandle value to pass as the native user data. Valid until the last <see cref="Release"/>.</summary>
    internal IntPtr UserData => GCHandle.ToIntPtr(_handle);

    /// <summary>
    /// Returns a recorder when a listener enabled one of the instruments, or <c>null</c>. A
    /// <c>null</c> result means no stats callback is registered.
    /// </summary>
    internal static StreamStatRecorder? TryCreate(string table) =>
        NativeStreamStatBridge.AnyEnabled ? new StreamStatRecorder(table) : null;

    /// <summary>Adds a reference for a stream that the native side will free.</summary>
    internal void AddRef()
    {
        if (Interlocked.Increment(ref _refs) == 1)
            throw new InvalidOperationException("The stats recorder was already released.");
    }

    /// <summary>Drops a reference. Frees the GCHandle with the last one, after the native free that held it.</summary>
    internal void Release()
    {
        if (Interlocked.Decrement(ref _refs) == 0)
        {
            _handle.Free();
#if DEBUG
            LiveRecorders.TryRemove(this, out _);
#endif
        }
    }

    /// <summary>Adds one native statistic. Fields the native struct_size does not cover count as zero.</summary>
    internal unsafe void Record(CStreamStat* stat)
    {
        var size = stat->StructSize;
        if (size < (nuint)KindEnd)
            return;

        switch (stat->Kind)
        {
            case FfiStreamStatKind.BatchSent:
                if (size >= (nuint)RecordsEnd)
                    Add(NativeStreamStatBridge.RecordsSent, stat->Records, _tableTags);
                if (size >= (nuint)ApproximateBytesEnd)
                    Add(NativeStreamStatBridge.BytesSent, stat->ApproximateWireBytes, _tableTags);
                if (size >= (nuint)UncompressedBytesEnd)
                    Add(NativeStreamStatBridge.BytesUncompressed, stat->UncompressedBytes, _tableTags);
                break;

            case FfiStreamStatKind.BatchAcked:
                NativeStreamStatBridge.BatchesAcked.Add(1, _tableTags);
                break;

            case FfiStreamStatKind.Reconnected:
                // An unreadable or unknown reason still counts the reconnect, as reason "unknown".
                var reason = size >= (nuint)ReasonEnd ? stat->Reason : FfiReconnectReason.None;
                NativeStreamStatBridge.Reconnects.Add(1, ReconnectTags(reason));
                break;

            default:
                // Unknown kinds come from a newer native library; ignore them.
                break;
        }
    }

    private KeyValuePair<string, object?>[] ReconnectTags(int reason) => reason switch
    {
        FfiReconnectReason.TransientFailure => _transientReconnectTags,
        FfiReconnectReason.ServerRotation => _rotationReconnectTags,
        _ => _unknownReconnectTags,
    };

    private static void Add(Counter<long> counter, ulong value, KeyValuePair<string, object?>[] tags)
    {
        if (value == 0)
            return;
        counter.Add(value > long.MaxValue ? long.MaxValue : (long)value, tags);
    }

#if DEBUG
    /// <summary>For tests: the current reference count.</summary>
    internal int RefCountForTests => Volatile.Read(ref _refs);

    /// <summary>For tests: whether the GCHandle still holds this recorder.</summary>
    internal bool HandleAllocatedForTests => _handle.IsAllocated;
#endif
}
