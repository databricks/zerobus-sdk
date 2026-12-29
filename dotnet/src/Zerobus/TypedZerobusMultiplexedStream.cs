namespace Databricks.Zerobus;

/// <summary>
/// A multiplexed stream (Beta): several sub-streams to one table behind one
/// handle, to raise throughput when a single stream is the bottleneck. Base of
/// <see cref="JsonZerobusMultiplexedStream"/> and
/// <see cref="ProtoZerobusMultiplexedStream"/>; create one with
/// <see cref="ZerobusSdk.CreateJsonMultiplexedStream"/> or
/// <see cref="ZerobusSdk.CreateProtoMultiplexedStream"/>.
/// </summary>
/// <remarks>
/// <para>
/// Each ingest call goes to the next sub-stream, round-robin, and returns a
/// message ID. Valid message IDs can be negative; compare them for equality
/// only and use them only with the stream that returned them. Records keep
/// their order within a sub-stream, not across sub-streams. Ingest in a loop
/// and call <see cref="Flush"/> once; do not wait on every ID.
/// </para>
/// <para>
/// If a sub-stream fails, the stream stops accepting records once a call
/// observes the failure (<see cref="IsClosed"/> becomes true). Recover what was
/// not acknowledged with <c>GetUnackedRecords()</c>, plus any record or batch whose
/// ingest call failed, and send it on a new stream. Every call returns the same
/// records, so send them once. Records that reached the server before the
/// failure can be written twice by the replay.
/// </para>
/// <para>
/// All methods are thread-safe. <see cref="Close"/> keeps the native stream,
/// so <c>GetUnackedRecords()</c> works after it (also after a failed Close);
/// <see cref="Dispose"/> closes the stream and frees it. Calls after Dispose throw <see cref="ObjectDisposedException"/>.
/// Do not call any blocking multiplexed method from an SDK callback: the sync
/// creates, <see cref="JsonZerobusMultiplexedStream.IngestRecord"/>,
/// <see cref="JsonZerobusMultiplexedStream.IngestRecords"/>,
/// <see cref="WaitForMessageId"/>, <see cref="Flush"/>, <see cref="Close"/>,
/// <c>GetUnackedRecords</c> and <see cref="Dispose"/>. The SDK checks the mux
/// headers provider (including its async continuations) and the mux ack
/// callback, and rejects those calls, before any lock, with
/// <see cref="ZerobusErrorCode.BlockingInAckCallback"/>; a rejected call leaves the
/// stream open, so dispose the stream later from another thread.
/// <see cref="IsClosed"/> is allowed from callbacks: it takes no lock and never
/// waits for a close. From an ordinary <see cref="IAckCallback"/> method, the same
/// calls except Dispose fail with <see cref="ZerobusErrorCode.BlockingInAckCallback"/>
/// from the native library; do not call Dispose there. The SDK does not check a
/// federated token supplier, but the same calls block there and must not be made.
/// Call Close or Flush outside callbacks.
/// </para>
/// </remarks>
public abstract class TypedZerobusMultiplexedStream : IDisposable
{
    private readonly ZerobusMultiplexedStream _inner;

    internal TypedZerobusMultiplexedStream(ZerobusMultiplexedStream inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    internal ZerobusMultiplexedStream Inner => _inner;

    /// <summary>
    /// Whether the stream is closed: by <see cref="Close"/>, or because a call
    /// observed a sub-stream failure. Returns <c>true</c> at once while a close
    /// or dispose is still running, instead of waiting for it. Throws after Dispose.
    /// Allowed from SDK callbacks: it takes no lock and never waits.
    /// </summary>
    public bool IsClosed() => _inner.IsClosed();

    /// <summary>
    /// Waits until the record or batch behind <paramref name="messageId"/> is
    /// acknowledged. A failure of another sub-stream does not fail this wait.
    /// For high throughput, prefer one <see cref="Flush"/> after an ingest loop.
    /// </summary>
    /// <exception cref="ZerobusException">Its sub-stream failed, or the wait exceeded the flush timeout.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public void WaitForMessageId(long messageId) => _inner.WaitForMessageId(messageId);

    /// <summary>Waits until every record queued on every sub-stream is acknowledged.</summary>
    /// <exception cref="ZerobusException">
    /// The flush timed out, the stream is closed, or a sub-stream failed; check
    /// <see cref="IsClosed"/> to tell a failed stream from a timeout, and recover
    /// with <c>GetUnackedRecords()</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public void Flush() => _inner.Flush();

    /// <summary>
    /// Flushes and closes every sub-stream, after calls in progress. The stream
    /// stays valid for <c>GetUnackedRecords()</c> until it is disposed. A callback
    /// can run after close returns; see <see cref="IMultiplexedAckCallback"/>.
    /// </summary>
    /// <remarks>
    /// After a close failure, later calls succeed without repeating the native
    /// close unless the failure occurred before native close ran and the stream
    /// is still open; then a later call tries again. A later successful close
    /// does not confirm durability. Do not call Close from any SDK callback. A
    /// blocking-call rejection leaves the stream open. Call Close or Flush
    /// outside callbacks.
    /// </remarks>
    /// <exception cref="ZerobusException">The flush or close failed. A blocking-call rejection from a callback leaves the stream open.</exception>
    public void Close() => _inner.Close();

    /// <summary>
    /// Closes the stream and frees it. A close error is logged through
    /// <see cref="System.Diagnostics.Trace"/>, not thrown; call <see cref="Close"/>
    /// first to observe it.
    /// </summary>
    /// <remarks>
    /// Do not call Dispose from any SDK callback. A call from a mux headers
    /// provider or a mux ack callback is rejected and leaves the stream open.
    /// The call that frees the native handle waits for running callbacks.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Dispose was called from a mux headers provider or a mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>); the stream stays open.
    /// </exception>
    public void Dispose()
    {
        _inner.Dispose();
        GC.SuppressFinalize(this);
    }
}

/// <summary>A multiplexed JSON stream (Beta). See <see cref="TypedZerobusMultiplexedStream"/>.</summary>
public sealed class JsonZerobusMultiplexedStream : TypedZerobusMultiplexedStream
{
    internal JsonZerobusMultiplexedStream(ZerobusMultiplexedStream inner)
        : base(inner)
    {
    }

    /// <summary>
    /// Ingests one JSON record into the next sub-stream and returns its message
    /// ID once it is queued (waiting for room, up to 30 seconds, when that
    /// sub-stream is at capacity). A failed call queued nothing.
    /// </summary>
    /// <exception cref="ArgumentException">The record contains a NUL character.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long IngestRecord(string record)
    {
        ArgumentNullException.ThrowIfNull(record);
        ZerobusSdk.ThrowIfHasNul(record, nameof(record), "Record");
        return Inner.IngestJsonRecord(record);
    }

    /// <summary>
    /// Ingests a batch into one sub-stream and returns one message ID for the
    /// whole batch, or <c>null</c> for an empty batch (which still throws on a
    /// closed stream). Send at least stream-count batches to spread load.
    /// </summary>
    /// <exception cref="ArgumentNullException"><paramref name="records"/> or a record is null.</exception>
    /// <exception cref="ArgumentException">A record contains a NUL character.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long? IngestRecords(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestJsonRecords(records);
    }

    /// <summary>
    /// Closes the stream if it is still open and returns every record that was
    /// not acknowledged. Errors from that close are ignored.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public string[] GetUnackedRecords() =>
        Array.ConvertAll(Inner.GetUnackedRecords(), memory => System.Text.Encoding.UTF8.GetString(memory.Span));
}

/// <summary>A multiplexed Protocol Buffer stream (Beta). See <see cref="TypedZerobusMultiplexedStream"/>.</summary>
public sealed class ProtoZerobusMultiplexedStream : TypedZerobusMultiplexedStream
{
    internal ProtoZerobusMultiplexedStream(ZerobusMultiplexedStream inner)
        : base(inner)
    {
    }

    /// <summary>
    /// Ingests one Protocol Buffer record into the next sub-stream and returns
    /// its message ID once it is queued (waiting for room, up to 30 seconds, when
    /// that sub-stream is at capacity). A failed call queued nothing.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long IngestRecord(byte[] record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestProtoRecord(record);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    public long IngestRecord(ReadOnlySpan<byte> record) => Inner.IngestProtoRecord(record);

    /// <summary>
    /// Ingests a batch into one sub-stream and returns one message ID for the
    /// whole batch, or <c>null</c> for an empty batch (which still throws on a
    /// closed stream). Send at least stream-count batches to spread load.
    /// </summary>
    /// <exception cref="ArgumentNullException">A record is null.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from a mux headers provider or mux ack callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long? IngestRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestProtoRecords(records);
    }

    /// <inheritdoc cref="JsonZerobusMultiplexedStream.GetUnackedRecords"/>
    public ReadOnlyMemory<byte>[] GetUnackedRecords() => Inner.GetUnackedRecords();
}
