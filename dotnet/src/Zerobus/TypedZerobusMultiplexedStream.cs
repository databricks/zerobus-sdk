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
/// only and use them only with the stream that returned them. Sync records keep
/// their order within a sub-stream, not across sub-streams. Async ingests are queued per
/// sub-stream in call order, after calls that returned before they started; a capacity
/// wait delays later calls on that sub-stream only. Overlapping async calls have no
/// defined order, and blocking ingests take no admission turn. Ingest in a loop and call <see cref="Flush"/> or
/// <see cref="FlushAsync(CancellationToken)"/> once; do not wait on every ID.
/// </para>
/// <para>
/// If a sub-stream fails, the stream stops accepting records once a call
/// observes the failure (<see cref="IsClosed"/> becomes true). To recover, stop new
/// ingests and wait for every ingest task you started. Then send the records from
/// <c>GetUnackedRecords()</c>, plus any record or batch whose ingest call failed before
/// it queued, on a new stream. Every call returns the same records, so send them once.
/// Records that reached the server before the failure can be written twice by the
/// replay.
/// </para>
/// <para>
/// All methods are thread-safe. <see cref="Close"/> and <see cref="CloseAsync"/> keep
/// the native stream, so <c>GetUnackedRecords()</c> works after either call, even on failure.
/// <see cref="Dispose"/> and <see cref="DisposeAsync"/> close and free the stream after pending async operations finish.
/// Other operations fail with <see cref="ObjectDisposedException"/> while or after Dispose runs;
/// <see cref="IsClosed"/> can still report the state while disposal is in progress.
/// Do not call any blocking multiplexed method from an SDK callback. From an ack callback,
/// async methods other than <see cref="DisposeAsync"/> and async creates may be called, but
/// do not wait for their tasks there.
/// The SDK rejects the blocking calls from a mux callback before any lock, with
/// <see cref="ZerobusErrorCode.BlockingInAckCallback"/>. The rejected calls are listed in
/// the remarks of <see cref="IMultiplexedAckCallback"/>. A rejected call leaves the stream
/// open, so dispose the stream later from another thread. <see cref="IsClosed"/> is allowed
/// from callbacks: it never waits for a lock or a close. The SDK does not check a
/// federated token supplier, but the same calls block there and must not be made. Call Close
/// or Flush outside callbacks.
/// </para>
/// <para>
/// An already-canceled token prevents an async native call. Later cancellation cancels
/// only the task wait; the native operation continues. A canceled async ingest has an
/// unknown outcome: its record may still be queued, so do not resend it. Async ingests
/// have no back-pressure; a call that waits for capacity over 30 seconds fails.
/// </para>
/// </remarks>
public abstract class TypedZerobusMultiplexedStream : IDisposable, IAsyncDisposable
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
    /// Allowed from SDK callbacks: it never waits for a lock or a close.
    /// </summary>
    public bool IsClosed() => _inner.IsClosed();

    /// <summary>
    /// Waits until the record or batch behind <paramref name="messageId"/> is
    /// acknowledged. A failure of another sub-stream does not fail this wait.
    /// For high throughput, prefer one <see cref="Flush"/> after an ingest loop.
    /// </summary>
    /// <exception cref="ZerobusException">Its sub-stream failed, or the wait exceeded the flush timeout.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public void WaitForMessageId(long messageId) => _inner.WaitForMessageId(messageId);

    /// <summary>
    /// Waits asynchronously until the record or batch behind <paramref name="messageId"/>
    /// is acknowledged. Prefer one <see cref="FlushAsync(CancellationToken)"/> after an ingest loop.
    /// </summary>
    /// <param name="messageId">The ID returned by an ingest call.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native operation.</param>
    /// <exception cref="ZerobusException">The record failed or the wait exceeded the flush timeout.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task WaitForMessageIdAsync(long messageId, CancellationToken cancellationToken = default) =>
        _inner.WaitForMessageIdAsync(messageId, cancellationToken);

    /// <summary>Waits until every record queued on every sub-stream is acknowledged.</summary>
    /// <remarks>
    /// Covers every blocking ingest that returned and every async ingest accepted
    /// before the call, even if its task is still pending. An async ingest that fails is
    /// not covered. Later ingests may also be covered. Uses one
    /// <see cref="StreamConfigurationOptions.FlushTimeout"/> budget from the call. A running
    /// <c>Close</c> or <c>GetUnackedRecords</c> can hold the stream first, so a flush can run longer.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// The flush timed out, the stream is closed, or a sub-stream failed; check
    /// <see cref="IsClosed"/> to tell a failed stream from a timeout, and recover
    /// with <c>GetUnackedRecords()</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public void Flush() => _inner.Flush();

    /// <summary>Asynchronously waits until every queued record is acknowledged.</summary>
    /// <remarks>Covers the same ingests, with the same flush budget, as <see cref="Flush"/>.</remarks>
    /// <param name="cancellationToken">Cancels the wait, not the native operation.</param>
    /// <exception cref="ZerobusException">The stream is closed, a sub-stream failed, or the flush timed out.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default) =>
        _inner.FlushAsync(cancellationToken);

    /// <summary>
    /// Flushes and closes every sub-stream, after calls in progress. The stream
    /// stays valid for <c>GetUnackedRecords()</c> until it is disposed. A callback
    /// can run after close returns; see <see cref="IMultiplexedAckCallback"/>.
    /// </summary>
    /// <remarks>
    /// Close and CloseAsync share one close attempt. If the native close runs and fails, one
    /// caller gets the failure, and a later close succeeds without a new native close unless
    /// the stream is still open. A failure before the native close started goes to every
    /// caller, and a later close tries again. A canceled wait, an interrupted Close, or a
    /// CloseAsync started in an SDK callback (its own task still faults) does not take the
    /// failure, so a later close reports it.
    /// A later successful close does not confirm durability. Do not call Close from any SDK
    /// callback. A blocking-call rejection leaves the stream open.
    /// </remarks>
    /// <exception cref="ZerobusException">The flush or close failed.</exception>
    public void Close() => _inner.Close();

    /// <summary>Flushes and closes every sub-stream asynchronously. The stream stays valid
    /// for <c>GetUnackedRecords()</c> until it is disposed.</summary>
    /// <remarks>
    /// Close and CloseAsync share one close attempt. If the native close runs and fails, one
    /// caller gets the failure, and a later close succeeds without a new native close unless
    /// the stream is still open. A failure before the native close started goes to every
    /// caller, and a later close tries again. A canceled wait, an interrupted Close, or a
    /// CloseAsync started in an SDK callback (its own task still faults) does not take the
    /// failure, so a later close reports it.
    /// CloseAsync waits for calls in progress
    /// and accepted async ingests. It takes no managed lock; calls started afterward can still
    /// be accepted until the native close starts. You may start CloseAsync in an SDK callback,
    /// but do not await it there. A callback can run
    /// after close returns; see <see cref="IMultiplexedAckCallback"/>.
    /// </remarks>
    /// <param name="cancellationToken">Cancels the wait, not the native close. The stream may still be closed afterward.</param>
    /// <exception cref="ZerobusException">The flush or close failed.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native close continues if it had started.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposing or disposed.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default) =>
        _inner.CloseAsync(cancellationToken);

    /// <summary>
    /// Closes the stream and frees it. A close error is logged through
    /// <see cref="System.Diagnostics.Trace"/>, not thrown; call <see cref="Close"/>
    /// first to observe it.
    /// </summary>
    /// <remarks>
    /// Dispose waits for pending async operations and the native close. Each queued ingest
    /// on a full sub-stream waits its turn and then up to 30 seconds for capacity, so Dispose
    /// can wait up to 30 seconds per queued ingest on that sub-stream. A flush can outlast
    /// <see cref="StreamConfigurationOptions.FlushTimeout"/> by the rest of a running Close or
    /// GetUnackedRecords. A message-ID wait's timeout starts once it gets the stream. The close
    /// then runs its own flush with another timeout; canceling a wait does not shorten that work.
    /// A concurrent Dispose returns after the first finishes. Do not call Dispose from any
    /// SDK callback. A call from a mux callback is rejected and leaves the stream open. See
    /// <see cref="IMultiplexedAckCallback"/>. The freeing call waits for running callbacks.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Dispose was called from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>); the stream stays open.
    /// </exception>
    public void Dispose()
    {
        _inner.Dispose();
        GC.SuppressFinalize(this);
    }

    /// <summary>Closes and frees the stream asynchronously.</summary>
    /// <remarks>
    /// Waits for pending async operations and the native close, with the same flush and
    /// wait bounds as <see cref="Dispose"/>. Freeing waits for a running ack callback.
    /// Close errors are logged through <see cref="System.Diagnostics.Trace"/>, not thrown.
    /// Do not call it from an SDK callback.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// DisposeAsync was called from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>); the stream stays open.
    /// See <see cref="IMultiplexedAckCallback"/>.
    /// </exception>
    public ValueTask DisposeAsync() => _inner.DisposeAsync();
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
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long IngestRecord(string record)
    {
        ArgumentNullException.ThrowIfNull(record);
        ZerobusSdk.ThrowIfHasNul(record, nameof(record), "Record");
        return Inner.IngestJsonRecord(record);
    }

    /// <summary>Queues one JSON record asynchronously and returns its message ID.</summary>
    /// <param name="record">The JSON record.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native ingest. The record may still be queued, so do not resend it.</param>
    /// <exception cref="ArgumentException">The record is null or contains a NUL character; the returned task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<long> IngestRecordAsync(string record, CancellationToken cancellationToken = default)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(record);
            ZerobusSdk.ThrowIfHasNul(record, nameof(record), "Record");
        }
        catch (ArgumentException error)
        {
            return Task.FromException<long>(error);
        }
        return Inner.IngestJsonRecordAsync(record, cancellationToken);
    }

    /// <summary>
    /// Ingests a batch into one sub-stream and returns one message ID for the
    /// whole batch, or <c>null</c> for an empty batch (which still throws on a
    /// closed stream). Send at least stream-count batches to spread load.
    /// </summary>
    /// <exception cref="ArgumentNullException">The array or one record is null.</exception>
    /// <exception cref="ArgumentException">A record contains a NUL character.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long? IngestRecords(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestJsonRecords(records);
    }

    /// <summary>Queues a JSON batch asynchronously and returns its message ID, or null when empty.</summary>
    /// <param name="records">The JSON records.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native ingest. The batch may still be queued, so do not resend it.</param>
    /// <exception cref="ArgumentException">The array, one record, or a record's NUL content is invalid; the returned task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<long?> IngestRecordsAsync(string[] records, CancellationToken cancellationToken = default)
    {
        // Checked before the disposed and canceled checks, as the protobuf batch is.
        try
        {
            ArgumentNullException.ThrowIfNull(records);
            records = (string[])records.Clone(); // Validate and encode one snapshot, so a caller change can't skip the NUL check.
            for (var i = 0; i < records.Length; i++)
            {
                var record = records[i] ?? throw new ArgumentNullException(nameof(records), $"Batch record at index {i} is null.");
                if (record.Contains('\0'))
                    throw new ArgumentException($"Batch record at index {i} must not contain a NUL character.", nameof(records));
            }
        }
        catch (ArgumentException error)
        {
            return Task.FromException<long?>(error);
        }
        return Inner.IngestJsonRecordsAsync(records, cancellationToken);
    }

    /// <summary>
    /// Closes the stream if it is still open and returns every record that was
    /// not acknowledged. Errors from that close are ignored.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public string[] GetUnackedRecords() => ZerobusMultiplexedStream.DecodeJson(Inner.GetUnackedRecords());

    /// <summary>Asynchronously closes the stream if needed and returns its unacknowledged records.</summary>
    /// <remarks>Errors from that close are ignored.</remarks>
    /// <param name="cancellationToken">Cancels the wait, not the close.</param>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the close continues.</exception>
    public Task<string[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default) =>
        Inner.GetUnackedJsonRecordsAsync(cancellationToken);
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
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long IngestRecord(byte[] record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestProtoRecord(record);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    public long IngestRecord(ReadOnlySpan<byte> record) => Inner.IngestProtoRecord(record);

    /// <summary>Queues one Protocol Buffer record asynchronously and returns its message ID.</summary>
    /// <param name="record">The encoded record. The native call copies the bytes before returning.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native ingest. The record may still be queued, so do not resend it.</param>
    /// <exception cref="ArgumentNullException"><paramref name="record"/> is null; the returned task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<long> IngestRecordAsync(byte[] record, CancellationToken cancellationToken = default)
    {
        try { ArgumentNullException.ThrowIfNull(record); }
        catch (ArgumentException error) { return Task.FromException<long>(error); }
        return Inner.IngestProtoRecordAsync(record, cancellationToken);
    }

    /// <summary>
    /// Ingests a batch into one sub-stream and returns one message ID for the
    /// whole batch, or <c>null</c> for an empty batch (which still throws on a
    /// closed stream). Send at least stream-count batches to spread load.
    /// </summary>
    /// <exception cref="ArgumentNullException">The array or one record is null.</exception>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public long? IngestRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestProtoRecords(records);
    }

    /// <summary>Queues a Protocol Buffer batch asynchronously and returns its message ID, or null when empty.</summary>
    /// <param name="records">The encoded records.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native ingest. The batch may still be queued, so do not resend it.</param>
    /// <exception cref="ArgumentNullException">The array or one record is null; the returned task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<long?> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken = default)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(records);
            Databricks.Zerobus.Native.NativeInterop.ThrowIfNullRecord(records);
        }
        catch (ArgumentException error)
        {
            return Task.FromException<long?>(error);
        }
        return Inner.IngestProtoRecordsAsync(records, cancellationToken);
    }

    /// <summary>
    /// Closes the stream if it is still open and returns every record that was
    /// not acknowledged. Errors from that close are ignored.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// The call ran from an SDK callback
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public ReadOnlyMemory<byte>[] GetUnackedRecords() => Inner.GetUnackedRecords();

    /// <summary>Asynchronously closes the stream if needed and returns its unacknowledged records.</summary>
    /// <remarks>Errors from that close are ignored.</remarks>
    /// <param name="cancellationToken">Cancels the wait, not the close.</param>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the close continues.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default) =>
        Inner.GetUnackedRecordsAsync(cancellationToken);
}
