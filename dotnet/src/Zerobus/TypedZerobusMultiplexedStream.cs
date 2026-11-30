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
/// not acknowledged with <c>GetUnackedRecords()</c>, plus any batch whose ingest
/// call failed, and send it on a new stream. Every call returns the same
/// records, so send them once.
/// </para>
/// <para>
/// All methods are thread-safe. <see cref="Close"/> keeps the native stream,
/// so <c>GetUnackedRecords()</c> works after it (also after a failed Close);
/// <see cref="Dispose"/> closes the stream and frees it, after it waits for
/// pending async operations. A call made while or after Dispose runs throws
/// <see cref="ObjectDisposedException"/> at once, except <see cref="IsClosed"/>.
/// </para>
/// <para>
/// Every method except <see cref="IsClosed"/> also has an async form. From an
/// <see cref="IMultiplexedAckCallback"/>, use the async forms, and do not wait
/// on their tasks there: a blocking method, <see cref="Dispose"/> or
/// <see cref="DisposeAsync"/> called from a callback fails at once.
/// </para>
/// <para>
/// Async ingests have limits the sync ones do not. They have no back-pressure,
/// so limit how many are outstanding; one that waits for capacity longer than
/// 30 seconds fails. They can be queued in a different order than the calls.
/// An ack can arrive before the ingest's task completes. A failed async ingest
/// is not returned by <c>GetUnackedRecords()</c>, so keep each record until
/// its task succeeds.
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
    /// observed a sub-stream failure. True at once while Dispose runs, and true
    /// after it; never throws.
    /// </summary>
    public bool IsClosed() => _inner.IsClosed();

    /// <summary>
    /// Waits until the record or batch behind <paramref name="messageId"/> is
    /// acknowledged. A failure of another sub-stream does not fail this wait.
    /// For high throughput, prefer one <see cref="Flush"/> after an ingest loop.
    /// </summary>
    /// <exception cref="ZerobusException">Its sub-stream failed, or the wait exceeded the flush timeout.</exception>
    public void WaitForMessageId(long messageId) => _inner.WaitForMessageId(messageId);

    /// <inheritdoc cref="WaitForMessageId"/>
    public Task WaitForMessageIdAsync(long messageId) => _inner.WaitForMessageIdAsync(messageId);

    /// <summary>Waits until every record queued on every sub-stream is acknowledged.</summary>
    /// <exception cref="ZerobusException">
    /// The flush timed out, the stream is closed, or a sub-stream failed; check
    /// <see cref="IsClosed"/> to tell a failed stream from a timeout, and recover
    /// with <c>GetUnackedRecords()</c>.
    /// </exception>
    public void Flush() => _inner.Flush();

    /// <inheritdoc cref="Flush"/>
    public Task FlushAsync() => _inner.FlushAsync();

    /// <summary>
    /// Flushes and closes every sub-stream, after calls in progress. Always
    /// runs the native close, even if <see cref="IsClosed"/> is true. When it
    /// returns, all ack callbacks have run, unless its wait for them took longer
    /// than <see cref="StreamConfigurationOptions.CallbackMaxWaitTimeMs"/>
    /// (default 5 s; <see cref="StreamConfigurationOptions.CallbackWaitForever"/>
    /// waits without a limit). After the wait, queued callbacks are dropped and
    /// a running one can outlive the close. The stream stays valid for
    /// <c>GetUnackedRecords()</c> until it is disposed.
    /// </summary>
    /// <exception cref="ZerobusException">The flush or close failed; the stream is closed either way.</exception>
    public void Close() => _inner.Close();

    /// <summary>
    /// Like <see cref="Close"/>, on a background task. A task of another
    /// async call can still complete after this one.
    /// </summary>
    /// <exception cref="ZerobusException">The flush or close failed; the stream is closed either way.</exception>
    public Task CloseAsync() => _inner.CloseAsync();

    /// <summary>
    /// Closes the stream and frees it, after it waits for pending async calls.
    /// It waits for pending ack callbacks as <see cref="Close"/> does; with a
    /// pending async flush it can wait about twice the flush timeout (that
    /// flush, then the close's own). On a failed stream the close fails, and
    /// Dispose rethrows that error after it freed the handle. A repeated Dispose
    /// waits for the first one; a repeated Dispose from an ack callback does
    /// nothing.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// The close failed; the handle is freed anyway. Or the first Dispose was called from an
    /// ack callback; then nothing is closed or freed, and the stream must be disposed from
    /// another thread.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// Called on a thread that is inside a call on this stream. A headers provider must not
    /// call it at all (see <see cref="IHeadersProvider"/>): it runs on an SDK thread, so this
    /// check cannot see it.
    /// </exception>
    public void Dispose()
    {
        _inner.Dispose();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Like <see cref="Dispose"/>, without blocking the calling thread while it
    /// waits for pending async calls. From an ack callback it throws at the
    /// call, like Dispose, unless the stream is already disposed.
    /// </summary>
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
    public long IngestRecord(string record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestJsonRecord(record);
    }

    /// <summary>
    /// Like <see cref="IngestRecord(string)"/>, on a background task; the record
    /// is copied before the call returns. See the async-ingest limits on
    /// <see cref="TypedZerobusMultiplexedStream"/>.
    /// </summary>
    public Task<long> IngestRecordAsync(string record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestJsonRecordAsync(record);
    }

    /// <summary>
    /// Ingests a batch into one sub-stream and returns one message ID for the
    /// whole batch, or <c>null</c> for an empty batch (which still throws on a
    /// closed stream). Send at least stream-count batches to spread load.
    /// </summary>
    public long? IngestRecords(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestJsonRecords(records);
    }

    /// <inheritdoc cref="IngestRecords"/>
    public Task<long?> IngestRecordsAsync(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestJsonRecordsAsync(records);
    }

    /// <summary>
    /// Closes the stream if it is still open and returns every record that was
    /// not acknowledged. Errors from that close are ignored.
    /// </summary>
    public string[] GetUnackedRecords() =>
        ZerobusMultiplexedStream.DecodeJson(Inner.GetUnackedRecords());

    /// <inheritdoc cref="GetUnackedRecords"/>
    public Task<string[]> GetUnackedRecordsAsync() => Inner.GetUnackedJsonRecordsAsync();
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
    public long IngestRecord(byte[] record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestProtoRecord(record);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    public long IngestRecord(ReadOnlySpan<byte> record) => Inner.IngestProtoRecord(record);

    /// <summary>
    /// Like <see cref="IngestRecord(byte[])"/>, on a background task. The record
    /// is copied before the call returns, so the array can be reused. See the
    /// async-ingest limits on <see cref="TypedZerobusMultiplexedStream"/>.
    /// </summary>
    public Task<long> IngestRecordAsync(byte[] record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return Inner.IngestProtoRecordAsync(record);
    }

    /// <inheritdoc cref="JsonZerobusMultiplexedStream.IngestRecords"/>
    public long? IngestRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestProtoRecords(records);
    }

    /// <inheritdoc cref="JsonZerobusMultiplexedStream.IngestRecords"/>
    public Task<long?> IngestRecordsAsync(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return Inner.IngestProtoRecordsAsync(records);
    }

    /// <inheritdoc cref="JsonZerobusMultiplexedStream.GetUnackedRecords"/>
    public ReadOnlyMemory<byte>[] GetUnackedRecords() => Inner.GetUnackedRecords();

    /// <inheritdoc cref="JsonZerobusMultiplexedStream.GetUnackedRecords"/>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync() => Inner.GetUnackedRecordsAsync();
}
