namespace Databricks.Zerobus;

/// <summary>
/// Receives acknowledgments and errors for a multiplexed stream (Beta). Set it on
/// <see cref="MultiplexedStreamOptions.AckCallback"/>. Ingest in a loop, then call
/// <see cref="TypedZerobusMultiplexedStream.Flush"/>.
/// </summary>
/// <remarks>
/// <para>
/// IDs identify one ingest submission, including a whole batch. They are opaque, can be
/// negative, and are not ordered. Compare them only for equality. IDs are unique only within
/// one multiplexed stream: two streams can report the same ID. Share one callback across
/// streams only to count totals; to match IDs to submissions, use one instance per stream.
/// Callbacks from different
/// sub-streams can run concurrently and in no global order, but are ordered within a sub-stream.
/// The callback must be thread-safe, including when shared by streams. When a sub-stream fails,
/// <see cref="OnError"/> reports each pending submission on the failed sub-stream.
/// Check ingest, flush and close errors too.
/// </para>
/// <para>
/// An ack or error can run before <c>IngestRecord</c> or <c>IngestRecords</c> returns the
/// message ID, or before the task of an async ingest completes. Do not assume the ID is already
/// stored. If you store the ID after the call and remove it in <c>OnAck</c>, an ack that ran
/// first leaves the entry in place forever. Handle an ack for an ID you have not stored yet.
/// </para>
/// <para>
/// Callbacks run on shared SDK runtime threads. Keep them short and hand slow work to your own
/// queue. A slow callback delays later callbacks and can delay other stream work. Queued
/// callbacks are not bounded by <see cref="StreamConfigurationOptions.MaxInflightRequests"/>.
/// Close waits for callbacks up to <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/>.
/// If all runtime threads are busy, the timer itself can be delayed. A running callback can
/// outlive close. The free of the native handle, by dispose or the finalizer, waits for a
/// running callback, so a slow callback can block it; queued callbacks may be dropped.
/// A concurrent Dispose waits for the first disposal, including that free. The SDK keeps the callback
/// alive until the native callback owner releases it, even after create fails or disposal
/// returns. A callback that references its stream keeps the stream alive. Always dispose the
/// stream.
/// </para>
/// <para>
/// From an ack callback, use async multiplexed methods or async stream creates, and do not
/// wait for their tasks; they may need the callback to return first. From a mux headers
/// provider, a mux ack callback or an <see cref="IAckCallback"/> method, the SDK rejects
/// <c>IngestRecord</c>, <c>IngestRecords</c>, <c>WaitForMessageId</c>, <c>Flush</c>,
/// <c>Close</c>, <c>GetUnackedRecords</c>, <c>Dispose</c>, <c>DisposeAsync</c>, synchronous
/// stream creates and synchronous <c>RecreateStream</c> with non-retryable
/// <see cref="ZerobusErrorCode.BlockingInAckCallback"/>, before it takes a lock.
/// A rejected disposal leaves the stream open, so dispose the stream later from another thread.
/// <c>IsClosed</c> is allowed from callbacks: it never waits for a lock or a close. Other
/// SDK calls can wait for locks or callbacks, so hand them to another thread. Do not wait
/// for a resource held by a thread that closes or disposes the stream.
/// </para>
/// <para>
/// The SDK catches callback exceptions and reports them through the configured SDK logger, or
/// <see cref="System.Diagnostics.Trace"/> as a fallback. Later callbacks can still run.
/// </para>
/// </remarks>
public interface IMultiplexedAckCallback
{
    /// <summary>Called when the record or batch for <paramref name="messageId"/> is acknowledged.</summary>
    /// <param name="messageId">The opaque message ID.</param>
    void OnAck(long messageId);

    /// <summary>
    /// Called when the SDK reports an error for the record or batch behind <paramref name="messageId"/>.
    /// The record may already be stored. After a sub-stream failure, these are the records that
    /// <c>GetUnackedRecords()</c> returns: resend them once, from there, not from this callback.
    /// </summary>
    /// <param name="messageId">The opaque message ID.</param>
    /// <param name="message">The error text from the SDK core.</param>
    void OnError(long messageId, string message);
}
