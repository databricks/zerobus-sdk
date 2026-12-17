namespace Databricks.Zerobus;

/// <summary>
/// Receives acknowledgments for a multiplexed stream (Beta). Set it on
/// <see cref="MultiplexedStreamOptions.AckCallback"/>.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="OnAck"/> is called once per ingest call (one call for a whole
/// batch) with its message ID. Valid message IDs can be negative and are not
/// ordered; compare them for equality only. Calls are in order within one
/// sub-stream. Callbacks run on the SDK's shared runtime threads, and calls
/// from different sub-streams can run concurrently and in no global order: the
/// implementation must be thread-safe. <see cref="OnError"/> is called for each
/// pending record or batch of a sub-stream that fails; the same failure also
/// surfaces from <c>Flush()</c> and <c>Close()</c>.
/// </para>
/// <para>
/// When <c>Close()</c> or <c>Dispose()</c> returns, all ack callbacks have run,
/// unless the wait for them took longer than
/// <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/> (default 5 s;
/// <see cref="Timeout.InfiniteTimeSpan"/> waits without a limit). After the
/// wait, queued callbacks are dropped and a running one can outlive the close.
/// </para>
/// <para>
/// Call <c>Dispose()</c> on every stream that has a callback. The SDK holds the
/// callback strongly, so a callback that references its stream keeps an
/// undisposed stream alive, and its finalizer never runs. The SDK keeps the
/// callback until every sub-stream has released it, which can be after the
/// stream is disposed.
/// </para>
/// <para>
/// Keep callbacks short and move longer work to your own task: a slow or
/// blocking callback holds an SDK thread and can delay other stream work. A
/// blocking multiplexed method (<c>IngestRecord</c>, <c>IngestRecords</c>,
/// <c>WaitForMessageId</c>, <c>Flush</c>, <c>Close</c>,
/// <c>GetUnackedRecords</c>) or <c>Dispose()</c> called from a callback throws a
/// non-retryable <see cref="ZerobusException"/> at once, without closing the
/// stream; a <c>Dispose()</c> of a stream that is already disposed does
/// nothing. A synchronous stream create or blocking multiplexed call from an
/// ack callback or headers provider fails with a non-retryable FFI error unless
/// the managed ack callback guard rejects it first. Use the async forms instead,
/// and do not wait on their tasks in the callback; <c>DisposeAsync()</c> throws
/// the same error. Do not call other blocking <see cref="ZerobusSdk"/> or Zerobus
/// stream methods from a callback; hand that work to your own task. An exception
/// thrown by a callback is caught and logged with
/// <see cref="System.Diagnostics.Trace.TraceError(string)"/>.
/// </para>
/// </remarks>
public interface IMultiplexedAckCallback
{
    /// <summary>Called when the record or batch behind <paramref name="messageId"/> is acknowledged.</summary>
    void OnAck(long messageId);

    /// <summary>Called when the record or batch behind <paramref name="messageId"/> fails.</summary>
    void OnError(long messageId, string errorMessage);
}
