namespace Databricks.Zerobus;

/// <summary>
/// Receives acknowledgments and errors for a stream without polling.
/// Set it on <see cref="StreamConfigurationOptions.AckCallback"/>. Call
/// <see cref="TypedZerobusStream.Flush()"/> after ingesting records.
/// </summary>
/// <remarks>
/// <para>
/// Beta: this API may change in a minor release before it is stable.
/// </para>
/// <para>
/// The SDK calls these methods on one of its runtime threads, in offset order per stream, one
/// call at a time per stream. A recreated stream starts its offsets again at zero, and callbacks
/// of the source stream can still run after
/// <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/> returns, so an offset alone does not
/// say which stream it belongs to. Call <see cref="TypedZerobusStream.Flush()"/> or
/// <see cref="TypedZerobusStream.WaitForOffset(long)"/> on the replacement to confirm its records.
/// On a stream failure, <see cref="OnError"/> runs for each pending ingest submission; one
/// batch is one submission. <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/> replays
/// those records, so an error does not always mean that the records were lost. Keep the
/// callbacks short. A slow callback delays later callbacks of that stream. The threads are shared
/// by every stream in the process, so a slow callback also delays other streams' sends, acks,
/// <c>Flush</c> and <c>Close</c>. When all threads are busy, it can also stop the
/// <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/> timer from firing. Acks queue
/// behind a slow callback without a bound, and
/// <see cref="StreamConfigurationOptions.MaxInflightRequests"/> does not limit them, so memory
/// grows while ingest outpaces the callback. Hand slow work to your own queue, such as a
/// <c>Channel&lt;long&gt;</c>.
/// One instance that serves more than one stream, as with a reused options object or a
/// recreated stream, can be called by those streams at the same time, so it must be thread-safe.
/// </para>
/// <para>
/// The SDK keeps the callback alive until the stream is disposed. With
/// <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/>, it keeps the callback alive until
/// the last stream that shares it is disposed. A callback that references its stream keeps the
/// stream alive until you dispose it. Always dispose the stream.
/// </para>
/// <para>
/// Do not call any SDK method from a callback, on any stream, async methods and
/// <c>DisposeAsync</c> included: an async call can still wait on the calling thread for that
/// stream's lock. Hand that work to another thread, for example with <c>Task.Run</c>. Two
/// callbacks that dispose each other's streams can deadlock. Do not wait for
/// anything that the thread closing or disposing the stream holds: the free of the last native
/// handle that shares the callback, by dispose or the finalizer, waits for a running callback,
/// so the callback can block it. A running callback can still run after close returns.
/// <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/> waits for a close that is still
/// running, but after that it does not wait for a running callback of the source stream. The
/// recreated stream shares the callback, so the source's disposal can return before a running
/// callback does; the free of the last of the two streams waits for it.
/// </para>
/// <para>
/// An exception thrown by a callback is caught by the SDK, reported through the configured SDK
/// logger when set, or through <see cref="System.Diagnostics.Trace"/> as a fallback, then dropped.
/// Later callbacks still run.
/// </para>
/// <para>
/// Known limit: a close on a failed (closed) stream does not run queued callbacks, so disposing
/// it, with or without an earlier <c>Close()</c>, or recreating from it can drop queued
/// <see cref="OnAck"/> and <see cref="OnError"/> calls. Disposing after any finished close frees
/// the stream without another close. Check the flush or ingest result.
/// </para>
/// </remarks>
public interface IAckCallback
{
    /// <summary>
    /// Called once per acknowledged ingest submission. Offsets arrive in order within one
    /// stream, and an offset covers every earlier offset in that stream.
    /// </summary>
    /// <param name="offset">The acknowledged offset.</param>
    void OnAck(long offset);

    /// <summary>
    /// Called when the SDK reports an error for an offset. A stream failure reports each pending
    /// ingest submission; one batch is one submission. A recreated stream can replay its records
    /// with an offset in the new stream.
    /// </summary>
    /// <param name="offset">The offset the error applies to.</param>
    /// <param name="message">The error text from the SDK core, as reported.</param>
    void OnError(long offset, string message);
}
