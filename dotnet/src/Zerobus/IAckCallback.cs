namespace Databricks.Zerobus;

/// <summary>
/// Receives acknowledgments and errors for a stream without polling.
/// Set it on <see cref="StreamConfigurationOptions.AckCallback"/>.
/// </summary>
/// <remarks>
/// <para>
/// Beta: this API may change in a minor release before it is stable.
/// </para>
/// <para>
/// The SDK calls these methods on one of its runtime threads, in offset order per stream, one
/// call at a time per stream. A recreated stream starts its offsets again at zero. On a stream
/// failure, <see cref="OnError"/> runs for each pending record.
/// <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/> replays those records, so an error
/// does not always mean that the record was lost. Keep the
/// callbacks short. A slow callback delays later callbacks of that stream.
/// One instance that serves more than one stream, as with a reused options object or a
/// recreated stream, can be called by those streams at the same time, so it must be thread-safe.
/// </para>
/// <para>
/// A callback that references its stream keeps the stream alive until you dispose it. Always
/// dispose the stream.
/// </para>
/// <para>
/// Do not call back into the owning stream from a callback, and do not wait for anything that
/// the thread closing or disposing the stream holds: dispose and the finalizer wait for a running
/// callback, so either can block them. A running callback can still run after close returns.
/// </para>
/// <para>
/// An exception thrown by a callback is caught by the SDK, reported through the configured SDK
/// logger when set, or through <see cref="System.Diagnostics.Trace"/> as a fallback, then dropped.
/// Later callbacks still run.
/// </para>
/// <para>
/// Known limit: disposing a failed (closed) stream, or recreating from it, frees it without
/// closing it.
/// Queued <see cref="OnAck"/> and <see cref="OnError"/> calls can both be lost. Check the flush or
/// ingest result as well.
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
    /// Called when the SDK reports an error for an offset. A stream failure reports each
    /// pending record; a recreated stream can replay that record with a new offset.
    /// </summary>
    /// <param name="offset">The offset the error applies to.</param>
    /// <param name="message">The error text from the SDK core, as reported.</param>
    void OnError(long offset, string message);
}
