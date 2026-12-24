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
/// The SDK calls these methods on one of its runtime threads, in offset order, one call at a
/// time per stream. Keep them short. A slow callback delays the later callbacks of that stream.
/// A stream and the streams recreated from it share the callback and can call it at the same
/// time, so it must be thread-safe.
/// </para>
/// <para>
/// Do not call back into the owning stream from a callback, and do not wait for anything that
/// the thread closing or disposing the stream holds: close, dispose, and the finalizer wait for
/// a running callback, so either can block them.
/// </para>
/// <para>
/// An exception thrown by a callback is caught by the SDK, reported through
/// <see cref="System.Diagnostics.Trace"/> as an error, and dropped. Later callbacks still run.
/// </para>
/// <para>
/// Known limit: when a stream closes after a failure, some <see cref="OnError"/> calls can be lost.
/// Do not rely on <see cref="OnError"/> alone to find every failed record. Check the flush or
/// ingest result as well.
/// </para>
/// </remarks>
public interface IAckCallback
{
    /// <summary>
    /// Called once per acknowledged ingest submission. Offsets arrive in order, and an
    /// offset covers every earlier one.
    /// </summary>
    /// <param name="offset">The acknowledged offset.</param>
    void OnAck(long offset);

    /// <summary>
    /// Called when the SDK reports an error for an offset.
    /// </summary>
    /// <param name="offset">The offset the error applies to.</param>
    /// <param name="message">The error text from the SDK core, as reported.</param>
    void OnError(long offset, string message);
}
