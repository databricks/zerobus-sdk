namespace Databricks.Zerobus;

/// <summary>
/// Options for a multiplexed stream (Beta): the ordinary stream options, applied
/// to every sub-stream, and the mux ack callback.
/// </summary>
/// <remarks>
/// <c>Options.MaxInflightRequests</c> is a budget for the whole stream: each
/// sub-stream gets <c>MaxInflightRequests / streamCount</c>, so it must be at
/// least the stream count. <c>Options.AckCallback</c> must stay null: it takes
/// offsets of an ordinary stream; set <see cref="AckCallback"/> instead.
/// </remarks>
public sealed record MultiplexedStreamOptions
{
    /// <summary>The stream options for every sub-stream. <c>null</c> keeps the defaults.</summary>
    public StreamConfigurationOptions? Options { get; init; }

    /// <summary>
    /// A callback shared by every sub-stream, receiving message IDs. <c>null</c>
    /// means no callback. See <see cref="IMultiplexedAckCallback"/>.
    /// </summary>
    public IMultiplexedAckCallback? AckCallback { get; init; }
}
