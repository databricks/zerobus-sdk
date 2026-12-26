namespace Databricks.Zerobus;

/// <summary>
/// (Beta) A snapshot of a stream's counters, returned by
/// <see cref="ZerobusStream.GetStats"/>, <see cref="TypedZerobusStream.GetStats"/> and
/// <see cref="ZerobusArrowStream.GetStats"/>.
/// </summary>
/// <remarks>
/// Each field is read separately, so a snapshot taken during ingest or
/// acknowledgment can mix values from slightly different moments. This API is
/// Beta and can change in a minor release.
/// </remarks>
public sealed class StreamStats
{
    internal StreamStats(ulong recordsInFlight, long? lastAckedOffset, ulong reconnects, LastStreamError? lastError)
    {
        RecordsInFlight = recordsInFlight;
        LastAckedOffset = lastAckedOffset;
        Reconnects = reconnects;
        LastError = lastError;
    }

    /// <summary>
    /// Records accepted by ingest and not yet acknowledged. It counts records, not batches, and
    /// counting starts when a batch is admitted, not when it reaches the wire. For an Arrow
    /// stream it counts rows; a partially acknowledged Arrow batch counts only its
    /// unacknowledged rows.
    /// </summary>
    public ulong RecordsInFlight { get; }

    /// <summary>
    /// Offset of the most recent batch the server fully acknowledged; <c>null</c> before the
    /// first acknowledgment. Never decreases. Uses the offsets the ingest methods return and
    /// <see cref="TypedZerobusStream.WaitForOffset(long)"/> takes.
    /// </summary>
    public long? LastAckedOffset { get; }

    /// <summary>Automatic recoveries that completed. Stream creation does not count.</summary>
    public ulong Reconnects { get; }

    /// <summary>
    /// The most recent error the stream recorded, kept after a successful recovery;
    /// <c>null</c> when there is none. After a terminal failure it keeps the terminal
    /// cause.
    /// </summary>
    public LastStreamError? LastError { get; }

    /// <inheritdoc/>
    public override string ToString() =>
        $"StreamStats {{ RecordsInFlight = {RecordsInFlight}, LastAckedOffset = {LastAckedOffset?.ToString() ?? "null"}, Reconnects = {Reconnects}, LastError = {(LastError is null ? "null" : LastError.ToString())} }}";
}

/// <summary>
/// (Beta) The most recent error a stream recorded. See <see cref="StreamStats.LastError"/>.
/// </summary>
public sealed class LastStreamError
{
    internal LastStreamError(string message, bool isRetryable, DateTimeOffset timestamp, ZerobusErrorCode errorCode, int? grpcCode)
    {
        Message = message;
        IsRetryable = isRetryable;
        Timestamp = timestamp;
        ErrorCode = errorCode;
        GrpcCode = grpcCode;
    }

    /// <summary>
    /// The stored error's message, in the same raw form as
    /// <see cref="ZerobusException.RawMessage"/> (no retryable prefix). It can differ from
    /// the message the failing call threw; see <see cref="ErrorCode"/>. Use
    /// <see cref="ErrorCode"/> to tell errors apart; do not parse this text.
    /// </summary>
    public string Message { get; }

    /// <summary>Whether the error is retryable, as in <see cref="ZerobusException.IsRetryable"/>.</summary>
    public bool IsRetryable { get; }

    /// <summary>When the stream recorded the error.</summary>
    public DateTimeOffset Timestamp { get; }

    /// <summary>
    /// The kind of error, as in <see cref="ZerobusException.ErrorCode"/>. This is the
    /// stored error. It can differ from the code the failing call threw. For example,
    /// when a server InvalidArgument status ends the stream, <see cref="TypedZerobusStream.Flush"/>
    /// throws with <see cref="ZerobusErrorCode.InvalidArgument"/> and no gRPC code, while
    /// this property is <see cref="ZerobusErrorCode.StreamClosed"/> and <see cref="GrpcCode"/>
    /// is 3.
    /// </summary>
    public ZerobusErrorCode ErrorCode { get; }

    /// <summary>
    /// The gRPC status code (0–16) of the stored error; <c>null</c> when the error has
    /// none. This is the stored error. It can differ from the code the failing call
    /// threw; see <see cref="ErrorCode"/>.
    /// </summary>
    public int? GrpcCode { get; }

    /// <inheritdoc/>
    public override string ToString() =>
        $"LastStreamError {{ ErrorCode = {ErrorCode}, GrpcCode = {GrpcCode?.ToString() ?? "null"}, IsRetryable = {IsRetryable}, Timestamp = {Timestamp.ToString("O")}, Message = {Message} }}";
}
