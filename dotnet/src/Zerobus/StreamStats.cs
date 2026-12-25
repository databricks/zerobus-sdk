namespace Databricks.Zerobus;

/// <summary>
/// (Beta) A snapshot of a stream's counters, returned by
/// <see cref="ZerobusStream.GetStats"/> and <see cref="TypedZerobusStream.GetStats"/>.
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

    /// <summary>Records accepted by ingest and not yet acknowledged, counted per record.</summary>
    public ulong RecordsInFlight { get; }

    /// <summary>
    /// Offset of the most recently acknowledged batch; <c>null</c> before the first
    /// acknowledgment. Never decreases.
    /// </summary>
    public long? LastAckedOffset { get; }

    /// <summary>Automatic recoveries that completed. Stream creation does not count.</summary>
    public ulong Reconnects { get; }

    /// <summary>
    /// The most recent error the stream recorded, kept after a successful recovery;
    /// <c>null</c> when there is none.
    /// </summary>
    public LastStreamError? LastError { get; }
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

    /// <summary>The error message. Use <see cref="ErrorCode"/> to tell errors apart; do not parse this text.</summary>
    public string Message { get; }

    /// <summary>Whether the error is retryable, as in <see cref="ZerobusException.IsRetryable"/>.</summary>
    public bool IsRetryable { get; }

    /// <summary>When the stream recorded the error.</summary>
    public DateTimeOffset Timestamp { get; }

    /// <summary>The kind of error, as in <see cref="ZerobusException.ErrorCode"/>.</summary>
    public ZerobusErrorCode ErrorCode { get; }

    /// <summary>The gRPC status code (0–16) of the error; <c>null</c> when the error has none.</summary>
    public int? GrpcCode { get; }
}
