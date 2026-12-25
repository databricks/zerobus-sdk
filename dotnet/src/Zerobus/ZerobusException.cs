namespace Databricks.Zerobus;

/// <summary>
/// Represents an error from the Zerobus SDK.
/// Errors are categorised as retryable (transient) or non-retryable (fatal).
/// </summary>
/// <remarks>
/// The SDK automatically recovers from retryable errors when
/// <see cref="StreamConfigurationOptions.Recovery"/> is enabled.
/// Non-retryable errors require manual intervention (e.g. fixing permissions or schema).
/// </remarks>
public sealed class ZerobusException : Exception
{
    /// <summary>
    /// Initialises a new <see cref="ZerobusException"/>.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="isRetryable">Whether this error is transient and may succeed on retry.</param>
    public ZerobusException(string message, bool isRetryable)
        : this(message, isRetryable, ZerobusErrorCode.Unknown, null)
    {
    }

    internal ZerobusException(string message, bool isRetryable, ZerobusErrorCode errorCode, int? grpcCode)
        : this(message, isRetryable, errorCode, grpcCode, innerException: null)
    {
    }

    private ZerobusException(string message, bool isRetryable, ZerobusErrorCode errorCode, int? grpcCode, Exception? innerException)
        : base(FormatMessage(message, isRetryable), innerException)
    {
        IsRetryable = isRetryable;
        RawMessage = message;
        ErrorCode = errorCode;
        // The native side reports -1 for no status.
        GrpcCode = grpcCode >= 0 ? grpcCode : null;
    }

    /// <summary>
    /// Creates an exception with an optional <paramref name="cause"/>. A factory, not a constructor:
    /// a fourth <c>Exception</c> parameter would make <c>null</c> arguments ambiguous with the existing constructor.
    /// </summary>
    internal static ZerobusException WithCause(string message, bool isRetryable, ZerobusErrorCode errorCode, Exception? cause = null) =>
        new(message, isRetryable, errorCode, grpcCode: null, cause);

    /// <summary>
    /// The kind of error. Exceptions created with the public constructor use
    /// <see cref="ZerobusErrorCode.Unknown"/>.
    /// </summary>
    public ZerobusErrorCode ErrorCode { get; }

    /// <summary>
    /// The gRPC status code (0–16), set only for <see cref="ZerobusErrorCode.CreateStream"/>
    /// and <see cref="ZerobusErrorCode.StreamClosed"/> errors; <c>null</c> otherwise.
    /// 0 (OK) means the server ended the stream without an error status; such
    /// an error is retryable. Exceptions created with the public constructor use <c>null</c>.
    /// </summary>
    public int? GrpcCode { get; }

    /// <summary>
    /// Whether this error is transient and the operation may succeed if retried.
    /// When <see cref="StreamConfigurationOptions.Recovery"/> is enabled the SDK
    /// handles retryable errors automatically.
    /// </summary>
    public bool IsRetryable { get; }

    /// <summary>
    /// The raw error message, without the retryable prefix.
    /// </summary>
    public string RawMessage { get; }

    private static string FormatMessage(string message, bool isRetryable)
        => isRetryable
            ? $"ZerobusException (retryable): {message}"
            : $"ZerobusException: {message}";
}
