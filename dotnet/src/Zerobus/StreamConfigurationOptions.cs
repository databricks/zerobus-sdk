namespace Databricks.Zerobus;

/// <summary>
/// Configuration options for creating a Zerobus stream.
/// Durations must be non-negative whole milliseconds.
/// Start with <see cref="Default"/> and override only the fields you need.
/// </summary>
/// <example>
/// <code>
/// var options = StreamConfigurationOptions.Default with
/// {
///     MaxInflightRequests = 50_000,
///     MaxIngestPayloadBytes = 4 * 1024 * 1024,
///     RecoveryRetries = 8,
/// };
/// </code>
/// </example>
public sealed record StreamConfigurationOptions
{
    /// <summary>
    /// Maximum number of requests that can be in-flight (pending acknowledgment) at once.
    /// <c>null</c> uses the SDK default.
    /// Use a value from 1 to 2,147,483,647. Default: 1,000,000.
    /// </summary>
    public ulong? MaxInflightRequests { get; init; }

    /// <summary>
    /// Maximum total encoded bytes in one record or batch. Counts UTF-8 bytes for JSON
    /// and the supplied binary bytes for protobuf and pre-encoded Avro. Applies to
    /// multiplexed streams too. Arrow Flight uses separate options.
    /// </summary>
    /// <remarks>
    /// Use a positive value that fits in a native unsigned integer. <c>null</c> uses
    /// the native default of 10,420,224 bytes (10 MiB minus 64 KiB for overhead).
    /// Raising the limit does not raise the server's 10 MiB request limit.
    /// An oversized call queues no records and throws a non-retryable
    /// <see cref="ZerobusException"/> with <see cref="ZerobusErrorCode.InvalidArgument"/>.
    /// </remarks>
    public ulong? MaxIngestPayloadBytes { get; init; }

    /// <summary>
    /// Enable automatic stream recovery on retryable failures.
    /// Default: true.
    /// </summary>
    public bool Recovery { get; init; } = true;

    /// <summary>
    /// Timeout for each recovery attempt.
    /// <c>null</c> uses the SDK default.
    /// Default: 15 seconds.
    /// </summary>
    public TimeSpan? RecoveryTimeout { get; init; }

    /// <summary>Backwards-compatible millisecond view of <see cref="RecoveryTimeout"/>.</summary>
    [Obsolete("Use RecoveryTimeout instead. This property will be removed in 2.0.0.", DiagnosticId = "ZB0002")]
    public ulong? RecoveryTimeoutMs
    {
        get => RecoveryTimeout is TimeSpan value ? TimeoutConverter.ToMilliseconds(value, nameof(RecoveryTimeout)) : null;
        init => RecoveryTimeout = TimeoutConverter.FromMilliseconds(value);
    }

    /// <summary>
    /// Base delay between stream creation and recovery retries. Each wait is this
    /// value plus random jitter of up to the same amount, so it lies between this value and twice
    /// this value. A longer server RetryInfo delay, or a token endpoint's <c>Retry-After</c> after
    /// a 408 or 429 (honored up to 60 s), takes the place of this value in both, so a 60 s delay
    /// waits 60 to 120 s. A value of 0 retries immediately unless the server sends such a delay.
    /// <c>null</c> uses the SDK default.
    /// Default: 2 seconds.
    /// </summary>
    public TimeSpan? RecoveryBackoff { get; init; }

    /// <summary>Backwards-compatible millisecond view of <see cref="RecoveryBackoff"/>.</summary>
    [Obsolete("Use RecoveryBackoff instead. This property will be removed in 2.0.0.", DiagnosticId = "ZB0002")]
    public ulong? RecoveryBackoffMs
    {
        get => RecoveryBackoff is TimeSpan value ? TimeoutConverter.ToMilliseconds(value, nameof(RecoveryBackoff)) : null;
        init => RecoveryBackoff = TimeoutConverter.FromMilliseconds(value);
    }

    /// <summary>
    /// Maximum number of recovery retry attempts.
    /// <c>null</c> uses the SDK default.
    /// Default: 4.
    /// </summary>
    public uint? RecoveryRetries { get; init; }

    /// <summary>
    /// Server acknowledgment timeout.
    /// <c>null</c> uses the SDK default.
    /// Default: 60 seconds.
    /// </summary>
    public TimeSpan? ServerLackOfAckTimeout { get; init; }

    /// <summary>Backwards-compatible millisecond view of <see cref="ServerLackOfAckTimeout"/>.</summary>
    [Obsolete("Use ServerLackOfAckTimeout instead. This property will be removed in 2.0.0.", DiagnosticId = "ZB0002")]
    public ulong? ServerLackOfAckTimeoutMs
    {
        get => ServerLackOfAckTimeout is TimeSpan value ? TimeoutConverter.ToMilliseconds(value, nameof(ServerLackOfAckTimeout)) : null;
        init => ServerLackOfAckTimeout = TimeoutConverter.FromMilliseconds(value);
    }

    /// <summary>
    /// Flush operation timeout.
    /// <c>null</c> uses the SDK default.
    /// Default: 5 minutes.
    /// </summary>
    public TimeSpan? FlushTimeout { get; init; }

    /// <summary>Backwards-compatible millisecond view of <see cref="FlushTimeout"/>.</summary>
    [Obsolete("Use FlushTimeout instead. This property will be removed in 2.0.0.", DiagnosticId = "ZB0002")]
    public ulong? FlushTimeoutMs
    {
        get => FlushTimeout is TimeSpan value ? TimeoutConverter.ToMilliseconds(value, nameof(FlushTimeout)) : null;
        init => FlushTimeout = TimeoutConverter.FromMilliseconds(value);
    }

    /// <summary>
    /// Type of record to ingest (Proto, Json, Avro, or Unspecified).
    /// Typed factories such as <see cref="ZerobusSdk.CreateJsonStream(string, string, string, StreamConfigurationOptions?)"/>,
    /// <see cref="ZerobusSdk.CreateProtoStream(string, byte[], string, string, StreamConfigurationOptions?)"/>,
    /// and <see cref="ZerobusSdk.CreateAvroStream(Databricks.Zerobus.TableProperties, Databricks.Zerobus.StreamAuth, StreamConfigurationOptions?)"/>
    /// set this automatically.
    /// Default: <see cref="Zerobus.RecordType.Proto"/>.
    /// </summary>
    public RecordType RecordType { get; init; } = RecordType.Proto;

    /// <summary>
    /// Maximum time to wait during graceful stream close
    /// when the server sends a CloseStreamSignal.
    /// <list type="bullet">
    ///   <item><c>null</c> — Wait for the full server-specified duration (most graceful, default).</item>
    ///   <item><c>0</c> — Immediate recovery, close stream right away.</item>
    ///   <item>A positive value — Wait up to <c>min(value, serverDuration)</c>.</item>
    /// </list>
    /// Default: null.
    /// </summary>
    public TimeSpan? StreamPausedMaxWaitTime { get; init; }

    /// <summary>Backwards-compatible millisecond view of <see cref="StreamPausedMaxWaitTime"/>.</summary>
    [Obsolete("Use StreamPausedMaxWaitTime instead. This property will be removed in 2.0.0.", DiagnosticId = "ZB0002")]
    public ulong? StreamPausedMaxWaitTimeMs
    {
        get => StreamPausedMaxWaitTime is TimeSpan value ? TimeoutConverter.ToMilliseconds(value, nameof(StreamPausedMaxWaitTime)) : null;
        init => StreamPausedMaxWaitTime = TimeoutConverter.FromMilliseconds(value);
    }

    /// <summary>
    /// Receives acknowledgments and errors for ingested records in the background (Beta).
    /// <c>null</c> means no callback; use <c>Flush()</c> or <c>WaitForOffset()</c>.
    /// See <see cref="IAckCallback"/> for when and where it is called. After a
    /// stream failure, callbacks can still run after <c>Close()</c> returns, until
    /// <c>Dispose()</c>, and some <c>OnError</c> calls may not arrive. Call
    /// <c>Dispose()</c> on every stream that has a callback.
    /// Default: null.
    /// </summary>
    public IAckCallback? AckCallback { get; init; }

    private TimeSpan? _callbackMaxWaitTime;

    /// <summary>
    /// Maximum time <c>Close()</c> and <c>Dispose()</c> wait for pending callbacks (Beta).
    /// <c>null</c> uses the 5-second default, <see cref="Timeout.InfiniteTimeSpan"/>
    /// waits without a limit, and <see cref="TimeSpan.Zero"/> drops them at once.
    /// Positive values round up to whole milliseconds. Other negative values are invalid.
    /// When <c>Close()</c> returns, all callbacks have run, unless its wait for
    /// them took longer than this.
    /// Has no effect without an <see cref="AckCallback"/> or a
    /// <see cref="MultiplexedStreamOptions.AckCallback"/>.
    /// Default: null.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">The value is negative and not infinite.</exception>
    public TimeSpan? CallbackMaxWaitTime
    {
        get => _callbackMaxWaitTime;
        init
        {
            if (value is { } wait && wait < TimeSpan.Zero && wait != Timeout.InfiniteTimeSpan)
                throw new ArgumentOutOfRangeException(nameof(CallbackMaxWaitTime), value,
                    "The wait must be non-negative or Timeout.InfiniteTimeSpan.");
            _callbackMaxWaitTime = value;
        }
    }

    /// <summary>
    /// Returns the default configuration options.
    /// This is the idiomatic starting point — use C# record <c>with</c> expressions to override.
    /// </summary>
    public static StreamConfigurationOptions Default => new()
    {
        MaxInflightRequests = 1_000_000,
        RecoveryTimeout = TimeSpan.FromMilliseconds(15_000),
        RecoveryBackoff = TimeSpan.FromMilliseconds(2_000),
        RecoveryRetries = 4,
        ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(60_000),
        FlushTimeout = TimeSpan.FromMilliseconds(300_000),
    };
}
