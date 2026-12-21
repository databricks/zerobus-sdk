namespace Databricks.Zerobus;

/// <summary>
/// Configuration options for creating a Zerobus stream.
/// Start with <see cref="Default"/> and override only the fields you need.
/// </summary>
/// <example>
/// <code>
/// var options = StreamConfigurationOptions.Default with
/// {
///     MaxInflightRequests = 50_000,
///     RecoveryRetries = 8,
/// };
/// </code>
/// </example>
public sealed record StreamConfigurationOptions
{
    /// <summary>
    /// Maximum number of requests that can be in-flight (pending acknowledgment) at once.
    /// <c>null</c> uses the SDK default.
    /// Default: 1,000,000. On a 32-bit process, values above 4,294,967,295 are rejected
    /// when creating a stream.
    /// </summary>
    public ulong? MaxInflightRequests { get; init; }

    /// <summary>
    /// Enable automatic stream recovery on retryable failures.
    /// Default: true.
    /// </summary>
    public bool Recovery { get; init; } = true;

    /// <summary>
    /// Timeout for each stream creation or recovery attempt. <c>null</c> uses the native
    /// default of 15 seconds. <see cref="TimeSpan.Zero"/> gives the attempt no time to wait.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected when creating a stream.
    /// </summary>
    public TimeSpan? RecoveryTimeout { get; init; }

    /// <summary>
    /// Base delay between stream creation and recovery retries. Each wait is this
    /// value plus random jitter of up to the same amount, so it lies between this value and twice
    /// this value. A longer server RetryInfo delay, or a token endpoint's <c>Retry-After</c> after
    /// a 408 or 429 (honored up to 60 s), takes the place of this value in both, so a 60 s delay
    /// waits 60 to 120 s. <see cref="TimeSpan.Zero"/> retries immediately unless the server
    /// sends such a delay. <c>null</c> uses the native default of 2 seconds.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected when creating a stream.
    /// </summary>
    public TimeSpan? RecoveryBackoff { get; init; }

    /// <summary>
    /// Maximum number of recovery retry attempts.
    /// <c>null</c> uses the SDK default.
    /// Default: 4.
    /// </summary>
    public uint? RecoveryRetries { get; init; }

    /// <summary>
    /// Server acknowledgment timeout. <c>null</c> uses the native default of 60 seconds.
    /// <see cref="TimeSpan.Zero"/> gives the server no time to respond before a timeout
    /// when records are pending. Values are truncated to whole milliseconds; a positive value
    /// below 1 ms becomes zero. Negative values are rejected when creating a stream.
    /// </summary>
    public TimeSpan? ServerLackOfAckTimeout { get; init; }

    /// <summary>
    /// Flush operation timeout. <c>null</c> uses the native default of 5 minutes.
    /// <see cref="TimeSpan.Zero"/> gives flush no time to wait for pending acknowledgments.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected when creating a stream.
    /// </summary>
    public TimeSpan? FlushTimeout { get; init; }

    /// <summary>
    /// Type of record to ingest (Proto, Json, or Unspecified).
    /// Typed factories such as <see cref="ZerobusSdk.CreateJsonStream(string, StreamAuth, StreamConfigurationOptions?)"/>
    /// and <see cref="ZerobusSdk.CreateProtoStream(string, byte[], StreamAuth, StreamConfigurationOptions?)"/>
    /// set this automatically.
    /// Default: <see cref="Zerobus.RecordType.Proto"/>.
    /// </summary>
    public RecordType RecordType { get; init; } = RecordType.Proto;

    /// <summary>
    /// Maximum time to wait during graceful stream close when the server sends a
    /// CloseStreamSignal. <c>null</c> waits for the full server-specified duration (the native
    /// default). <see cref="TimeSpan.Zero"/> skips the acknowledgment wait and starts recovery;
    /// final acknowledgments are still drained. A positive value limits the wait to the shorter
    /// of this value and the server duration. Values are truncated to whole milliseconds;
    /// a positive value below 1 ms becomes zero. Negative values are rejected when creating a stream.
    /// </summary>
    public TimeSpan? StreamPausedMaxWaitTime { get; init; }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="RecoveryTimeout"/>. Reads and sets
    /// <see cref="RecoveryTimeout"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The value is above 922,337,203,685,477, the milliseconds in <see cref="TimeSpan.MaxValue"/>.
    /// </exception>
    [Obsolete("Use RecoveryTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ulong? RecoveryTimeoutMs
    {
        get => ToMilliseconds(RecoveryTimeout);
        init => RecoveryTimeout = FromMilliseconds(value, nameof(RecoveryTimeoutMs));
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="RecoveryBackoff"/>. Reads and sets
    /// <see cref="RecoveryBackoff"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The value is above 922,337,203,685,477, the milliseconds in <see cref="TimeSpan.MaxValue"/>.
    /// </exception>
    [Obsolete("Use RecoveryBackoff. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ulong? RecoveryBackoffMs
    {
        get => ToMilliseconds(RecoveryBackoff);
        init => RecoveryBackoff = FromMilliseconds(value, nameof(RecoveryBackoffMs));
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="ServerLackOfAckTimeout"/>. Reads and sets
    /// <see cref="ServerLackOfAckTimeout"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The value is above 922,337,203,685,477, the milliseconds in <see cref="TimeSpan.MaxValue"/>.
    /// </exception>
    [Obsolete("Use ServerLackOfAckTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ulong? ServerLackOfAckTimeoutMs
    {
        get => ToMilliseconds(ServerLackOfAckTimeout);
        init => ServerLackOfAckTimeout = FromMilliseconds(value, nameof(ServerLackOfAckTimeoutMs));
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="FlushTimeout"/>. Reads and sets
    /// <see cref="FlushTimeout"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The value is above 922,337,203,685,477, the milliseconds in <see cref="TimeSpan.MaxValue"/>.
    /// </exception>
    [Obsolete("Use FlushTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ulong? FlushTimeoutMs
    {
        get => ToMilliseconds(FlushTimeout);
        init => FlushTimeout = FromMilliseconds(value, nameof(FlushTimeoutMs));
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="StreamPausedMaxWaitTime"/>. Reads and sets
    /// <see cref="StreamPausedMaxWaitTime"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The value is above 922,337,203,685,477, the milliseconds in <see cref="TimeSpan.MaxValue"/>.
    /// </exception>
    [Obsolete("Use StreamPausedMaxWaitTime. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ulong? StreamPausedMaxWaitTimeMs
    {
        get => ToMilliseconds(StreamPausedMaxWaitTime);
        init => StreamPausedMaxWaitTime = FromMilliseconds(value, nameof(StreamPausedMaxWaitTimeMs));
    }

    /// <summary>
    /// Returns the default configuration options.
    /// This is the idiomatic starting point — use C# record <c>with</c> expressions to override.
    /// </summary>
    public static StreamConfigurationOptions Default => new()
    {
        MaxInflightRequests = 1_000_000,
        RecoveryTimeout = TimeSpan.FromSeconds(15),
        RecoveryBackoff = TimeSpan.FromSeconds(2),
        RecoveryRetries = 4,
        ServerLackOfAckTimeout = TimeSpan.FromSeconds(60),
        FlushTimeout = TimeSpan.FromMinutes(5),
    };

    private static readonly ulong MaxMilliseconds =
        (ulong)(TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond);

    private static ulong? ToMilliseconds(TimeSpan? value) =>
        value is { } span ? (ulong)Math.Max(span.Ticks / TimeSpan.TicksPerMillisecond, 0) : null;

    private static TimeSpan? FromMilliseconds(ulong? value, string propertyName)
    {
        if (value is not { } milliseconds)
            return null;
        if (milliseconds > MaxMilliseconds)
            throw new ArgumentOutOfRangeException(
                propertyName, milliseconds, $"{propertyName} must not exceed {MaxMilliseconds}.");
        return TimeSpan.FromTicks((long)milliseconds * TimeSpan.TicksPerMillisecond);
    }
}
