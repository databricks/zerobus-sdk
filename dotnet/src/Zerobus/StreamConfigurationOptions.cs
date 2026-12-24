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
    /// Default: 1,000,000. On a 32-bit process, values above 4,294,967,295 are rejected
    /// when creating a stream.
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

    internal void ValidateMaxIngestPayloadBytes()
    {
        if (MaxIngestPayloadBytes is { } limit && (limit == 0 || limit > nuint.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(MaxIngestPayloadBytes), limit,
                $"MaxIngestPayloadBytes must be between 1 and {nuint.MaxValue}.");
    }

    /// <summary>
    /// Enable automatic reconnects on retryable failures. When
    /// <see cref="CreateRetries"/> is null, disabling recovery also disables retries
    /// on the first open. An explicit <see cref="CreateRetries"/> still applies to
    /// the first open when recovery is disabled.
    /// Default: true.
    /// </summary>
    public bool Recovery { get; init; } = true;

    /// <summary>
    /// Timeout for each stream creation or recovery attempt. <c>null</c> uses the native
    /// default of 15 seconds. <see cref="TimeSpan.Zero"/> gives the attempt no time to wait.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected when creating a stream. A headers callback still running
    /// at the timeout keeps running; the next attempt waits for it.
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
    /// Maximum reconnect retry attempts; also used for first open when
    /// <see cref="CreateRetries"/> is null and recovery is enabled.
    /// <c>null</c> uses the SDK default. Default: 4.
    /// </summary>
    public uint? RecoveryRetries { get; init; }

    /// <summary>
    /// Allows up to this many retries of the first open, independently of recovery.
    /// Default <c>null</c> uses <see cref="RecoveryRetries"/> when recovery is
    /// enabled, otherwise no retries. Zero fails fast, including on auth rejection
    /// without a credential refresh. Recreating a stream with
    /// <c>ZerobusSdk.RecreateStream</c> is also a first open and uses this setting.
    /// Reconnects still use <see cref="RecoveryRetries"/> when recovery is enabled.
    /// Each first-open attempt is bounded by <see cref="RecoveryTimeout"/>, also while a
    /// headers callback runs: a callback still running at the timeout keeps running, and the
    /// next attempt waits for it.
    /// Each retry waits as <see cref="RecoveryBackoff"/> sets; both apply even with recovery disabled.
    /// </summary>
    public uint? CreateRetries { get; init; }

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
    /// Type of record to ingest (Proto, Json, Avro, or Unspecified).
    /// Typed factories such as <see cref="ZerobusSdk.CreateJsonStream(TableProperties, StreamAuth, StreamConfigurationOptions?)"/>,
    /// <see cref="ZerobusSdk.CreateProtoStream(TableProperties, StreamAuth, StreamConfigurationOptions?)"/>,
    /// and <see cref="ZerobusSdk.CreateAvroStream(Databricks.Zerobus.TableProperties, Databricks.Zerobus.StreamAuth, StreamConfigurationOptions?)"/>
    /// set this automatically.
    /// Default: <see cref="Zerobus.RecordType.Proto"/>.
    /// </summary>
    [Obsolete("The typed CreateJsonStream and CreateProtoStream set the record type. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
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
    /// If both properties are set, the last assignment wins. A value above 922,337,203,685,477,
    /// the milliseconds in <see cref="TimeSpan.MaxValue"/>, sets <see cref="TimeSpan.MaxValue"/>,
    /// so it reads back as 922,337,203,685,477.
    /// </remarks>
    [Obsolete("Use RecoveryTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0002")]
    public ulong? RecoveryTimeoutMs
    {
        get => ToMilliseconds(RecoveryTimeout);
        init => RecoveryTimeout = FromMilliseconds(value);
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="RecoveryBackoff"/>. Reads and sets
    /// <see cref="RecoveryBackoff"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins. A value above 922,337,203,685,477,
    /// the milliseconds in <see cref="TimeSpan.MaxValue"/>, sets <see cref="TimeSpan.MaxValue"/>,
    /// so it reads back as 922,337,203,685,477.
    /// </remarks>
    [Obsolete("Use RecoveryBackoff. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0002")]
    public ulong? RecoveryBackoffMs
    {
        get => ToMilliseconds(RecoveryBackoff);
        init => RecoveryBackoff = FromMilliseconds(value);
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="ServerLackOfAckTimeout"/>. Reads and sets
    /// <see cref="ServerLackOfAckTimeout"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins. A value above 922,337,203,685,477,
    /// the milliseconds in <see cref="TimeSpan.MaxValue"/>, sets <see cref="TimeSpan.MaxValue"/>,
    /// so it reads back as 922,337,203,685,477.
    /// </remarks>
    [Obsolete("Use ServerLackOfAckTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0002")]
    public ulong? ServerLackOfAckTimeoutMs
    {
        get => ToMilliseconds(ServerLackOfAckTimeout);
        init => ServerLackOfAckTimeout = FromMilliseconds(value);
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="FlushTimeout"/>. Reads and sets
    /// <see cref="FlushTimeout"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins. A value above 922,337,203,685,477,
    /// the milliseconds in <see cref="TimeSpan.MaxValue"/>, sets <see cref="TimeSpan.MaxValue"/>,
    /// so it reads back as 922,337,203,685,477.
    /// </remarks>
    [Obsolete("Use FlushTimeout. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0002")]
    public ulong? FlushTimeoutMs
    {
        get => ToMilliseconds(FlushTimeout);
        init => FlushTimeout = FromMilliseconds(value);
    }

    /// <summary>
    /// Deprecated; removed in 2.0.0. Use <see cref="StreamPausedMaxWaitTime"/>. Reads and sets
    /// <see cref="StreamPausedMaxWaitTime"/> in whole milliseconds.
    /// </summary>
    /// <remarks>
    /// <c>null</c> means the native default. A negative <see cref="TimeSpan"/> reads as 0.
    /// If both properties are set, the last assignment wins. A value above 922,337,203,685,477,
    /// the milliseconds in <see cref="TimeSpan.MaxValue"/>, sets <see cref="TimeSpan.MaxValue"/>,
    /// so it reads back as 922,337,203,685,477.
    /// </remarks>
    [Obsolete("Use StreamPausedMaxWaitTime. This property will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0002")]
    public ulong? StreamPausedMaxWaitTimeMs
    {
        get => ToMilliseconds(StreamPausedMaxWaitTime);
        init => StreamPausedMaxWaitTime = FromMilliseconds(value);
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

    // Clamps: 0.1 code may set ulong.MaxValue to mean "no timeout".
    private static TimeSpan? FromMilliseconds(ulong? value)
    {
        if (value is not { } milliseconds)
            return null;
        if (milliseconds > MaxMilliseconds)
            return TimeSpan.MaxValue;
        return TimeSpan.FromTicks((long)milliseconds * TimeSpan.TicksPerMillisecond);
    }
}
