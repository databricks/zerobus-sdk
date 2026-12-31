namespace Databricks.Zerobus;

/// <summary>
/// Configuration options for an Arrow Flight stream. Every property is optional:
/// <c>null</c> keeps the native default, so set only the fields you need.
/// Values are checked when the stream is created, not when the options are set.
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// <para>
/// A negative duration throws <see cref="ArgumentOutOfRangeException"/> at the create call.
/// An out-of-range <see cref="MaxInflightBatches"/> fails stream creation with a non-retryable
/// <see cref="ZerobusException"/> (<see cref="ZerobusErrorCode.InvalidArgument"/>).
/// </para>
/// </remarks>
/// <example>
/// <code>
/// var options = new ArrowStreamConfigurationOptions
/// {
///     MaxInflightBatches = 200,
///     IpcCompression = ArrowIpcCompression.Lz4Frame,
/// };
/// </code>
/// </example>
public sealed record ArrowStreamConfigurationOptions
{
    /// <summary>
    /// Maximum number of batches that can be in-flight (sent but not acknowledged).
    /// <c>null</c> uses the native default of 1,000. Must be at least 1. Maximum
    /// 2,305,843,009,213,693,951 on a 64-bit process and 536,870,911 on a 32-bit process.
    /// An out-of-range value fails stream creation with a non-retryable
    /// <see cref="ZerobusException"/> (<see cref="ZerobusErrorCode.InvalidArgument"/>).
    /// It bounds admitted batches, not pending
    /// <see cref="ZerobusArrowStream.IngestBatchAsync(Apache.Arrow.RecordBatch, System.Threading.CancellationToken)"/> or
    /// <see cref="ZerobusArrowStream.IngestIpcBatchAsync"/> calls. Bound those yourself: await each
    /// group of N ingest tasks, then flush.
    /// </summary>
    public ulong? MaxInflightBatches { get; init; }

    /// <summary>
    /// Enable automatic reconnects on retryable failures. <c>null</c> uses the native default
    /// of <c>true</c>. When <see cref="CreateRetries"/> is null, disabling recovery also
    /// disables retries on the first open.
    /// </summary>
    public bool? Recovery { get; init; }

    /// <summary>
    /// Timeout for each stream creation or recovery attempt. <c>null</c> uses the native default
    /// of 15 seconds. Values are truncated to whole milliseconds; a positive value below 1 ms
    /// becomes zero. Negative values are rejected at the create call.
    /// </summary>
    public TimeSpan? RecoveryTimeout { get; init; }

    /// <summary>
    /// Base delay between creation and recovery retries. Each wait is this value plus random
    /// jitter of up to the same amount, so it lies between this value and twice this value. A
    /// longer server RetryInfo delay, or a token endpoint's <c>Retry-After</c> after a 408 or 429
    /// (honored up to 60 s), takes the place of this value in both, so a 60 s delay waits 60 to
    /// 120 s. <see cref="TimeSpan.Zero"/> retries immediately unless the server sends such a delay.
    /// <c>null</c> uses the native default of 2 seconds. Values are truncated to whole
    /// milliseconds; a positive value below 1 ms becomes zero. Negative values are rejected at the
    /// create call.
    /// </summary>
    public TimeSpan? RecoveryBackoff { get; init; }

    /// <summary>
    /// Maximum reconnect retry attempts. Also used for the first open when
    /// <see cref="CreateRetries"/> is null and recovery is enabled. <c>null</c> uses the native
    /// default of 4.
    /// </summary>
    public uint? RecoveryRetries { get; init; }

    /// <summary>
    /// Allows up to this many retries of the first open, independently of recovery. <c>null</c>
    /// uses <see cref="RecoveryRetries"/> when recovery is enabled, and no retries otherwise.
    /// <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/> also uses this setting.
    /// Zero fails fast.
    /// </summary>
    public uint? CreateRetries { get; init; }

    /// <summary>
    /// Server acknowledgment timeout. <c>null</c> uses the native default of 60 seconds.
    /// Values are truncated to whole milliseconds and must be at least 1 ms. Zero or a positive
    /// value below 1 ms fails the create call with a non-retryable <see cref="ZerobusException"/>;
    /// a negative value throws <see cref="System.ArgumentOutOfRangeException"/> before the stream is created.
    /// </summary>
    public TimeSpan? ServerLackOfAckTimeout { get; init; }

    /// <summary>
    /// Flush operation timeout. <c>null</c> uses the native default of 5 minutes.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected at the create call.
    /// </summary>
    public TimeSpan? FlushTimeout { get; init; }

    /// <summary>
    /// Connection timeout. <c>null</c> uses the native default of 30 seconds.
    /// Values are truncated to whole milliseconds; a positive value below 1 ms becomes zero.
    /// Negative values are rejected at the create call.
    /// </summary>
    public TimeSpan? ConnectionTimeout { get; init; }

    /// <summary>
    /// Maximum time to wait for acknowledgments during a server-initiated rotation.
    /// <c>null</c> uses the server's grace period. <see cref="TimeSpan.Zero"/> skips the
    /// acknowledgment wait. Values are truncated to whole milliseconds; a positive value below
    /// 1 ms becomes zero. Negative values are rejected at the create call.
    /// </summary>
    public TimeSpan? StreamPausedMaxWaitTime { get; init; }

    /// <summary>
    /// Compression for each IPC batch. <c>null</c> uses the native default,
    /// <see cref="ArrowIpcCompression.Zstd"/>.
    /// </summary>
    public ArrowIpcCompression? IpcCompression { get; init; }

    /// <summary>
    /// How dictionary-encoded columns are sent. <c>null</c> uses the native default,
    /// <see cref="ArrowDictionaryHandling.Hydrate"/>.
    /// </summary>
    public ArrowDictionaryHandling? DictionaryHandling { get; init; }
}
