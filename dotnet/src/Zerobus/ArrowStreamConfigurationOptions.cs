using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>Arrow Flight stream configuration. Null values use native defaults. Durations must be nonnegative whole milliseconds.</summary>
public sealed record ArrowStreamConfigurationOptions
{
    /// <summary>Maximum number of batches pending acknowledgement, at least 1. Default: 1,000.</summary>
    public ulong? MaxInflightBatches { get; init; }
    /// <summary>Enable automatic stream recovery. Default: true.</summary>
    public bool? Recovery { get; init; }
    /// <summary>Timeout per recovery attempt. Defaults to 15 seconds.</summary>
    public TimeSpan? RecoveryTimeout { get; init; }
    /// <summary>Base retry delay. Jitter can double the default of 2 seconds.</summary>
    public TimeSpan? RecoveryBackoff { get; init; }
    /// <summary>Maximum recovery retry attempts. Default: 4.</summary>
    public uint? RecoveryRetries { get; init; }
    /// <summary>Retries on first open. Zero fails fast. When unset, uses RecoveryRetries if recovery is enabled, otherwise zero.</summary>
    public uint? CreateRetries { get; init; }
    /// <summary>Server acknowledgment timeout. Defaults to 60 seconds.</summary>
    public TimeSpan? ServerLackOfAckTimeout { get; init; }
    /// <summary>Flush timeout. Defaults to 5 minutes.</summary>
    public TimeSpan? FlushTimeout { get; init; }
    /// <summary>Connection timeout. Defaults to 30 seconds.</summary>
    public TimeSpan? ConnectionTimeout { get; init; }
    /// <summary>Compression for Arrow Flight. Default: Zstd IPC compression.</summary>
    public ArrowIpcCompression? IpcCompression { get; init; }
    /// <summary>Maximum wait for acknowledgments during rotation. Null uses server grace.</summary>
    public TimeSpan? StreamPausedMaxWaitTime { get; init; }
    /// <summary>How dictionary-encoded columns are handled. Default: Hydrate.</summary>
    public ArrowDictionaryHandling? DictionaryHandling { get; init; }
    /// <summary>Options using native defaults.</summary>
    public static ArrowStreamConfigurationOptions Default => new();

    internal CArrowStreamConfigurationOptions ToNative()
    {
        // Tokio semaphores limit the number of permits to usize::MAX >> 3.
        var maxPermits = (ulong)(nuint.MaxValue >> 3);
        if (MaxInflightBatches == 0 || MaxInflightBatches > maxPermits)
            throw new ArgumentOutOfRangeException(nameof(MaxInflightBatches), $"Must be between 1 and {maxPermits}.");
        var native = NativeInterop.ArrowDefaultConfig();
        native.MaxInflightBatches = MaxInflightBatches ?? native.MaxInflightBatches;
        native.Recovery = Recovery ?? native.Recovery;
        if (RecoveryTimeout.HasValue)
            native.RecoveryTimeoutMs = TimeoutConverter.ToMilliseconds(RecoveryTimeout.Value, nameof(RecoveryTimeout));
        if (RecoveryBackoff.HasValue)
            native.RecoveryBackoffMs = TimeoutConverter.ToMilliseconds(RecoveryBackoff.Value, nameof(RecoveryBackoff));
        native.RecoveryRetries = RecoveryRetries ?? native.RecoveryRetries;
        native.HasCreateRetries = CreateRetries.HasValue;
        native.CreateRetries = CreateRetries.GetValueOrDefault();
        if (ServerLackOfAckTimeout.HasValue)
            native.ServerLackOfAckTimeoutMs = TimeoutConverter.ToMilliseconds(ServerLackOfAckTimeout.Value, nameof(ServerLackOfAckTimeout));
        if (FlushTimeout.HasValue)
            native.FlushTimeoutMs = TimeoutConverter.ToMilliseconds(FlushTimeout.Value, nameof(FlushTimeout));
        if (ConnectionTimeout.HasValue)
            native.ConnectionTimeoutMs = TimeoutConverter.ToMilliseconds(ConnectionTimeout.Value, nameof(ConnectionTimeout));
        native.IpcCompression = IpcCompression switch
        {
            null => native.IpcCompression,
            ArrowIpcCompression.None => -1,
            ArrowIpcCompression.Lz4Frame => 0,
            ArrowIpcCompression.Zstd => 1,
            ArrowIpcCompression.GrpcZstd => 2,
            _ => throw new ArgumentOutOfRangeException(nameof(IpcCompression)),
        };
        native.DictionaryHandling = DictionaryHandling switch
        {
            null => native.DictionaryHandling,
            ArrowDictionaryHandling.Hydrate => 0,
            ArrowDictionaryHandling.Resend => 1,
            ArrowDictionaryHandling.Delta => 2,
            _ => throw new ArgumentOutOfRangeException(nameof(DictionaryHandling)),
        };
        native.HasStreamPausedMaxWaitTimeMs = StreamPausedMaxWaitTime.HasValue;
        native.StreamPausedMaxWaitTimeMs = TimeoutConverter.ToMilliseconds(
            StreamPausedMaxWaitTime.GetValueOrDefault(), nameof(StreamPausedMaxWaitTime));
        return native;
    }
}

/// <summary>Arrow compression. Future versions may add values.</summary>
public enum ArrowIpcCompression
{
    /// <summary>Do not compress.</summary>
    None,
    /// <summary>Use LZ4 frame IPC compression.</summary>
    Lz4Frame,
    /// <summary>Use Zstandard IPC compression.</summary>
    Zstd,
    /// <summary>Use Zstandard transport compression.</summary>
    GrpcZstd,
}

/// <summary>Dictionary handling. Future versions may add values.</summary>
public enum ArrowDictionaryHandling
{
    /// <summary>Decode dictionaries into values.</summary>
    Hydrate,
    /// <summary>Resend dictionaries when changed.</summary>
    Resend,
    /// <summary>Send dictionary deltas.</summary>
    Delta,
}
