using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

public sealed partial class ZerobusSdk
{
    /// <summary>The largest stream count the SDK core accepts.</summary>
    internal const int MaxMultiplexedStreamCount = 64;

    /// <summary>
    /// Creates a multiplexed JSON stream (Beta): <paramref name="streamCount"/>
    /// sub-streams to one table behind one handle, to raise throughput when a
    /// single stream is the bottleneck.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Ingest calls go round-robin across the sub-streams and return message IDs.
    /// <c>MaxInflightRequests</c> is a budget for the whole stream: each
    /// sub-stream gets <c>MaxInflightRequests / streamCount</c>. Each sub-stream
    /// opens after a random delay of up to 1 second, and the create is
    /// all-or-nothing: if one sub-stream fails to open, the others are closed.
    /// </para>
    /// <para>
    /// With <see cref="StreamAuth.Headers"/>, one provider serves every
    /// sub-stream and is called one at a time. The time spent in
    /// <c>GetHeaders</c> counts against every sub-stream's open deadline, so keep
    /// it fast (for example, return a cached token).
    /// </para>
    /// </remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <exception cref="ArgumentNullException"><paramref name="tableName"/> or <paramref name="auth"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="streamCount"/> is outside 1 to 64.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="tableName"/> is empty or whitespace,
    /// <c>options.Options.AckCallback</c> is set, or <c>MaxInflightRequests</c> is
    /// smaller than <paramref name="streamCount"/> or too large for a 32-bit process.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// A sub-stream could not be opened, or this synchronous call ran inside an acknowledgment
    /// callback (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public JsonZerobusMultiplexedStream CreateJsonMultiplexedStream(
        string tableName,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        var mux = CreateMultiplexedStreamCore(
            tableName, ReadOnlyMemory<byte>.Empty, auth, streamCount, options, RecordType.Json);
        return new JsonZerobusMultiplexedStream(mux);
    }

    /// <summary>
    /// Creates a multiplexed Protocol Buffer stream (Beta). See
    /// <see cref="CreateJsonMultiplexedStream"/>.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">A serialized, non-empty <c>DescriptorProto</c> of the table's records. Only the specified memory is read.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableName"/> or <paramref name="auth"/> is null.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="streamCount"/> is outside 1 to 64.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="tableName"/> is empty or whitespace, <paramref name="descriptorProto"/>
    /// is empty, <c>options.Options.AckCallback</c> is set, or <c>MaxInflightRequests</c>
    /// is smaller than <paramref name="streamCount"/> or too large for a 32-bit process.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// A sub-stream could not be opened, or this synchronous call ran inside an acknowledgment
    /// callback (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public ProtoZerobusMultiplexedStream CreateProtoMultiplexedStream(
        string tableName,
        ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        var mux = CreateMultiplexedStreamCore(
            tableName, descriptorProto, auth, streamCount, options, RecordType.Proto);
        return new ProtoZerobusMultiplexedStream(mux);
    }

    /// <summary>
    /// Creates a multiplexed JSON stream asynchronously (Beta). See
    /// <see cref="CreateJsonMultiplexedStream"/>.
    /// </summary>
    /// <remarks>
    /// Usage errors are thrown at the call. Operational errors fault the task. A canceled token prevents the
    /// native call. Cancellation completes the task as canceled
    /// (<see cref="OperationCanceledException"/>).
    /// </remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <param name="cancellationToken">
    /// Cancels before submission. After submission the task reports the create outcome.
    /// </param>
    public Task<JsonZerobusMultiplexedStream> CreateJsonMultiplexedStreamAsync(
        string tableName,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var streamOptions = CheckMultiplexedCreate(tableName, ReadOnlyMemory<byte>.Empty, auth, streamCount, options, RecordType.Json);
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<JsonZerobusMultiplexedStream>(cancellationToken);
        return WrapJsonAsync(CreateMultiplexedStreamCoreAsync(tableName, ReadOnlyMemory<byte>.Empty, auth, streamCount, options, streamOptions));

        static async Task<JsonZerobusMultiplexedStream> WrapJsonAsync(Task<ZerobusMultiplexedStream> pending) =>
            new(await pending.ConfigureAwait(false));
    }

    /// <summary>
    /// Creates a multiplexed Protocol Buffer stream asynchronously (Beta). See
    /// <see cref="CreateProtoMultiplexedStream"/>.
    /// </summary>
    /// <remarks>
    /// Usage errors are thrown at the call. Operational errors fault the task. A canceled token prevents the
    /// native call. Cancellation completes the task as canceled
    /// (<see cref="OperationCanceledException"/>).
    /// </remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">A serialized, non-empty <c>DescriptorProto</c> of the table's records. Only the specified memory is read.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <param name="cancellationToken">
    /// Cancels before submission. After submission the task reports the create outcome.
    /// </param>
    public Task<ProtoZerobusMultiplexedStream> CreateProtoMultiplexedStreamAsync(
        string tableName,
        ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var streamOptions = CheckMultiplexedCreate(tableName, descriptorProto, auth, streamCount, options, RecordType.Proto);
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<ProtoZerobusMultiplexedStream>(cancellationToken);
        return WrapProtoAsync(CreateMultiplexedStreamCoreAsync(tableName, descriptorProto, auth, streamCount, options, streamOptions));

        static async Task<ProtoZerobusMultiplexedStream> WrapProtoAsync(Task<ZerobusMultiplexedStream> pending) =>
            new(await pending.ConfigureAwait(false));
    }

    // Checks a multiplexed create before any native call and returns the stream
    // options with the record type set.
    private static StreamConfigurationOptions CheckMultiplexedCreate(
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        RecordType recordType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tableName);
        NativeString.Validate(tableName);
        ArgumentNullException.ThrowIfNull(auth);
        if (streamCount < 1 || streamCount > MaxMultiplexedStreamCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(streamCount), streamCount, "streamCount must be between 1 and 64");
        }
        var streamOptions = NormalizeStreamOptions(options?.Options, recordType);
        ValidateStreamOptions(streamOptions);
        if (streamOptions.AckCallback is not null)
        {
            throw new ArgumentException(
                "StreamConfigurationOptions.AckCallback is only for ordinary streams; set MultiplexedStreamOptions.AckCallback instead",
                nameof(options));
        }
        var maxInflight = streamOptions.MaxInflightRequests
            ?? NativeInterop.DefaultConfig().MaxInflightRequests;
        // The core converts this limit to a native-sized integer.
        if (maxInflight > nuint.MaxValue)
        {
            throw new ArgumentException(
                $"MaxInflightRequests ({maxInflight}) must be at most {nuint.MaxValue} in this process",
                nameof(options));
        }
        if (maxInflight < (ulong)streamCount)
        {
            throw new ArgumentException(
                $"MaxInflightRequests ({maxInflight}) must be at least streamCount ({streamCount}): each sub-stream gets MaxInflightRequests / streamCount",
                nameof(options));
        }
        if (recordType == RecordType.Proto && descriptor.IsEmpty)
        {
            throw new ArgumentException("Proto streams require a non-empty DescriptorProto", "descriptorProto");
        }
        return streamOptions;
    }

    private ZerobusMultiplexedStream CreateMultiplexedStreamCore(
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        RecordType recordType)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var streamOptions = CheckMultiplexedCreate(tableName, descriptor, auth, streamCount, options, recordType);
        var nativeOpts = NativeInterop.ConvertConfig(streamOptions);
        var sdkPtr = AcquireCreate();
        try
        {
            var ptr = NativeInterop.SdkCreateMultiplexedStream(
                sdkPtr, tableName, descriptor, auth, streamCount, nativeOpts, options?.AckCallback);
            return ZerobusMultiplexedStream.Wrap(ptr);
        }
        finally
        {
            ReleaseCreate();
        }
    }

    private async Task<ZerobusMultiplexedStream> CreateMultiplexedStreamCoreAsync(
        string tableName,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        StreamConfigurationOptions streamOptions)
    {
        var nativeOpts = NativeInterop.ConvertConfig(streamOptions);
        var sdkPtr = AcquireCreate();
        try
        {
            var ptr = await NativeInterop.SdkCreateMultiplexedStreamAsync(
                sdkPtr, tableName, descriptor, auth, streamCount, nativeOpts, options?.AckCallback).ConfigureAwait(false);
            return ZerobusMultiplexedStream.Wrap(ptr);
        }
        finally
        {
            ReleaseCreate();
        }
    }
}
