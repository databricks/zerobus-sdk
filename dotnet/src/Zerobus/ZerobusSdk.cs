using System.Diagnostics;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// The main entry point for interacting with the Zerobus ingestion service.
/// Manages the connection to the Zerobus endpoint and Unity Catalog.
/// </summary>
/// <remarks>
/// <para>
/// This class wraps a native Rust SDK via P/Invoke and manages the lifecycle
/// of the underlying unmanaged resource. Always dispose when finished.
/// </para>
/// <para>
/// The SDK is thread-safe — you may create multiple streams from one instance.
/// </para>
/// <para>
/// See the <see href="https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id">connection URL table</see>
/// for cloud-specific endpoint formats.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// using var sdk = ZerobusSdk.CreateBuilder()
///     .Endpoint(serverEndpoint)
///     .UnityCatalogUrl(workspaceUrl)
///     .Build();
///
/// using var stream = sdk.CreateJsonStream(
///     "catalog.schema.table",
///     clientId,
///     clientSecret);
/// </code>
/// </example>
public sealed class ZerobusSdk : IDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private readonly object _asyncCreateGate = new();
    private int _pendingAsyncCreates;

    /// <summary>
    /// Internal constructor used by <see cref="ZerobusSdkBuilder.Build"/>.
    /// Takes ownership of the native pointer.
    /// </summary>
    internal ZerobusSdk(IntPtr ptr)
    {
        _ptr = ptr;
    }

    /// <summary>
    /// Returns a new builder for constructing a <see cref="ZerobusSdk"/> with
    /// optional settings such as application name, TLS override, or a Unity
    /// Catalog URL that can be omitted when using a custom headers provider.
    /// </summary>
    /// <returns>A <see cref="ZerobusSdkBuilder"/> ready to configure and build.</returns>
    /// <example>
    /// <code>
    /// using var sdk = ZerobusSdk.CreateBuilder()
    ///     .Endpoint(serverEndpoint)
    ///     .UnityCatalogUrl(workspaceUrl)
    ///     .ApplicationName("my-service")
    ///     .Build();
    /// </code>
    /// </example>
    public static ZerobusSdkBuilder CreateBuilder() => new();

    /// <summary>
    /// Fetches the table-scoped OAuth token the SDK uses for its streams, e.g. for a Kafka
    /// client's SASL/OAUTHBEARER. Every call mints a new token. Blocks for at most 30 seconds.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// Non-retryable for invalid input or a rejected request.
    /// </exception>
    public static OAuthToken GetToken(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        string workspaceId)
    {
        ArgumentNullException.ThrowIfNull(workspaceUrl);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ArgumentNullException.ThrowIfNull(workspaceId);

        return NativeInterop.GetToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream for ingesting records into a Databricks table.
    /// Uses OAuth 2.0 client credentials flow for authentication.
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateStream(
    ///     new TableProperties("catalog.schema.table"),
    ///     clientId,
    ///     clientSecret);
    /// </code>
    /// </example>
    public ZerobusStream CreateStream(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        return CreateStreamCore(tableProperties, clientId, clientSecret, options);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream asynchronously.
    /// </summary>
    public Task<ZerobusStream> CreateStreamAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        return CreateStreamCoreAsync(tableProperties, clientId, clientSecret, options);
    }

    /// <summary>
    /// Creates a JSON-only stream with OAuth 2.0 client credentials authentication.
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Json"/> automatically and returns a stream wrapper that
    /// exposes JSON ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    public JsonZerobusStream CreateJsonStream(
        string tableName,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = CreateStreamCore(
            new TableProperties(tableName),
            clientId,
            clientSecret,
            NormalizeStreamOptions(options, RecordType.Json));

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a JSON-only stream asynchronously.
    /// </summary>
    public async Task<JsonZerobusStream> CreateJsonStreamAsync(
        string tableName,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = await CreateStreamCoreAsync(
                new TableProperties(tableName),
                clientId,
                clientSecret,
                NormalizeStreamOptions(options, RecordType.Json))
            .ConfigureAwait(false);

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream with OAuth 2.0 client credentials authentication.
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Proto"/> automatically and returns a stream wrapper that
    /// exposes protobuf ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    public ProtoZerobusStream CreateProtoStream(
        string tableName,
        byte[] descriptorProto,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = CreateStreamCore(
            new TableProperties(tableName, descriptorProto),
            clientId,
            clientSecret,
            NormalizeStreamOptions(options, RecordType.Proto));

        return new ProtoZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream asynchronously.
    /// </summary>
    public async Task<ProtoZerobusStream> CreateProtoStreamAsync(
        string tableName,
        byte[] descriptorProto,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = await CreateStreamCoreAsync(
                new TableProperties(tableName, descriptorProto),
                clientId,
                clientSecret,
                NormalizeStreamOptions(options, RecordType.Proto))
            .ConfigureAwait(false);

        return new ProtoZerobusStream(stream);
    }

    private ZerobusStream CreateStreamCore(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        // Register before the native create, so no ack can arrive unregistered.
        var ackKey = AckCallbackRegistry.Register(options?.AckCallback);
        try
        {
            var nativeOpts = NativeInterop.ConvertConfig(options, ackKey);

            var streamPtr = NativeInterop.SdkCreateStream(
                _ptr,
                tableProperties.TableName,
                tableProperties.DescriptorProto ?? [],
                clientId,
                clientSecret,
                ref nativeOpts);

            return ZerobusStream.Wrap(streamPtr, ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
    }

    private async Task<ZerobusStream> CreateStreamCoreAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var ackKey = AckCallbackRegistry.Register(options?.AckCallback);
        try
        {
            var nativeOpts = NativeInterop.ConvertConfig(options, ackKey);

            var streamPtr = await NativeInterop.SdkCreateStreamAsync(
                    _ptr,
                    tableProperties.TableName,
                    tableProperties.DescriptorProto ?? [],
                    clientId,
                    clientSecret,
                    ref nativeOpts)
                .ConfigureAwait(false);

            return ZerobusStream.Wrap(streamPtr, ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream using a custom headers provider.
    /// Use this for custom authentication logic (managed identity, vaults, etc.).
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="headersProvider">Custom implementation of <see cref="IHeadersProvider"/>.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (headers provider error, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// var provider = new CustomHeadersProvider();
    /// using var stream = sdk.CreateStreamWithHeadersProvider(
    ///     new TableProperties("catalog.schema.table"),
    ///     provider);
    /// </code>
    /// </example>
    public ZerobusStream CreateStreamWithHeadersProvider(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);

        return CreateStreamWithHeadersProviderCore(tableProperties, headersProvider, options);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream using a custom headers provider asynchronously.
    /// </summary>
    public Task<ZerobusStream> CreateStreamWithHeadersProviderAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);

        return CreateStreamWithHeadersProviderCoreAsync(tableProperties, headersProvider, options);
    }

    /// <summary>
    /// Creates a JSON-only stream using a custom headers provider.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    public JsonZerobusStream CreateJsonStreamWithHeadersProvider(
        string tableName,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = CreateStreamWithHeadersProviderCore(
            new TableProperties(tableName),
            headersProvider,
            NormalizeStreamOptions(options, RecordType.Json));

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a JSON-only stream using a custom headers provider asynchronously.
    /// </summary>
    public async Task<JsonZerobusStream> CreateJsonStreamWithHeadersProviderAsync(
        string tableName,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = await CreateStreamWithHeadersProviderAsync(
                new TableProperties(tableName),
                headersProvider,
                NormalizeStreamOptions(options, RecordType.Json))
            .ConfigureAwait(false);

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream using a custom headers provider.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    public ProtoZerobusStream CreateProtoStreamWithHeadersProvider(
        string tableName,
        byte[] descriptorProto,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = CreateStreamWithHeadersProviderCore(
            new TableProperties(tableName, descriptorProto),
            headersProvider,
            NormalizeStreamOptions(options, RecordType.Proto));

        return new ProtoZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream using a custom headers provider asynchronously.
    /// </summary>
    public async Task<ProtoZerobusStream> CreateProtoStreamWithHeadersProviderAsync(
        string tableName,
        byte[] descriptorProto,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = await CreateStreamWithHeadersProviderAsync(
                new TableProperties(tableName, descriptorProto),
                headersProvider,
                NormalizeStreamOptions(options, RecordType.Proto))
            .ConfigureAwait(false);

        return new ProtoZerobusStream(stream);
    }

    private ZerobusStream CreateStreamWithHeadersProviderCore(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        // Register before the native create, so no ack can arrive unregistered.
        var ackKey = AckCallbackRegistry.Register(options?.AckCallback);
        try
        {
            var nativeOpts = NativeInterop.ConvertConfig(options, ackKey);

            // Create the callback bridge that the native code will invoke. The
            // bridge holds both delegate instances, so rooting the bridge keeps
            // their native thunks alive.
            var bridge = new HeadersProviderBridge(headersProvider);

            // Ownership transfer: the GCHandle to the bridge is handed to the FFI
            // as user_data. The FFI releases it via the free callback (NativeFree)
            // exactly once — after any in-flight GetHeaders has returned — which
            // closes the recovery-vs-teardown use-after-free. The stream therefore
            // owns nothing and never frees this handle itself. It is allocated
            // last: only the P/Invoke marshalling runs after it, so only an
            // out-of-memory there can leak it.
            var handlePtr = GCHandle.ToIntPtr(GCHandle.Alloc(bridge));

            var streamPtr = NativeInterop.SdkCreateStreamWithHeadersProvider(
                _ptr,
                tableProperties.TableName,
                tableProperties.DescriptorProto ?? [],
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                ref nativeOpts);

            // The FFI owns the provider handle now; the stream keeps no reference.
            return ZerobusStream.Wrap(streamPtr, ackKey);
        }
        catch
        {
            // On a thrown native failure the FFI already invoked the free callback
            // (the provider is built before any fallible work), so the handle is
            // already freed — do NOT free it again here (double-free).
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
    }

    private async Task<ZerobusStream> CreateStreamWithHeadersProviderCoreAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var ackKey = AckCallbackRegistry.Register(options?.AckCallback);
        try
        {
            var nativeOpts = NativeInterop.ConvertConfig(options, ackKey);
            var bridge = new HeadersProviderBridge(headersProvider);

            // Ownership transfer point: this call hands the bridge GCHandle to the
            // FFI as user_data. On failure, the native side has already invoked
            // the free callback; on success, it owns cleanup for the full stream
            // lifetime. The handle is allocated after the native options and the
            // bridge, but NativeInterop still allocates its completion state (a
            // TaskCompletionSource, a delegate and its GCHandle) after it, so an
            // out-of-memory there leaks this handle.
            var handlePtr = GCHandle.ToIntPtr(GCHandle.Alloc(bridge));

            var streamPtr = await NativeInterop.SdkCreateStreamWithHeadersProviderAsync(
                    _ptr,
                    tableProperties.TableName,
                    tableProperties.DescriptorProto ?? [],
                    bridge.Callback,
                    handlePtr,
                    bridge.FreeCallback,
                    nativeOpts)
                .ConfigureAwait(false);

            // The FFI owns the provider handle now; the stream keeps no reference.
            return ZerobusStream.Wrap(streamPtr, ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
    }

    // ── Multiplexed streams (Beta) ───────────────────────────────────────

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
    /// <exception cref="ZerobusException">A sub-stream could not be opened.</exception>
    public JsonZerobusMultiplexedStream CreateJsonMultiplexedStream(
        string tableName,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        var mux = CreateMultiplexedStreamCore(
            new TableProperties(tableName), ReadOnlyMemory<byte>.Empty, auth, streamCount, options, RecordType.Json);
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
    /// <exception cref="ZerobusException">A sub-stream could not be opened.</exception>
    public ProtoZerobusMultiplexedStream CreateProtoMultiplexedStream(
        string tableName,
        ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        var mux = CreateMultiplexedStreamCore(
            new TableProperties(tableName), descriptorProto, auth, streamCount, options, RecordType.Proto);
        return new ProtoZerobusMultiplexedStream(mux);
    }

    /// <summary>
    /// Creates a multiplexed JSON stream asynchronously (Beta). See
    /// <see cref="CreateJsonMultiplexedStream"/>.
    /// </summary>
    /// <remarks>
    /// The task faults with the exceptions listed on
    /// <see cref="CreateJsonMultiplexedStream"/>. A canceled token prevents the
    /// native call. Cancellation completes the task as canceled
    /// (<see cref="OperationCanceledException"/>).
    /// </remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait, not the native create. If the create succeeds after
    /// cancellation, the SDK closes and frees that stream. Cancellation completes
    /// the task as canceled (<see cref="OperationCanceledException"/>).
    /// </param>
    public async Task<JsonZerobusMultiplexedStream> CreateJsonMultiplexedStreamAsync(
        string tableName,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(tableName);
        var create = CreateMultiplexedStreamCoreAsync(
            new TableProperties(tableName), ReadOnlyMemory<byte>.Empty, auth, streamCount, options, RecordType.Json);
        return await WrapTyped(create, mux => new JsonZerobusMultiplexedStream(mux), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a multiplexed Protocol Buffer stream asynchronously (Beta). See
    /// <see cref="CreateProtoMultiplexedStream"/>.
    /// </summary>
    /// <remarks>
    /// The task faults with the exceptions listed on
    /// <see cref="CreateProtoMultiplexedStream"/>. A canceled token prevents the
    /// native call. Cancellation completes the task as canceled
    /// (<see cref="OperationCanceledException"/>).
    /// </remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">A serialized, non-empty <c>DescriptorProto</c> of the table's records. Only the specified memory is read.</param>
    /// <param name="auth">How the sub-streams authenticate.</param>
    /// <param name="streamCount">The number of sub-streams, 1 to 64.</param>
    /// <param name="options">Stream options and the mux ack callback; <c>null</c> keeps the defaults.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait, not the native create. If the create succeeds after
    /// cancellation, the SDK closes and frees that stream. Cancellation completes
    /// the task as canceled (<see cref="OperationCanceledException"/>).
    /// </param>
    public async Task<ProtoZerobusMultiplexedStream> CreateProtoMultiplexedStreamAsync(
        string tableName,
        ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(tableName);
        var create = CreateMultiplexedStreamCoreAsync(
            new TableProperties(tableName), descriptorProto, auth, streamCount, options, RecordType.Proto);
        return await WrapTyped(create, mux => new ProtoZerobusMultiplexedStream(mux), cancellationToken).ConfigureAwait(false);
    }

    private static async Task<T> WrapTyped<T>(Task<ZerobusMultiplexedStream> create, Func<ZerobusMultiplexedStream, T> wrap,
        CancellationToken cancellationToken)
    {
        ZerobusMultiplexedStream mux;
        try
        {
            mux = await create.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The native create runs on; dispose any stream it still returns so
            // it does not leak. Task.Run keeps the dispose off this thread, which
            // can be an ack callback thread where DisposeAsync would throw.
            _ = Task.Run(() => DisposeCanceledCreateAsync(create));
            throw;
        }
        try
        {
            return wrap(mux);
        }
        catch
        {
            await mux.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static async Task DisposeCanceledCreateAsync(Task<ZerobusMultiplexedStream> create)
    {
        ZerobusMultiplexedStream mux;
        try
        {
            mux = await create.ConfigureAwait(false);
        }
        catch
        {
            // The create failed, so there is no stream to clean up.
            return;
        }
        try
        {
            await mux.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            try
            {
                Trace.TraceError($"Zerobus: canceled multiplexed stream create cleanup failed: {ex}");
            }
            catch
            {
                // A failing trace listener must not fault this background task.
            }
        }
    }

    // Checks a multiplexed create before any native call and returns the stream
    // options with the record type set.
    private static StreamConfigurationOptions CheckMultiplexedCreate(
        TableProperties table,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        RecordType recordType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(table.TableName, "tableName");
        ArgumentNullException.ThrowIfNull(auth);
        if (streamCount < 1 || streamCount > MaxMultiplexedStreamCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(streamCount), streamCount, "streamCount must be between 1 and 64");
        }
        var streamOptions = NormalizeStreamOptions(options?.Options, recordType);
        if (streamOptions.AckCallback is not null)
        {
            throw new ArgumentException(
                "StreamConfigurationOptions.AckCallback is only for ordinary streams; set MultiplexedStreamOptions.AckCallback instead",
                nameof(options));
        }
        var maxInflight = streamOptions.MaxInflightRequests
            ?? (ulong)NativeMethods.GetDefaultConfig().MaxInflightRequests;
        // The FFI takes a nuint; in a 32-bit process a larger value would truncate.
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
        TableProperties table,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        RecordType recordType)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var streamOptions = CheckMultiplexedCreate(table, descriptor, auth, streamCount, options, recordType);
        var bridge = MultiplexedHeadersBridge(auth);
        var nativeOpts = NativeInterop.ConvertConfig(streamOptions);
        var ptr = NativeInterop.SdkCreateMultiplexedStream(
            _ptr, table.TableName, descriptor, auth, bridge, streamCount, nativeOpts, options?.AckCallback);
        // _ptr is all the native call got, so keep this SDK (and its finalizer)
        // from running until the create returned.
        GC.KeepAlive(this);
        return ZerobusMultiplexedStream.Wrap(ptr);
    }

    // Picks the native auth path from the StreamAuth kind: the headers
    // provider's bridge, or null for OAuth. It runs before any native work, so
    // an unsupported kind throws here and NativeInterop only checks the bridge.
    private static HeadersProviderBridge? MultiplexedHeadersBridge(StreamAuth auth) => auth switch
    {
        StreamAuth.OAuthCredentials => null,
        StreamAuth.HeadersProviderAuth headers => new HeadersProviderBridge(headers.Provider),
        _ => throw new ArgumentException($"Unsupported StreamAuth: {auth}", nameof(auth)),
    };

    private Task<ZerobusMultiplexedStream> CreateMultiplexedStreamCoreAsync(
        TableProperties table,
        ReadOnlyMemory<byte> descriptor,
        StreamAuth auth,
        int streamCount,
        MultiplexedStreamOptions? options,
        RecordType recordType)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var streamOptions = CheckMultiplexedCreate(table, descriptor, auth, streamCount, options, recordType);
        var bridge = MultiplexedHeadersBridge(auth);
        var nativeOpts = NativeInterop.ConvertConfig(streamOptions);
        // The SDK must remain valid until the native completion callback.
        BeginAsyncCreate();
        try
        {
            var create = NativeInterop.SdkCreateMultiplexedStreamAsync(
                _ptr, table.TableName, descriptor, auth, bridge, streamCount, nativeOpts, options?.AckCallback);
            return WrapWhenCreated(create);
        }
        catch
        {
            EndAsyncCreate();
            throw;
        }
    }

    private async Task<ZerobusMultiplexedStream> WrapWhenCreated(Task<IntPtr> create)
    {
        try
        {
            return ZerobusMultiplexedStream.Wrap(await create.ConfigureAwait(false));
        }
        finally
        {
            EndAsyncCreate();
        }
    }

    private void BeginAsyncCreate()
    {
        lock (_asyncCreateGate)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            _pendingAsyncCreates++;
        }
    }

    private void EndAsyncCreate()
    {
        bool free;
        lock (_asyncCreateGate)
            free = --_pendingAsyncCreates == 0 && Volatile.Read(ref _disposed) != 0;
        // Runs on the caller's thread or in an async continuation, never on an
        // FFI thread (the create's task runs its continuations asynchronously).
        if (free)
            Free();
    }

    /// <summary>
    /// Recreates a JSON or Protocol Buffer stream from an existing stream.
    /// This is used for recovery scenarios where a stream needs to be re-established
    /// using the existing stream's configuration and state.
    /// </summary>
    /// <param name="stream">The existing stream to recreate from.</param>
    /// <remarks>
    /// <para>
    /// This method transfers ownership from <paramref name="stream"/> to the returned stream.
    /// The input stream is disposed as part of recreation and cannot be used afterward.
    /// </para>
    /// <para>
    /// A later <see cref="IDisposable.Dispose"/> call on the original stream wrapper is a no-op,
    /// so <c>using</c> declarations remain safe:
    /// <code>
    /// using var stream = sdk.CreateStream(...);
    /// stream.Close();
    /// using var recreated = sdk.RecreateStream(stream);
    /// </code>
    /// </para>
    /// </remarks>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">Thrown if the stream cannot be recreated.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public ZerobusStream RecreateStream(ZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var ptr = NativeInterop.SdkRecreateStream(_ptr, stream.NativePointer);
        return stream.Recreate(ptr);
    }

    /// <summary>
    /// Recreates a JSON or Protocol Buffer stream asynchronously from an existing stream.
    /// </summary>
    public async Task<ZerobusStream> RecreateStreamAsync(
        ZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var ptr = await NativeInterop.SdkRecreateStreamAsync(_ptr, stream.NativePointer)
            .ConfigureAwait(false);
        return stream.Recreate(ptr);
    }

    /// <summary>
    /// Recreates a JSON-only stream after the original stream has failed or closed.
    /// </summary>
    public JsonZerobusStream RecreateStream(JsonZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return new JsonZerobusStream(RecreateStream(stream.InnerStream));
    }

    /// <summary>
    /// Recreates a JSON-only stream asynchronously after the original stream has failed or closed.
    /// </summary>
    public async Task<JsonZerobusStream> RecreateStreamAsync(
        JsonZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream).ConfigureAwait(false);
        return new JsonZerobusStream(recreated);
    }

    /// <summary>
    /// Recreates a protobuf-only stream after the original stream has failed or closed.
    /// </summary>
    public ProtoZerobusStream RecreateStream(ProtoZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return new ProtoZerobusStream(RecreateStream(stream.InnerStream));
    }

    /// <summary>
    /// Recreates a protobuf-only stream asynchronously after the original stream has failed or closed.
    /// </summary>
    public async Task<ProtoZerobusStream> RecreateStreamAsync(ProtoZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream).ConfigureAwait(false);
        return new ProtoZerobusStream(recreated);
    }

    private static StreamConfigurationOptions NormalizeStreamOptions(
        StreamConfigurationOptions? options,
        RecordType recordType)
    {
        return (options ?? StreamConfigurationOptions.Default) with { RecordType = recordType };
    }

    private static void ValidateStreamConfiguration(
        TableProperties tableProperties,
        StreamConfigurationOptions? options)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);

        var descriptor = tableProperties.DescriptorProto;
        var effectiveRecordType = options?.RecordType switch
        {
            null => StreamConfigurationOptions.Default.RecordType,
            RecordType.Unspecified => StreamConfigurationOptions.Default.RecordType,
            var recordType => recordType,
        };

        if (descriptor is { Length: 0 })
        {
            throw new ArgumentException(
                "DescriptorProto must be null for JSON streams or a non-empty serialized DescriptorProto for protobuf streams.",
                nameof(tableProperties));
        }

        var hasDescriptor = descriptor is { Length: > 0 };

        if (effectiveRecordType == RecordType.Json && hasDescriptor)
        {
            throw new ArgumentException(
                "JSON streams cannot specify DescriptorProto. Use TableProperties(tableName) or CreateJsonStream(...).",
                nameof(tableProperties));
        }

        if (effectiveRecordType == RecordType.Proto && !hasDescriptor)
        {
            throw new ArgumentException(
                "Proto streams require a non-empty DescriptorProto. Use TableProperties(tableName, descriptorProto) or CreateProtoStream(...).",
                nameof(tableProperties));
        }
    }

    private void Free()
    {
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr != IntPtr.Zero)
        {
            NativeMethods.SdkFree(ptr);
        }
    }

    /// <summary>Releases the native SDK.</summary>
    /// <remarks>
    /// Dispose does not wait for a pending
    /// <see cref="CreateJsonMultiplexedStreamAsync"/> or
    /// <see cref="CreateProtoMultiplexedStreamAsync"/>: that create still
    /// completes, and the last one to end frees the native SDK. Creates started
    /// after Dispose fail with <see cref="ObjectDisposedException"/>.
    /// </remarks>
    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0) return;
        bool free;
        lock (_asyncCreateGate)
            free = _pendingAsyncCreates == 0;
        // Otherwise EndAsyncCreate frees it; Free runs at most once.
        if (free)
            Free();
        GC.SuppressFinalize(this);
    }

    /// <summary>Safety-net release of native memory for leaked instances.</summary>
    ~ZerobusSdk() => Free();
}
