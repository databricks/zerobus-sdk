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
    /// optional settings such as application name, TLS override, or the workspace
    /// URL (not needed with a custom headers provider or a personal access token).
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

    /// <summary>
    /// Creates an Avro-only stream with OAuth 2.0 client credentials authentication (Beta).
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Avro"/> automatically and returns a stream wrapper that
    /// exposes pre-encoded Avro ingest overloads only.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <strong>Beta.</strong> Avro streams are ephemeral only and require a native library
    /// built with the FFI's <c>avro</c> feature; otherwise creation fails with a
    /// non-retryable <see cref="ZerobusException"/>.
    /// </para>
    /// <para>
    /// The writer schema is taken from <see cref="TableProperties.AvroSchema"/> and must be
    /// a non-blank Avro schema as a JSON string. It is validated before any connection
    /// opens: a malformed schema fails with a non-retryable <see cref="ZerobusException"/>.
    /// The schema is set once at creation; <see cref="RecreateStream(AvroZerobusStream)"/>
    /// carries it over. Records are pre-encoded Avro binary datums — the SDK does not
    /// encode objects and does not validate datums against the schema.
    /// </para>
    /// </remarks>
    /// <param name="tableProperties">
    /// Table properties with <see cref="TableProperties.TableName"/> and
    /// <see cref="TableProperties.AvroSchema"/> set; <see cref="TableProperties.DescriptorProto"/>
    /// must be <c>null</c>.
    /// </param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="AvroZerobusStream"/> ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentException">
    /// Thrown if <see cref="TableProperties.AvroSchema"/> is null or blank, or
    /// <see cref="TableProperties.DescriptorProto"/> is not <c>null</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (malformed schema, missing native feature,
    /// auth failure, invalid table, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// var properties = new TableProperties("catalog.schema.table")
    /// {
    ///     AvroSchema = """{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}""",
    /// };
    /// using var stream = sdk.CreateAvroStream(properties, clientId, clientSecret);
    /// </code>
    /// </example>
    public AvroZerobusStream CreateAvroStream(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = CreateAvroStreamCore(
            tableProperties,
            clientId,
            clientSecret,
            NormalizeStreamOptions(options, RecordType.Avro));

        return new AvroZerobusStream(stream);
    }

    /// <summary>
    /// Creates an Avro-only stream asynchronously (Beta).
    /// </summary>
    /// <inheritdoc cref="CreateAvroStream(TableProperties, string, string, StreamConfigurationOptions?)" path="/remarks | /param | /returns | /exception"/>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public async Task<AvroZerobusStream> CreateAvroStreamAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);

        var stream = await CreateAvroStreamCoreAsync(
                tableProperties,
                clientId,
                clientSecret,
                NormalizeStreamOptions(options, RecordType.Avro))
            .ConfigureAwait(false);

        return new AvroZerobusStream(stream);
    }

    private ZerobusStream CreateAvroStreamCore(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateAvroStreamConfiguration(tableProperties);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var streamPtr = NativeInterop.SdkCreateAvroStream(
            _ptr,
            tableProperties.TableName,
            tableProperties.AvroSchema!,
            clientId,
            clientSecret,
            ref nativeOpts);
        GC.KeepAlive(this);

        return new ZerobusStream(streamPtr);
    }

    private async Task<ZerobusStream> CreateAvroStreamCoreAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateAvroStreamConfiguration(tableProperties);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var createTask = NativeInterop.SdkCreateAvroStreamAsync(
                _ptr,
                tableProperties.TableName,
                tableProperties.AvroSchema!,
                clientId,
                clientSecret,
                ref nativeOpts);
        GC.KeepAlive(this);
        var streamPtr = await createTask.ConfigureAwait(false);

        return new ZerobusStream(streamPtr);
    }

    private ZerobusStream CreateStreamCore(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var streamPtr = NativeInterop.SdkCreateStream(
            _ptr,
            tableProperties.TableName,
            tableProperties.DescriptorProto ?? [],
            clientId,
            clientSecret,
            ref nativeOpts);
        GC.KeepAlive(this);

        return new ZerobusStream(streamPtr);
    }

    private async Task<ZerobusStream> CreateStreamCoreAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var createTask = NativeInterop.SdkCreateStreamAsync(
                _ptr,
                tableProperties.TableName,
                tableProperties.DescriptorProto ?? [],
                clientId,
                clientSecret,
                ref nativeOpts);
        GC.KeepAlive(this);
        var streamPtr = await createTask.ConfigureAwait(false);

        return new ZerobusStream(streamPtr);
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

        var nativeOpts = NativeInterop.ConvertConfig(options);

        // Create the callback bridge that the native code will invoke. The bridge
        // holds both delegate instances, so rooting the bridge keeps their native
        // thunks alive.
        var bridge = new HeadersProviderBridge(headersProvider);

        // Ownership transfer: the GCHandle to the bridge is handed to the FFI as
        // user_data. The FFI releases it via the free callback (NativeFree)
        // exactly once — after any in-flight GetHeaders has returned — which
        // closes the recovery-vs-teardown use-after-free. The stream therefore
        // owns nothing and never frees this handle itself.
        var handle = GCHandle.Alloc(bridge);
        var handlePtr = GCHandle.ToIntPtr(handle);
        var tableName = tableProperties.TableName;
        var descriptorProto = tableProperties.DescriptorProto ?? [];

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateStreamWithHeadersProvider(
                _ptr,
                tableName,
                descriptorProto,
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                ref nativeOpts);
            GC.KeepAlive(this);
        }
        catch
        {
            // On a thrown failure the FFI already invoked the free callback (the
            // provider is built before any fallible work), so the handle is
            // already freed — do NOT free it again here (double-free).
            throw;
        }

        // The FFI owns the provider handle now; the stream keeps no reference.
        return new ZerobusStream(streamPtr);
    }

    private async Task<ZerobusStream> CreateStreamWithHeadersProviderCoreAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var bridge = new HeadersProviderBridge(headersProvider);

        var handle = GCHandle.Alloc(bridge);
        var handlePtr = GCHandle.ToIntPtr(handle);
        var tableName = tableProperties.TableName;
        var descriptorProto = tableProperties.DescriptorProto ?? [];

        // Ownership transfer point: this call hands the bridge GCHandle to the
        // FFI as user_data. On failure, the native side has already invoked the
        // free callback; on success, it owns cleanup for the full stream lifetime.
        var createTask = NativeInterop.SdkCreateStreamWithHeadersProviderAsync(
                _ptr,
                tableName,
                descriptorProto,
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                nativeOpts);
        GC.KeepAlive(this);
        var streamPtr = await createTask.ConfigureAwait(false);

        // The FFI owns the provider handle now; the stream keeps no reference.
        return new ZerobusStream(streamPtr);
    }

    /// <summary>
    /// Creates an Avro-only stream using a custom headers provider (Beta).
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Avro"/> automatically and returns a stream wrapper that
    /// exposes pre-encoded Avro ingest overloads only.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <strong>Beta.</strong> Avro streams are ephemeral only and require a native library
    /// built with the FFI's <c>avro</c> feature; otherwise creation fails with a
    /// non-retryable <see cref="ZerobusException"/>.
    /// </para>
    /// <para>
    /// The writer schema is taken from <see cref="TableProperties.AvroSchema"/> and must be
    /// a non-blank Avro schema as a JSON string. It is validated before any connection
    /// opens: a malformed schema fails with a non-retryable <see cref="ZerobusException"/>.
    /// The schema is set once at creation; <see cref="RecreateStream(AvroZerobusStream)"/>
    /// carries it over. Records are pre-encoded Avro binary datums — the SDK does not
    /// encode objects and does not validate datums against the schema.
    /// </para>
    /// </remarks>
    /// <param name="tableProperties">
    /// Table properties with <see cref="TableProperties.TableName"/> and
    /// <see cref="TableProperties.AvroSchema"/> set; <see cref="TableProperties.DescriptorProto"/>
    /// must be <c>null</c>.
    /// </param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="AvroZerobusStream"/> ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentException">
    /// Thrown if <see cref="TableProperties.AvroSchema"/> is null or blank, or
    /// <see cref="TableProperties.DescriptorProto"/> is not <c>null</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (malformed schema, missing native feature,
    /// headers provider error, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public AvroZerobusStream CreateAvroStreamWithHeadersProvider(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = CreateAvroStreamWithHeadersProviderCore(
            tableProperties,
            headersProvider,
            NormalizeStreamOptions(options, RecordType.Avro));

        return new AvroZerobusStream(stream);
    }

    /// <summary>
    /// Creates an Avro-only stream using a custom headers provider asynchronously (Beta).
    /// </summary>
    /// <inheritdoc cref="CreateAvroStreamWithHeadersProvider(TableProperties, IHeadersProvider, StreamConfigurationOptions?)" path="/remarks | /param | /returns | /exception"/>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public async Task<AvroZerobusStream> CreateAvroStreamWithHeadersProviderAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var stream = await CreateAvroStreamWithHeadersProviderCoreAsync(
                tableProperties,
                headersProvider,
                NormalizeStreamOptions(options, RecordType.Avro))
            .ConfigureAwait(false);

        return new AvroZerobusStream(stream);
    }

    private ZerobusStream CreateAvroStreamWithHeadersProviderCore(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        ValidateAvroStreamConfiguration(tableProperties);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        // Create the callback bridge that the native code will invoke. The bridge
        // holds both delegate instances, so rooting the bridge keeps their native
        // thunks alive.
        var bridge = new HeadersProviderBridge(headersProvider);

        // Ownership transfer: the GCHandle to the bridge is handed to the FFI as
        // user_data. The FFI releases it via the free callback (NativeFree)
        // exactly once — after any in-flight GetHeaders has returned. The stream
        // therefore owns nothing and never frees this handle itself.
        var handle = GCHandle.Alloc(bridge);
        var handlePtr = GCHandle.ToIntPtr(handle);
        var tableName = tableProperties.TableName;
        var avroSchema = tableProperties.AvroSchema!;

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateAvroStreamWithHeadersProvider(
                _ptr,
                tableName,
                avroSchema,
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                ref nativeOpts);
            GC.KeepAlive(this);
        }
        catch (EntryPointNotFoundException)
        {
            // The entry point is missing, so the FFI never ran and never took
            // ownership of user_data — release the handle here.
            handle.Free();
            throw new ZerobusException(NativeInterop.MissingAvroFeatureMessage, isRetryable: false);
        }
        catch
        {
            // On any other thrown failure the FFI already invoked the free callback
            // (the provider is built before any fallible work), so the handle is
            // already freed — do NOT free it again here (double-free).
            throw;
        }

        // The FFI owns the provider handle now; the stream keeps no reference.
        return new ZerobusStream(streamPtr);
    }

    private async Task<ZerobusStream> CreateAvroStreamWithHeadersProviderCoreAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        ValidateAvroStreamConfiguration(tableProperties);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var bridge = new HeadersProviderBridge(headersProvider);

        var handle = GCHandle.Alloc(bridge);
        var handlePtr = GCHandle.ToIntPtr(handle);
        var tableName = tableProperties.TableName;
        var avroSchema = tableProperties.AvroSchema!;

        Task<IntPtr> createTask;
        try
        {
            // Ownership transfer point: this call hands the bridge GCHandle to the
            // FFI as user_data. On failure, the native side has already invoked the
            // free callback; on success, it owns cleanup for the full stream lifetime.
            createTask = NativeInterop.SdkCreateAvroStreamWithHeadersProviderAsync(
                _ptr,
                tableName,
                avroSchema,
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                nativeOpts);
        }
        catch (EntryPointNotFoundException)
        {
            // The entry point is missing, so the FFI never ran and never took
            // ownership of user_data — release the handle here.
            handle.Free();
            throw new ZerobusException(NativeInterop.MissingAvroFeatureMessage, isRetryable: false);
        }

        GC.KeepAlive(this);
        var streamPtr = await createTask.ConfigureAwait(false);

        // The FFI owns the provider handle now; the stream keeps no reference.
        return new ZerobusStream(streamPtr);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream authenticated with a Databricks
    /// personal access token (PAT).
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <remarks>
    /// <para>
    /// Private Preview: PAT authentication for Zerobus requires server-side enablement.
    /// </para>
    /// <para>
    /// Create the PAT with the <c>zerobus</c> API scope in the workspace that the Zerobus
    /// endpoint belongs to. The SDK sends it as a bearer token when it creates or recovers
    /// the stream. The SDK cannot refresh a PAT: once it expires or is revoked, creating or
    /// recovering the stream fails
    /// with a non-retryable <see cref="ZerobusException"/>
    /// (<see cref="ZerobusException.IsRetryable"/> is <c>false</c>).
    /// </para>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/> or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="tableProperties"/> does not match the stream's
    /// <see cref="StreamConfigurationOptions.RecordType"/>: a JSON stream with a
    /// <see cref="TableProperties.DescriptorProto"/>, a protobuf stream without one, or an
    /// empty <see cref="TableProperties.DescriptorProto"/>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// var options = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };
    /// using var stream = sdk.CreateStreamWithPersonalAccessToken(
    ///     new TableProperties("catalog.schema.table"),
    ///     token,
    ///     options);
    /// </code>
    /// </example>
    public ZerobusStream CreateStreamWithPersonalAccessToken(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(token);

        return CreateStreamWithPersonalAccessTokenCore(tableProperties, token, options);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream authenticated with a Databricks
    /// personal access token (PAT) asynchronously.
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <returns>A task that completes with a new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks"/>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/> or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="tableProperties"/> does not match the stream's
    /// <see cref="StreamConfigurationOptions.RecordType"/>: a JSON stream with a
    /// <see cref="TableProperties.DescriptorProto"/>, a protobuf stream without one, or an
    /// empty <see cref="TableProperties.DescriptorProto"/>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public Task<ZerobusStream> CreateStreamWithPersonalAccessTokenAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(token);

        return CreateStreamWithPersonalAccessTokenCoreAsync(tableProperties, token, options);
    }

    /// <summary>
    /// Creates a JSON-only stream authenticated with a Databricks personal access token (PAT).
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Json"/> automatically and returns a stream wrapper that
    /// exposes JSON ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks"/>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableName"/> or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateJsonStreamWithPersonalAccessToken(
    ///     "catalog.schema.table",
    ///     token);
    /// </code>
    /// </example>
    public JsonZerobusStream CreateJsonStreamWithPersonalAccessToken(
        string tableName,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(token);

        var stream = CreateStreamWithPersonalAccessTokenCore(
            new TableProperties(tableName),
            token,
            NormalizeStreamOptions(options, RecordType.Json));

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a JSON-only stream authenticated with a Databricks personal access token (PAT)
    /// asynchronously.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A task that completes with a new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks"/>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableName"/> or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public async Task<JsonZerobusStream> CreateJsonStreamWithPersonalAccessTokenAsync(
        string tableName,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(token);

        var stream = await CreateStreamWithPersonalAccessTokenCoreAsync(
                new TableProperties(tableName),
                token,
                NormalizeStreamOptions(options, RecordType.Json))
            .ConfigureAwait(false);

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream authenticated with a Databricks personal access token (PAT).
    /// This factory sets <see cref="StreamConfigurationOptions.RecordType"/> to
    /// <see cref="RecordType.Proto"/> automatically and returns a stream wrapper that
    /// exposes protobuf ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks"/>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableName"/>, <paramref name="descriptorProto"/>, or
    /// <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="descriptorProto"/> is empty.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateProtoStreamWithPersonalAccessToken(
    ///     "catalog.schema.table",
    ///     descriptorProto,
    ///     token);
    /// </code>
    /// </example>
    public ProtoZerobusStream CreateProtoStreamWithPersonalAccessToken(
        string tableName,
        byte[] descriptorProto,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(token);

        var stream = CreateStreamWithPersonalAccessTokenCore(
            new TableProperties(tableName, descriptorProto),
            token,
            NormalizeStreamOptions(options, RecordType.Proto));

        return new ProtoZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream authenticated with a Databricks personal access token (PAT)
    /// asynchronously.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A task that completes with a new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks"/>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableName"/>, <paramref name="descriptorProto"/>, or
    /// <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="descriptorProto"/> is empty.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public async Task<ProtoZerobusStream> CreateProtoStreamWithPersonalAccessTokenAsync(
        string tableName,
        byte[] descriptorProto,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(token);

        var stream = await CreateStreamWithPersonalAccessTokenCoreAsync(
                new TableProperties(tableName, descriptorProto),
                token,
                NormalizeStreamOptions(options, RecordType.Proto))
            .ConfigureAwait(false);

        return new ProtoZerobusStream(stream);
    }

    private ZerobusStream CreateStreamWithPersonalAccessTokenCore(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var streamPtr = NativeInterop.SdkCreateStreamWithPersonalAccessToken(
            _ptr,
            tableProperties.TableName,
            tableProperties.DescriptorProto ?? [],
            token,
            ref nativeOpts);
        GC.KeepAlive(this);

        return new ZerobusStream(streamPtr);
    }

    private async Task<ZerobusStream> CreateStreamWithPersonalAccessTokenCoreAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        var createTask = NativeInterop.SdkCreateStreamWithPersonalAccessTokenAsync(
                _ptr,
                tableProperties.TableName,
                tableProperties.DescriptorProto ?? [],
                token,
                ref nativeOpts);
        GC.KeepAlive(this);
        var streamPtr = await createTask.ConfigureAwait(false);

        return new ZerobusStream(streamPtr);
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
        GC.KeepAlive(this);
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

        var createTask = NativeInterop.SdkRecreateStreamAsync(_ptr, stream.NativePointer);
        GC.KeepAlive(this);
        var ptr = await createTask.ConfigureAwait(false);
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

    /// <summary>
    /// Recreates an Avro-only stream after the original stream has failed or closed (Beta).
    /// The Avro writer schema is carried over from the original stream.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This method transfers ownership from <paramref name="stream"/> to the returned stream.
    /// The input stream is disposed as part of recreation and cannot be used afterward.
    /// </para>
    /// <para>
    /// <strong>Beta.</strong> Requires a native library built with the FFI's <c>avro</c> feature.
    /// </para>
    /// </remarks>
    /// <param name="stream">The existing Avro stream to recreate from.</param>
    /// <returns>A new <see cref="AvroZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">Thrown if the stream cannot be recreated.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public AvroZerobusStream RecreateStream(AvroZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return new AvroZerobusStream(RecreateStream(stream.InnerStream));
    }

    /// <summary>
    /// Recreates an Avro-only stream asynchronously after the original stream has failed or
    /// closed (Beta). The Avro writer schema is carried over from the original stream.
    /// </summary>
    /// <inheritdoc cref="RecreateStream(AvroZerobusStream)" path="/remarks"/>
    public async Task<AvroZerobusStream> RecreateStreamAsync(AvroZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream).ConfigureAwait(false);
        return new AvroZerobusStream(recreated);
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

        if (effectiveRecordType == RecordType.Avro)
        {
            // Pre-check so the managed error names the .NET factory (the FFI's own
            // rejection names its C function) and an Avro datum can never be misrouted
            // through the generic create path.
            throw new ZerobusException(
                "Avro record type requires CreateAvroStream, which takes the Avro writer schema; the generic create methods cannot create Avro streams.",
                isRetryable: false);
        }
    }

    private static void ValidateAvroStreamConfiguration(TableProperties tableProperties)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);

        if (string.IsNullOrWhiteSpace(tableProperties.AvroSchema))
        {
            throw new ArgumentException(
                "Avro streams require a non-blank TableProperties.AvroSchema with the writer schema. Set it with TableProperties { AvroSchema = schemaJson } or CreateAvroStream(...).",
                nameof(tableProperties));
        }

        if (tableProperties.DescriptorProto is not null)
        {
            throw new ArgumentException(
                "Avro streams cannot specify DescriptorProto. Use TableProperties(tableName) { AvroSchema = schemaJson } or CreateAvroStream(...).",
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

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0) return;
        Free();
        GC.SuppressFinalize(this);
    }

    /// <summary>Safety-net release of native memory for leaked instances.</summary>
    ~ZerobusSdk() => Free();
}
