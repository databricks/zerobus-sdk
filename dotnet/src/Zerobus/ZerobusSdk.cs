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
///     StreamAuth.OAuth(clientId, clientSecret));
/// foreach (var record in records) stream.IngestRecord(record);
/// stream.Flush();
/// </code>
/// </example>
public sealed partial class ZerobusSdk : IDisposable, IAsyncDisposable
{
    private readonly NativeLogger? _logger;
    private IntPtr _ptr;
    private int _disposed;
    private readonly object _lifetimeLock = new();
    private int _activeCreates;
    private TaskCompletionSource? _createsDrained;

    /// <summary>
    /// Internal constructor used by <see cref="ZerobusSdkBuilder.Build"/>.
    /// Takes ownership of the native pointer.
    /// </summary>
    internal ZerobusSdk(IntPtr ptr, NativeLogger? logger = null)
    {
        _logger = logger;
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
    /// <exception cref="ArgumentException">An input contains an embedded NUL character.</exception>
    public static OAuthToken GetToken(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        string workspaceId)
    {
        NativeString.Validate(workspaceUrl);
        NativeString.Validate(tableName);
        NativeString.Validate(clientId);
        NativeString.Validate(clientSecret);
        NativeString.Validate(workspaceId);

        return NativeInterop.GetToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
    }

    /// <summary>Creates a JSON or protobuf stream with the given authentication.</summary>
    /// <param name="tableProperties">The table name and optional protobuf descriptor.</param>
    /// <param name="auth">A reusable OAuth or headers-provider authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A stream ready for ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The record type and descriptor conflict.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    public ZerobusStream CreateStream(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        ValidateStreamConfiguration(tableProperties, options);
        var nativeOptions = NativeInterop.ConvertConfig(options);
        var ptr = AcquireCreate();
        long ackKey = 0;
        try
        {
            ackKey = AckCallbackRegistry.Register(options?.AckCallback);
            AckCallbackRegistry.Apply(ref nativeOptions, ackKey);
            var stream = NativeInterop.SdkCreateStreamWithAuth(
                ptr, tableProperties.TableName, tableProperties.DescriptorProto ?? [], auth, ref nativeOptions);
            return new ZerobusStream(stream, ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>Creates a JSON or protobuf stream asynchronously.</summary>
    /// <param name="tableProperties">The table name and optional protobuf descriptor.</param>
    /// <param name="auth">A reusable OAuth or headers-provider authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A task yielding a stream ready for ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The record type and descriptor conflict.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    /// <param name="cancellationToken">Checked before dispatch. A scheduled create runs to completion.</param>
    public async Task<ZerobusStream> CreateStreamAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        return await CreateStreamCoreAsync(tableProperties, auth, options).ConfigureAwait(false);
    }

    private async Task<ZerobusStream> CreateStreamCoreAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options)
    {
        ValidateStreamConfiguration(tableProperties, options);
        var nativeOptions = NativeInterop.ConvertConfig(options);
        var sdkPtr = AcquireCreate();
        long ackKey = 0;
        try
        {
            ackKey = AckCallbackRegistry.Register(options?.AckCallback);
            AckCallbackRegistry.Apply(ref nativeOptions, ackKey);
            var ptr = await NativeInterop.SdkCreateStreamWithAuthAsync(
                sdkPtr, tableProperties.TableName, tableProperties.DescriptorProto ?? [], auth, ref nativeOptions).ConfigureAwait(false);
            return new ZerobusStream(ptr, ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>Creates a JSON stream with the given authentication.</summary>
    /// <param name="tableName">The fully qualified table name.</param>
    /// <param name="auth">A reusable authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A stream ready for JSON ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    public JsonZerobusStream CreateJsonStream(string tableName, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        return new(CreateStream(new TableProperties(tableName), auth, NormalizeStreamOptions(options, RecordType.Json)));
    }

    /// <summary>Creates a JSON stream asynchronously.</summary>
    /// <param name="tableName">The fully qualified table name.</param>
    /// <param name="auth">A reusable authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A task yielding a stream ready for JSON ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    /// <param name="cancellationToken">Checked before dispatch. A scheduled create runs to completion.</param>
    public async Task<JsonZerobusStream> CreateJsonStreamAsync(string tableName, StreamAuth auth, StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(tableName);
        return new(await CreateStreamAsync(new TableProperties(tableName), auth, NormalizeStreamOptions(options, RecordType.Json)).ConfigureAwait(false));
    }

    /// <summary>Creates a protobuf stream with the given authentication.</summary>
    /// <param name="tableName">The fully qualified table name.</param>
    /// <param name="descriptorProto">The serialized protobuf descriptor.</param>
    /// <param name="auth">A reusable authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A stream ready for protobuf ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The descriptor is empty.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    public ProtoZerobusStream CreateProtoStream(string tableName, byte[] descriptorProto, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        return new(CreateStream(new TableProperties(tableName, descriptorProto), auth, NormalizeStreamOptions(options, RecordType.Proto)));
    }

    /// <summary>Creates a protobuf stream asynchronously.</summary>
    /// <param name="tableName">The fully qualified table name.</param>
    /// <param name="descriptorProto">The serialized protobuf descriptor.</param>
    /// <param name="auth">A reusable authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A task yielding a stream ready for protobuf ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The descriptor is empty.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <exception cref="ZerobusException">The stream could not be created.</exception>
    /// <param name="cancellationToken">Checked before dispatch. A scheduled create runs to completion.</param>
    public async Task<ProtoZerobusStream> CreateProtoStreamAsync(string tableName, byte[] descriptorProto, StreamAuth auth, StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        return new(await CreateStreamAsync(new TableProperties(tableName, descriptorProto), auth, NormalizeStreamOptions(options, RecordType.Proto)).ConfigureAwait(false));
    }

    /// <summary>Creates a protobuf stream from a read-only descriptor.</summary>
    public ProtoZerobusStream CreateProtoStream(string tableName, ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth, StreamConfigurationOptions? options = null) =>
        CreateProtoStream(tableName, DescriptorBytes(descriptorProto), auth, options);

    /// <summary>Creates a protobuf stream from a read-only descriptor unless canceled before dispatch.</summary>
    public async Task<ProtoZerobusStream> CreateProtoStreamAsync(string tableName, ReadOnlyMemory<byte> descriptorProto,
        StreamAuth auth, StreamConfigurationOptions? options = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await CreateProtoStreamAsync(tableName, DescriptorBytes(descriptorProto), auth, options, cancellationToken)
            .ConfigureAwait(false);
    }

    private static byte[] DescriptorBytes(ReadOnlyMemory<byte> descriptor)
    {
        if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray(descriptor, out var bytes)
            && bytes.Array is not null && bytes.Count == bytes.Array.Length)
            return bytes.Array;
        return descriptor.ToArray();
    }

    /// <summary>Creates an Avro stream with the supplied table name and JSON writer schema (Beta).</summary>
    public AvroZerobusStream CreateAvroStream(string tableName, string avroSchema, StreamAuth auth,
        StreamConfigurationOptions? options = null) =>
        CreateAvroStream(new TableProperties(tableName) { AvroSchema = avroSchema }, auth, options);

    /// <summary>Creates an Avro stream asynchronously with the supplied table name and JSON writer schema (Beta).</summary>
    /// <remarks>Cancellation is checked before dispatch. A scheduled create runs to completion.</remarks>
    public Task<AvroZerobusStream> CreateAvroStreamAsync(string tableName, string avroSchema, StreamAuth auth,
        StreamConfigurationOptions? options = null, CancellationToken cancellationToken = default) =>
        CreateAvroStreamAsync(new TableProperties(tableName) { AvroSchema = avroSchema }, auth, options, cancellationToken);

    /// <summary>Creates an Avro stream with the given authentication (Beta).</summary>
    /// <remarks>
    /// The writer schema is read from <see cref="TableProperties.AvroSchema"/> and
    /// validated before connecting. Records are pre-encoded Avro binary datums.
    /// Avro streams are ephemeral and require the native <c>avro</c> feature.
    /// <see cref="RecreateStream(AvroZerobusStream)"/> carries the schema over.
    /// </remarks>
    /// <param name="tableProperties">The table and Avro writer schema; no protobuf descriptor.</param>
    /// <param name="auth">A reusable OAuth or headers-provider authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A stream ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentNullException">The table, table name, or authentication is null.</exception>
    /// <exception cref="ArgumentException">The schema is blank or a descriptor is set.</exception>
    /// <exception cref="ZerobusException">The schema is malformed or stream creation fails.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    public AvroZerobusStream CreateAvroStream(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName);
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ValidateAvroStreamConfiguration(tableProperties);
        var nativeOptions = NativeInterop.ConvertConfig(NormalizeStreamOptions(options, RecordType.Avro));
        var sdkPtr = AcquireCreate();
        long ackKey = 0;
        try
        {
            ackKey = AckCallbackRegistry.Register(options?.AckCallback);
            AckCallbackRegistry.Apply(ref nativeOptions, ackKey);
            var ptr = NativeInterop.SdkCreateAvroStreamWithAuth(sdkPtr, tableProperties.TableName, tableProperties.AvroSchema!, auth, ref nativeOptions);
            return new AvroZerobusStream(new ZerobusStream(ptr, ackKey));
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>Creates an Avro stream asynchronously (Beta).</summary>
    /// <param name="tableProperties">The table and Avro writer schema; no protobuf descriptor.</param>
    /// <param name="auth">A reusable authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A task yielding a stream ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentNullException">The table, table name, or authentication is null.</exception>
    /// <exception cref="ArgumentException">The schema is blank or a descriptor is set.</exception>
    /// <exception cref="ZerobusException">The schema is malformed or stream creation fails.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    /// <param name="cancellationToken">Checked before dispatch. A scheduled create runs to completion.</param>
    public async Task<AvroZerobusStream> CreateAvroStreamAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName);
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        return await CreateAvroStreamCoreAsync(tableProperties, auth, options).ConfigureAwait(false);
    }

    private async Task<AvroZerobusStream> CreateAvroStreamCoreAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options)
    {
        ValidateAvroStreamConfiguration(tableProperties);
        var nativeOptions = NativeInterop.ConvertConfig(NormalizeStreamOptions(options, RecordType.Avro));
        var sdkPtr = AcquireCreate();
        long ackKey = 0;
        try
        {
            ackKey = AckCallbackRegistry.Register(options?.AckCallback);
            AckCallbackRegistry.Apply(ref nativeOptions, ackKey);
            var ptr = await NativeInterop.SdkCreateAvroStreamWithAuthAsync(
                sdkPtr, tableProperties.TableName, tableProperties.AvroSchema!, auth, ref nativeOptions).ConfigureAwait(false);
            return new AvroZerobusStream(new ZerobusStream(ptr, ackKey));
        }
        catch
        {
            AckCallbackRegistry.Release(ackKey);
            throw;
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>Use <see cref="CreateStream(TableProperties, StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateStream with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public ZerobusStream CreateStream(TableProperties tableProperties, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return CreateStream(tableProperties, StreamAuth.LegacyOAuth(clientId, clientSecret), options);
    }

    /// <summary>Use <see cref="CreateStream(TableProperties, StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateStream with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public ZerobusStream CreateStreamWithHeadersProvider(TableProperties tableProperties, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return CreateStream(tableProperties, StreamAuth.Headers(headersProvider), options);
    }

    /// <summary>Use <see cref="CreateStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateStreamAsync with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public async Task<ZerobusStream> CreateStreamAsync(TableProperties tableProperties, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return await CreateStreamAsync(tableProperties, StreamAuth.LegacyOAuth(clientId, clientSecret), options).ConfigureAwait(false);
    }

    /// <summary>Use <see cref="CreateStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateStreamAsync with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public async Task<ZerobusStream> CreateStreamWithHeadersProviderAsync(TableProperties tableProperties, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return await CreateStreamAsync(tableProperties, StreamAuth.Headers(headersProvider), options).ConfigureAwait(false);
    }

    /// <summary>Use <see cref="CreateJsonStream(string, StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateJsonStream with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public JsonZerobusStream CreateJsonStream(string tableName, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return CreateJsonStream(tableName, StreamAuth.LegacyOAuth(clientId, clientSecret), options);
    }

    /// <summary>Use <see cref="CreateJsonStream(string, StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateJsonStream with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public JsonZerobusStream CreateJsonStreamWithHeadersProvider(string tableName, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return CreateJsonStream(tableName, StreamAuth.Headers(headersProvider), options);
    }

    /// <summary>Use <see cref="CreateJsonStreamAsync(string, StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateJsonStreamAsync with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public async Task<JsonZerobusStream> CreateJsonStreamAsync(string tableName, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return await CreateJsonStreamAsync(tableName, StreamAuth.LegacyOAuth(clientId, clientSecret), options).ConfigureAwait(false);
    }

    /// <summary>Use <see cref="CreateJsonStreamAsync(string, StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateJsonStreamAsync with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public async Task<JsonZerobusStream> CreateJsonStreamWithHeadersProviderAsync(string tableName, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return await CreateJsonStreamAsync(tableName, StreamAuth.Headers(headersProvider), options).ConfigureAwait(false);
    }

    /// <summary>Use <see cref="CreateProtoStream(string, byte[], StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateProtoStream with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public ProtoZerobusStream CreateProtoStream(string tableName, byte[] descriptorProto, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return CreateProtoStream(tableName, descriptorProto, StreamAuth.LegacyOAuth(clientId, clientSecret), options);
    }

    /// <summary>Use <see cref="CreateProtoStream(string, byte[], StreamAuth, StreamConfigurationOptions?)"/> instead.</summary>
    [Obsolete("Use CreateProtoStream with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public ProtoZerobusStream CreateProtoStreamWithHeadersProvider(string tableName, byte[] descriptorProto, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return CreateProtoStream(tableName, descriptorProto, StreamAuth.Headers(headersProvider), options);
    }

    /// <summary>Use <see cref="CreateProtoStreamAsync(string, byte[], StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateProtoStreamAsync with StreamAuth.OAuth instead; this overload will be removed in 2.0.0.")]
    public async Task<ProtoZerobusStream> CreateProtoStreamAsync(string tableName, byte[] descriptorProto, string clientId, string clientSecret, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return await CreateProtoStreamAsync(tableName, descriptorProto, StreamAuth.LegacyOAuth(clientId, clientSecret), options).ConfigureAwait(false);
    }

    /// <summary>Use <see cref="CreateProtoStreamAsync(string, byte[], StreamAuth, StreamConfigurationOptions?, CancellationToken)"/> instead.</summary>
    [Obsolete("Use CreateProtoStreamAsync with StreamAuth.Headers instead; this method will be removed in 2.0.0.")]
    public async Task<ProtoZerobusStream> CreateProtoStreamWithHeadersProviderAsync(string tableName, byte[] descriptorProto, IHeadersProvider headersProvider, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(headersProvider);
        return await CreateProtoStreamAsync(tableName, descriptorProto, StreamAuth.Headers(headersProvider), options).ConfigureAwait(false);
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
    [Obsolete("Use CreateStream with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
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
    [Obsolete("Use CreateStreamAsync with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
    public async Task<ZerobusStream> CreateStreamWithPersonalAccessTokenAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(token);

        return await CreateStreamWithPersonalAccessTokenCoreAsync(tableProperties, token, options).ConfigureAwait(false);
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
    [Obsolete("Use CreateJsonStream with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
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
    [Obsolete("Use CreateJsonStreamAsync with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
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
    [Obsolete("Use CreateProtoStream with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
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
    [Obsolete("Use CreateProtoStreamAsync with StreamAuth.PersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZB0003")]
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
        TableProperties tableProperties, string token, StreamConfigurationOptions? options) =>
        CreateStream(tableProperties, StreamAuth.PersonalAccessToken(token), options);

    private async Task<ZerobusStream> CreateStreamWithPersonalAccessTokenCoreAsync(
        TableProperties tableProperties, string token, StreamConfigurationOptions? options) =>
        await CreateStreamAsync(tableProperties, StreamAuth.PersonalAccessToken(token), options).ConfigureAwait(false);

    /// <summary>
    /// Recreates a stream from an existing stream.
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
    /// <exception cref="ObjectDisposedException">Thrown if the SDK or source stream has been disposed.</exception>
    public ZerobusStream RecreateStream(ZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var sdkPtr = AcquireCreate();
        try
        {
            return stream.Recreate(streamPtr => NativeInterop.SdkRecreateStream(sdkPtr, streamPtr));
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>
    /// Recreates a stream asynchronously from an existing stream.
    /// </summary>
    public Task<ZerobusStream> RecreateStreamAsync(ZerobusStream stream) =>
        RecreateStreamAsync(stream, CancellationToken.None);

    /// <summary>Cancels before the native replay begins. Once started, replay runs to completion.</summary>
    public async Task<ZerobusStream> RecreateStreamAsync(ZerobusStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var sdkPtr = AcquireCreate();
        try
        {
            return await stream.RecreateAsync(streamPtr => NativeInterop.SdkRecreateStreamAsync(sdkPtr, streamPtr), cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ReleaseCreate();
        }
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
    public Task<JsonZerobusStream> RecreateStreamAsync(JsonZerobusStream stream) =>
        RecreateStreamAsync(stream, CancellationToken.None);

    /// <summary>Cancels before the native replay begins. Once started, replay runs to completion.</summary>
    public async Task<JsonZerobusStream> RecreateStreamAsync(JsonZerobusStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream, cancellationToken).ConfigureAwait(false);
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
    public Task<ProtoZerobusStream> RecreateStreamAsync(ProtoZerobusStream stream) =>
        RecreateStreamAsync(stream, CancellationToken.None);

    /// <summary>Cancels before the native replay begins. Once started, replay runs to completion.</summary>
    public async Task<ProtoZerobusStream> RecreateStreamAsync(ProtoZerobusStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream, cancellationToken).ConfigureAwait(false);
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
    public Task<AvroZerobusStream> RecreateStreamAsync(AvroZerobusStream stream) =>
        RecreateStreamAsync(stream, CancellationToken.None);

    /// <summary>Cancels before the native replay begins. Once started, replay runs to completion.</summary>
    public async Task<AvroZerobusStream> RecreateStreamAsync(AvroZerobusStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        var recreated = await RecreateStreamAsync(stream.InnerStream, cancellationToken).ConfigureAwait(false);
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
        NativeString.Validate(tableProperties.TableName);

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
        NativeString.Validate(tableProperties.TableName);

        if (string.IsNullOrWhiteSpace(tableProperties.AvroSchema))
        {
            throw new ArgumentException(
                "Avro streams require a non-blank TableProperties.AvroSchema with the writer schema. Set it with TableProperties { AvroSchema = schemaJson } or CreateAvroStream(...).",
                nameof(tableProperties));
        }

        NativeString.Validate(tableProperties.AvroSchema);
        if (tableProperties.DescriptorProto is not null)
        {
            throw new ArgumentException(
                "Avro streams cannot specify DescriptorProto. Use TableProperties(tableName) { AvroSchema = schemaJson } or CreateAvroStream(...).",
                nameof(tableProperties));
        }
    }

    // The native SDK must outlive each create or recreate call and callback.
    private IntPtr AcquireCreate()
    {
        StreamMetrics.EnableIfListening();
        lock (_lifetimeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            _activeCreates++;
            return _ptr;
        }
    }

    private void ReleaseCreate()
    {
        lock (_lifetimeLock)
        {
            _activeCreates--;
            if (_activeCreates == 0 && _disposed != 0) Free();
        }
    }

    private void Free()
    {
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr != IntPtr.Zero)
        {
            NativeMethods.SdkFree(ptr);
            _logger?.Dispose();
            _createsDrained?.TrySetResult();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        lock (_lifetimeLock)
        {
            if (_disposed != 0) return;
            _disposed = 1;
            if (_activeCreates == 0) Free();
        }
        GC.SuppressFinalize(this);
    }

    /// <summary>Stops new stream creation and waits for pending creates to release the SDK.</summary>
    /// <remarks>Streams created by this SDK have independent lifetimes and must be disposed separately.</remarks>
    public ValueTask DisposeAsync()
    {
        Dispose();
        lock (_lifetimeLock)
        {
            if (_activeCreates == 0) return ValueTask.CompletedTask;
            _createsDrained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return new ValueTask(_createsDrained.Task);
        }
    }

    /// <summary>Safety-net release of native memory for leaked instances.</summary>
    ~ZerobusSdk() => Free();
}
