#pragma warning disable ZEROBUS0001 // Internal implementation uses the deprecated untyped stream.
using System.Diagnostics;
using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;

namespace Databricks.Zerobus;

/// <summary>
/// The main entry point for interacting with the Zerobus ingestion service.
/// Manages the connection to the Zerobus endpoint and Unity Catalog.
/// </summary>
/// <remarks>
/// <para>
/// This class wraps a native library via P/Invoke and manages the lifecycle
/// of the underlying unmanaged resource. Always dispose when finished.
/// </para>
/// <para>
/// Calls on one instance may run concurrently, so you may create multiple streams from it.
/// A create already admitted when <see cref="Dispose()"/> or <see cref="DisposeAsync()"/>
/// is called keeps the native SDK alive and can complete. Once a sync or async recreate
/// has scheduled native work, disposal does not wait for the replacement to open. A recreate
/// still waiting for its source stream to close fails if the SDK is disposed before scheduling.
/// Streams created before
/// disposal keep working after it. A new stream, or
/// <see cref="RecreateStream(JsonZerobusStream)"/>, after disposal throws
/// <see cref="ObjectDisposedException"/>.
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
///     new TableProperties("catalog.schema.table"),
///     StreamAuth.OAuth(clientId, clientSecret));
/// </code>
/// </example>
public sealed class ZerobusSdk : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private readonly object _lifetimeLock = new();
    private int _activeCreates;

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
    /// Routes the Rust core log events of the whole process to
    /// <paramref name="loggerFactory"/>. Process-wide; the last call wins.
    /// Pass <c>null</c> to unregister; the native side then goes back to
    /// stderr output controlled by <c>RUST_LOG</c>.
    /// </summary>
    /// <remarks>
    /// Do not set the factory per SDK instance or per stream. Native stderr output
    /// and <c>RUST_LOG</c> are off while a factory is set. Unset it before disposal.
    /// When this call returns, the old factory gets no more log calls.
    /// The factory also gets exceptions from <see cref="IAckCallback"/> and
    /// <see cref="IMultiplexedAckCallback"/> methods, as errors
    /// in category <c>Databricks.Zerobus</c>, on the SDK thread that ran the callback.
    /// With no factory set, they go to <see cref="System.Diagnostics.Trace"/>.
    /// Never call this method from a logging provider, while holding a lock the
    /// provider needs, or from a thread the provider waits for.
    /// See the <see href="https://github.com/databricks/zerobus-sdk/blob/main/dotnet/README.md#logging">README logging section</see>
    /// for levels, delivery, lifetime rules, and failure causes.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// Called from a logging provider callback or level probe, or a non-null
    /// factory is set after this load context starts unloading.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// The native library has another ABI version, lacks logging support, or
    /// rejects registration. <see cref="ZerobusException.IsRetryable"/> is false.
    /// See the README for causes that can succeed on a later call.
    /// </exception>
    public static void SetLoggerFactory(ILoggerFactory? loggerFactory) =>
        NativeLogBridge.SetLoggerFactory(loggerFactory);

    /// <summary>
    /// Fetches the table-scoped OAuth token the SDK uses for its streams, e.g. for a Kafka
    /// client's SASL/OAUTHBEARER. Every call mints a new token. Blocks for at most 30 seconds.
    /// </summary>
    /// <exception cref="ZerobusException">
    /// Non-retryable for invalid input, a rejected request, or an incompatible native library ABI.
    /// </exception>
    /// <exception cref="ArgumentException">An argument contains a NUL character.</exception>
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
        ThrowIfHasNul(workspaceUrl, nameof(workspaceUrl));
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));
        ThrowIfHasNul(workspaceId, nameof(workspaceId));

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
    /// <exception cref="ArgumentNullException">A required argument or the table name is null.</exception>
    /// <exception cref="ArgumentException">The table properties or descriptor are invalid, or the table name, client ID or client secret contains a NUL character.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <example>
    /// Replacement:
    /// <code>
    /// using var stream = sdk.CreateJsonStream(
    ///     new TableProperties("catalog.schema.table"),
    ///     StreamAuth.OAuth(clientId, clientSecret));
    /// </code>
    /// </example>
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateJsonStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> or <see cref="CreateProtoStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> with <see cref="StreamAuth.OAuth"/>.</remarks>
    [Obsolete("Use CreateJsonStream or CreateProtoStream with StreamAuth.OAuth(clientId, clientSecret). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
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
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

        return CreateStreamCore(tableProperties, clientId, clientSecret, options);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream asynchronously.
    /// </summary>
    /// <remarks>Deprecated; removed in 2.0.0. Use the typed async create for JSON or protobuf with <see cref="StreamAuth.OAuth"/>.</remarks>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Stream configuration options. Pass <c>null</c> or omit to use defaults.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The table properties or descriptor are invalid, or the table name, client ID or client secret contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateJsonStreamAsync or CreateProtoStreamAsync with StreamAuth.OAuth(clientId, clientSecret). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ZerobusStream> CreateStreamAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

        try
        {
            ValidateStreamConfiguration(tableProperties, options);
        }
        catch (ZerobusException error)
        {
            return Task.FromException<ZerobusStream>(error);
        }

        return CreateStreamCoreAsync(tableProperties, clientId, clientSecret, options, cancellationToken);
    }

    /// <summary>
    /// Creates a JSON-only stream with OAuth 2.0 client credentials authentication.
    /// This factory sets the record type to
    /// <see cref="RecordType.Json"/> automatically and returns a stream wrapper that
    /// exposes JSON ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateJsonStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> with <see cref="StreamAuth.OAuth"/>.</remarks>
    /// <exception cref="ZerobusException">The stream cannot be created.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The table name, client ID or client secret contains a NUL character.</exception>
    [Obsolete("Use CreateJsonStream(new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public JsonZerobusStream CreateJsonStream(
        string tableName,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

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
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateJsonStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions, CancellationToken)"/> with <see cref="StreamAuth.OAuth"/>.</remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The table name, client ID or client secret contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateJsonStreamAsync(new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<JsonZerobusStream> CreateJsonStreamAsync(
        string tableName,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

        var tableProperties = new TableProperties(tableName);
        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Json);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapJsonStreamAsync(CreateStreamCoreAsync(
                tableProperties,
                clientId,
                clientSecret,
                normalizedOptions,
                cancellationToken));
    }

    /// <summary>
    /// Creates a protobuf-only stream with OAuth 2.0 client credentials authentication.
    /// This factory sets the record type to
    /// <see cref="RecordType.Proto"/> automatically and returns a stream wrapper that
    /// exposes protobuf ingest overloads only.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateProtoStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> with <see cref="StreamAuth.OAuth"/>.</remarks>
    /// <exception cref="ZerobusException">The stream cannot be created.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The descriptor is invalid, or the table name, client ID or client secret contains a NUL character.</exception>
    [Obsolete("Use CreateProtoStream(new TableProperties(tableName, descriptorProto), StreamAuth.OAuth(clientId, clientSecret)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ProtoZerobusStream CreateProtoStream(
        string tableName,
        byte[] descriptorProto,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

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
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateProtoStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions, CancellationToken)"/> with <see cref="StreamAuth.OAuth"/>.</remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The descriptor is invalid, or the table name, client ID or client secret contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateProtoStreamAsync(new TableProperties(tableName, descriptorProto), StreamAuth.OAuth(clientId, clientSecret)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ProtoZerobusStream> CreateProtoStreamAsync(
        string tableName,
        byte[] descriptorProto,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        ThrowIfHasNul(clientId, nameof(clientId));
        ThrowIfHasNul(clientSecret, nameof(clientSecret));

        var tableProperties = new TableProperties(tableName, descriptorProto);
        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Proto);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapProtoStreamAsync(CreateStreamCoreAsync(
                tableProperties,
                clientId,
                clientSecret,
                normalizedOptions,
                cancellationToken));
    }

    // Registration does not throw: a stream without metrics still works.
    private static ZerobusStream RegisterMetrics(ZerobusStream stream, string table, StreamConfigurationOptions? options) =>
        RegisterMetrics(stream, table, options?.RecordType ?? RecordType.Proto);

    private static ZerobusStream RegisterMetrics(ZerobusStream stream, string table, RecordType kind)
    {
        stream.RegisterMetrics(table, kind);
        return stream;
    }

    private static ZerobusArrowStream RegisterMetrics(ZerobusArrowStream stream, string table)
    {
        stream.RegisterMetrics(table);
        return stream;
    }

    private ZerobusStream CreateStreamCore(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options)
    {
        // Sync creates only; the async creates share the lease and may run from a callback.
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var lease = new CreateLease(this);
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateStream(
                lease.Pointer,
                tableProperties.TableName,
                tableProperties.DescriptorProto.GetValueOrDefault().Span,
                clientId,
                clientSecret,
                ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    private async Task<ZerobusStream> CreateStreamCoreAsync(
        TableProperties tableProperties,
        string clientId,
        string clientSecret,
        StreamConfigurationOptions? options,
        CancellationToken cancellationToken)
    {
        using var lease = new CreateLease(this);
        cancellationToken.ThrowIfCancellationRequested();
        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        Task<IntPtr> createTask;
        try
        {
            createTask = NativeInterop.SdkCreateStreamAsync(
                    lease.Pointer,
                    tableProperties.TableName,
                    tableProperties.DescriptorProto.GetValueOrDefault().Span,
                    clientId,
                    clientSecret,
                    ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);
        var streamPtr = await AwaitStreamCreationAsync(createTask, cancellationToken, ack).ConfigureAwait(false);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    /// <summary>
    /// Runs <paramref name="release"/> when the native create fails or is canceled. A stream that the
    /// create delivers keeps the reference, also when the caller's wait was canceled.
    /// </summary>
    private static void ReleaseIfCreateFails(Task<IntPtr> createTask, Action release) =>
        _ = createTask.ContinueWith(
            static (t, state) =>
            {
                if (!t.IsCompletedSuccessfully)
                    ((Action)state!)();
            },
            release,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// Awaits a native gRPC create task. A failed create releases <paramref name="ack"/>; a stream that the
    /// caller receives takes over that reference. After a canceled wait, a stream the create still delivers
    /// is disposed with that reference.
    /// </summary>
    private static Task<IntPtr> AwaitStreamCreationAsync(
        Task<IntPtr> createTask,
        CancellationToken cancellationToken,
        AckCallbackRegistration? ack)
    {
        if (ack is not null)
            ReleaseIfCreateFails(createTask, ack.Release);

        return AwaitStreamCreationAsync(
            createTask, cancellationToken, ptr => new ZerobusStream(ptr, ack).DisposeAsync());
    }

    /// <summary>
    /// Awaits a native create task. After a canceled wait, the cancel-path continuation is the only owner of a
    /// stream the create still delivers, and disposes it with <paramref name="dispose"/>.
    /// </summary>
    private static Task<IntPtr> AwaitStreamCreationAsync(
        Task<IntPtr> createTask,
        CancellationToken cancellationToken,
        Func<IntPtr, ValueTask> dispose)
    {
        return cancellationToken.CanBeCanceled
            ? AwaitCancellableStreamCreationAsync(createTask, cancellationToken, dispose)
            : createTask;
    }

    private static async Task<IntPtr> AwaitCancellableStreamCreationAsync(
        Task<IntPtr> createTask,
        CancellationToken cancellationToken,
        Func<IntPtr, ValueTask> dispose)
    {
        try
        {
            return await createTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            _ = createTask.ContinueWith(
                t =>
                {
                    if (t.IsCompletedSuccessfully)
                        _ = DisposeAbandonedStreamAsync(t.Result, dispose);
                    else if (t.IsFaulted)
                        _ = t.Exception;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw;
        }
    }

    private static async Task DisposeAbandonedStreamAsync(IntPtr streamPtr, Func<IntPtr, ValueTask> dispose)
    {
        try
        {
            await dispose(streamPtr).ConfigureAwait(false);
        }
        catch
        {
            // DisposeAsync frees the native stream even when its close fails.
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
    /// <exception cref="ArgumentNullException">A required argument or the table name is null.</exception>
    /// <exception cref="ArgumentException">The table properties or descriptor are invalid, or the table name contains a NUL character.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <example>
    /// Replacement:
    /// <code>
    /// var provider = new CustomHeadersProvider();
    /// using var stream = sdk.CreateJsonStream(
    ///     new TableProperties("catalog.schema.table"),
    ///     StreamAuth.Headers(provider));
    /// </code>
    /// </example>
    /// <remarks>Deprecated; removed in 2.0.0. Use the typed create for JSON or protobuf with <see cref="StreamAuth.Headers"/>.</remarks>
    [Obsolete("Use CreateJsonStream or CreateProtoStream with StreamAuth.Headers(provider). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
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
    /// <remarks>Deprecated; removed in 2.0.0. Use the typed async create for JSON or protobuf with <see cref="StreamAuth.Headers"/>.</remarks>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="headersProvider">Custom implementation of <see cref="IHeadersProvider"/>.</param>
    /// <param name="options">Stream configuration options. Pass <c>null</c> or omit to use defaults.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The table properties or descriptor are invalid, or the table name contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateJsonStreamAsync or CreateProtoStreamAsync with StreamAuth.Headers(provider). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ZerobusStream> CreateStreamWithHeadersProviderAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(headersProvider);

        try
        {
            ValidateStreamConfiguration(tableProperties, options);
        }
        catch (ZerobusException error)
        {
            return Task.FromException<ZerobusStream>(error);
        }

        return CreateStreamWithHeadersProviderCoreAsync(tableProperties, headersProvider, options, cancellationToken);
    }

    /// <summary>
    /// Creates a JSON-only stream using a custom headers provider.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateJsonStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> with <see cref="StreamAuth.Headers"/>.</remarks>
    /// <exception cref="ZerobusException">The stream cannot be created.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The table name contains a NUL character.</exception>
    [Obsolete("Use CreateJsonStream(new TableProperties(tableName), StreamAuth.Headers(headersProvider)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public JsonZerobusStream CreateJsonStreamWithHeadersProvider(
        string tableName,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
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
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateJsonStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions, CancellationToken)"/> with <see cref="StreamAuth.Headers"/>.</remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The table name contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateJsonStreamAsync(new TableProperties(tableName), StreamAuth.Headers(headersProvider)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<JsonZerobusStream> CreateJsonStreamWithHeadersProviderAsync(
        string tableName,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(headersProvider);

        var tableProperties = new TableProperties(tableName);
        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Json);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapJsonStreamAsync(CreateStreamWithHeadersProviderCoreAsync(
                tableProperties,
                headersProvider,
                normalizedOptions,
                cancellationToken));
    }

    /// <summary>
    /// Creates a protobuf-only stream using a custom headers provider.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateProtoStream(TableProperties, StreamAuth, StreamConfigurationOptions)"/> with <see cref="StreamAuth.Headers"/>.</remarks>
    /// <exception cref="ZerobusException">The stream cannot be created.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    /// <exception cref="ArgumentException">The descriptor is invalid, or the table name contains a NUL character.</exception>
    [Obsolete("Use CreateProtoStream(new TableProperties(tableName, descriptorProto), StreamAuth.Headers(headersProvider)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ProtoZerobusStream CreateProtoStreamWithHeadersProvider(
        string tableName,
        byte[] descriptorProto,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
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
    /// <remarks>Deprecated; removed in 2.0.0. Use <see cref="CreateProtoStreamAsync(TableProperties, StreamAuth, StreamConfigurationOptions, CancellationToken)"/> with <see cref="StreamAuth.Headers"/>.</remarks>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="descriptorProto">Serialized protobuf descriptor for the target table schema.</param>
    /// <param name="headersProvider">Custom authentication headers provider.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The descriptor is invalid, or the table name contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateProtoStreamAsync(new TableProperties(tableName, descriptorProto), StreamAuth.Headers(headersProvider)). This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ProtoZerobusStream> CreateProtoStreamWithHeadersProviderAsync(
        string tableName,
        byte[] descriptorProto,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableName);
        ThrowIfHasNul(tableName, nameof(tableName), "TableName");
        ArgumentNullException.ThrowIfNull(descriptorProto);
        ArgumentNullException.ThrowIfNull(headersProvider);

        var tableProperties = new TableProperties(tableName, descriptorProto);
        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Proto);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapProtoStreamAsync(CreateStreamWithHeadersProviderCoreAsync(
                tableProperties,
                headersProvider,
                normalizedOptions,
                cancellationToken));
    }

    private ZerobusStream CreateStreamWithHeadersProviderCore(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options)
    {
        // Sync creates only; the async creates share the lease and may run from a callback.
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var lease = new CreateLease(this);
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);

        // Create the callback bridge that the native code will invoke. The bridge
        // holds both delegate instances, so rooting the bridge keeps their native
        // thunks alive.
        var bridge = new HeadersProviderBridge(headersProvider);

        // Ownership transfer: the GCHandle to the bridge is handed to the FFI as
        // user_data. The FFI releases it via the free callback (NativeFree)
        // exactly once — after any in-flight GetHeaders or GetHeadersAsync call has
        // returned — which closes the recovery-vs-teardown use-after-free. The stream therefore
        // owns nothing and never frees this handle itself.
        var tableName = tableProperties.TableName;
        var descriptorProto = tableProperties.DescriptorProto.GetValueOrDefault().Span;
        var handlePtr = HeadersProviderBridge.AllocHandle(bridge);
        AckCallbackRegistration? ack;
        try
        {
            ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);
        }
        catch
        {
            // The provider handle has not transferred to the FFI yet.
            HeadersProviderBridge.NativeFree(handlePtr);
            throw;
        }

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateStreamWithHeadersProvider(
                lease.Pointer,
                tableName,
                descriptorProto,
                bridge.Callback,
                handlePtr,
                bridge.FreeCallback,
                ref nativeOpts);
            GC.KeepAlive(this);
            GC.KeepAlive(tableProperties);
        }
        catch
        {
            // On a thrown failure the FFI owns and frees the handle (the provider
            // is built before any fallible work), possibly after this call
            // returns — do NOT free it here (double-free).
            ack?.Release();
            throw;
        }

        // The FFI owns the provider handle now; the stream keeps no reference.
        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    private async Task<ZerobusStream> CreateStreamWithHeadersProviderCoreAsync(
        TableProperties tableProperties,
        IHeadersProvider headersProvider,
        StreamConfigurationOptions? options,
        CancellationToken cancellationToken)
    {
        using var lease = new CreateLease(this);
        cancellationToken.ThrowIfCancellationRequested();
        var nativeOpts = NativeInterop.ConvertConfig(options);

        var bridge = new HeadersProviderBridge(headersProvider);

        var tableName = tableProperties.TableName;
        var descriptorProto = tableProperties.DescriptorProto.GetValueOrDefault().Span;
        var handlePtr = HeadersProviderBridge.AllocHandle(bridge);
        AckCallbackRegistration? ack;
        try
        {
            ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);
        }
        catch
        {
            // The provider handle has not transferred to the FFI yet.
            HeadersProviderBridge.NativeFree(handlePtr);
            throw;
        }

        // Ownership transfer point: this call hands the bridge GCHandle to the
        // FFI as user_data. The native side invokes the free callback after the
        // last callback returns, which can be after a failed create returns.
        Task<IntPtr> createTask;
        try
        {
            createTask = NativeInterop.SdkCreateStreamWithHeadersProviderAsync(
                    lease.Pointer,
                    tableName,
                    descriptorProto,
                    bridge.Callback,
                    handlePtr,
                    bridge.FreeCallback,
                    nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);
        var streamPtr = await AwaitStreamCreationAsync(createTask, cancellationToken, ack).ConfigureAwait(false);

        // The FFI owns the provider handle now; the stream keeps no reference.
        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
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
    /// <para>Deprecated; removed in 2.0.0. Use CreateJsonStreamWithPersonalAccessToken or CreateProtoStreamWithPersonalAccessToken.</para>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="tableProperties"/> does not match the stream's
    /// <see cref="StreamConfigurationOptions.RecordType"/>: a JSON stream with a
    /// <see cref="TableProperties.DescriptorProto"/>, or a protobuf stream without one (an empty
    /// one counts as none), or if its table name or <paramref name="token"/> contains a NUL character.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateJsonStreamWithPersonalAccessToken(
    ///     new TableProperties("catalog.schema.table"),
    ///     token);
    /// </code>
    /// </example>
    [Obsolete("Use CreateJsonStreamWithPersonalAccessToken or CreateProtoStreamWithPersonalAccessToken. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ZerobusStream CreateStreamWithPersonalAccessToken(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));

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
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <remarks>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks/para[position() &lt; 3]"/>
    /// <para>Deprecated; removed in 2.0.0. Use CreateJsonStreamWithPersonalAccessTokenAsync or CreateProtoStreamWithPersonalAccessTokenAsync.</para>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown if <paramref name="tableProperties"/> does not match the stream's
    /// <see cref="StreamConfigurationOptions.RecordType"/>: a JSON stream with a
    /// <see cref="TableProperties.DescriptorProto"/>, or a protobuf stream without one (an empty
    /// one counts as none), or if its table name or <paramref name="token"/> contains a NUL character.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    [Obsolete("Use CreateJsonStreamWithPersonalAccessTokenAsync or CreateProtoStreamWithPersonalAccessTokenAsync. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ZerobusStream> CreateStreamWithPersonalAccessTokenAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));

        try
        {
            ValidateStreamConfiguration(tableProperties, options);
        }
        catch (ZerobusException error)
        {
            return Task.FromException<ZerobusStream>(error);
        }

        return CreateStreamWithPersonalAccessTokenCoreAsync(tableProperties, token, options, cancellationToken);
    }

    /// <summary>
    /// Creates a JSON-only stream authenticated with a Databricks personal access token (PAT).
    /// This factory sets the record type to
    /// <see cref="RecordType.Json"/> automatically and returns a stream wrapper that
    /// exposes JSON ingest overloads only.
    /// </summary>
    /// <param name="tableProperties">The target table. JSON streams reject a descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <remarks>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks/para[position() &lt; 3]"/>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ArgumentException">JSON streams reject a table descriptor, or a table name or token with a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateJsonStreamWithPersonalAccessToken(
    ///     new TableProperties("catalog.schema.table"),
    ///     token);
    /// </code>
    /// </example>
    public JsonZerobusStream CreateJsonStreamWithPersonalAccessToken(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));

        var stream = CreateStreamWithPersonalAccessTokenCore(
            tableProperties,
            token,
            NormalizeStreamOptions(options, RecordType.Json));

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Creates a JSON-only stream authenticated with a Databricks personal access token (PAT)
    /// asynchronously.
    /// </summary>
    /// <param name="tableProperties">The target table. JSON streams reject a descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <remarks>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks/para[position() &lt; 3]"/>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentException">JSON streams reject a table descriptor, or a table name or token with a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    public Task<JsonZerobusStream> CreateJsonStreamWithPersonalAccessTokenAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));

        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Json);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapJsonStreamAsync(CreateStreamWithPersonalAccessTokenCoreAsync(
                tableProperties,
                token,
                normalizedOptions,
                cancellationToken));
    }

    /// <summary>
    /// Creates a protobuf-only stream authenticated with a Databricks personal access token (PAT).
    /// This factory sets the record type to
    /// <see cref="RecordType.Proto"/> automatically and returns a stream wrapper that
    /// exposes protobuf ingest overloads only.
    /// </summary>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <remarks>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks/para[position() &lt; 3]"/>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The descriptor is missing or empty, or the table name or token contains a NUL character.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using var stream = sdk.CreateProtoStreamWithPersonalAccessToken(
    ///     new TableProperties("catalog.schema.table", descriptorProto),
    ///     token);
    /// </code>
    /// </example>
    public ProtoZerobusStream CreateProtoStreamWithPersonalAccessToken(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));

        var stream = CreateStreamWithPersonalAccessTokenCore(
            tableProperties,
            token,
            NormalizeStreamOptions(options, RecordType.Proto));

        return new ProtoZerobusStream(stream);
    }

    /// <summary>
    /// Creates a protobuf-only stream authenticated with a Databricks personal access token (PAT)
    /// asynchronously.
    /// </summary>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="token">Personal access token created with the <c>zerobus</c> API scope.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <remarks>
    /// <inheritdoc cref="CreateStreamWithPersonalAccessToken(TableProperties, string, StreamConfigurationOptions?)" path="/remarks/para[position() &lt; 3]"/>
    /// </remarks>
    /// <exception cref="ArgumentNullException">
    /// Thrown if <paramref name="tableProperties"/>, its table name, or <paramref name="token"/> is <c>null</c>.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The descriptor is missing or empty, or the table name or token contains a NUL character.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (empty or rejected token, invalid table, network issues, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    public Task<ProtoZerobusStream> CreateProtoStreamWithPersonalAccessTokenAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(token);
        ThrowIfHasNul(token, nameof(token));

        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Proto);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapProtoStreamAsync(CreateStreamWithPersonalAccessTokenCoreAsync(
                tableProperties,
                token,
                normalizedOptions,
                cancellationToken));
    }

    private ZerobusStream CreateStreamWithPersonalAccessTokenCore(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options)
    {
        // Sync creates only; the async creates share the lease and may run from a callback.
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var lease = new CreateLease(this);
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateStreamWithPersonalAccessToken(
                lease.Pointer,
                tableProperties.TableName,
                tableProperties.DescriptorProto.GetValueOrDefault().Span,
                token,
                ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    private async Task<ZerobusStream> CreateStreamWithPersonalAccessTokenCoreAsync(
        TableProperties tableProperties,
        string token,
        StreamConfigurationOptions? options,
        CancellationToken cancellationToken)
    {
        using var lease = new CreateLease(this);
        cancellationToken.ThrowIfCancellationRequested();
        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        Task<IntPtr> createTask;
        try
        {
            createTask = NativeInterop.SdkCreateStreamWithPersonalAccessTokenAsync(
                    lease.Pointer,
                    tableProperties.TableName,
                    tableProperties.DescriptorProto.GetValueOrDefault().Span,
                    token,
                    ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);
        var streamPtr = await AwaitStreamCreationAsync(createTask, cancellationToken, ack).ConfigureAwait(false);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    /// <summary>
    /// Creates a new JSON or Protocol Buffer stream that authenticates with
    /// <paramref name="auth"/>.
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// A JSON stream has a descriptor, a protobuf stream has no descriptor or an empty one, or
    /// the table name contains a NUL character.
    /// The default record type is protobuf.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    /// <example>
    /// <code>
    /// using System;
    /// using Databricks.Zerobus;
    ///
    /// var endpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")!;
    /// var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")!;
    /// var table = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")!;
    /// var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")!;
    /// var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")!;
    /// using var sdk = ZerobusSdk.CreateBuilder().Endpoint(endpoint).UnityCatalogUrl(workspaceUrl).Build();
    /// using var stream = sdk.CreateJsonStream(new TableProperties(table),
    ///     StreamAuth.OAuth(clientId, clientSecret));
    /// foreach (var record in new[] { "{\"message\":\"hello\"}" })
    ///     stream.IngestRecord(record);
    /// stream.Flush();
    /// </code>
    /// </example>
    /// <remarks>Deprecated; removed in 2.0.0. Use CreateJsonStream or CreateProtoStream.</remarks>
    [Obsolete("Use CreateJsonStream or CreateProtoStream. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ZerobusStream CreateStream(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);

        return CreateStreamWithAuthCore(tableProperties, auth, options);
    }

    /// <summary>
    /// Asynchronously creates a new JSON or Protocol Buffer stream that
    /// authenticates with <paramref name="auth"/>.
    /// </summary>
    /// <param name="tableProperties">Table properties including name and optional protobuf descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">
    /// Stream configuration options. Pass <c>null</c> or omit to use defaults.
    /// </param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="ZerobusStream"/>.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// A JSON stream has a descriptor, a protobuf stream has no descriptor or an empty one, or
    /// the table name contains a NUL character.
    /// The default record type is protobuf.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use CreateJsonStreamAsync or CreateProtoStreamAsync.</remarks>
    [Obsolete("Use CreateJsonStreamAsync or CreateProtoStreamAsync. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ZerobusStream> CreateStreamAsync(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        try
        {
            ValidateStreamConfiguration(tableProperties, options);
        }
        catch (ZerobusException error)
        {
            return Task.FromException<ZerobusStream>(error);
        }

        return CreateStreamWithAuthCoreAsync(tableProperties, auth, options, cancellationToken);
    }

    /// <summary>
    /// Creates a JSON-only stream that authenticates with <paramref name="auth"/>.
    /// This factory sets the record type to
    /// <see cref="RecordType.Json"/> automatically.
    /// </summary>
    /// <param name="tableProperties">The target table. JSON streams reject a descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="JsonZerobusStream"/> ready for JSON ingestion.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">JSON streams reject a table descriptor or a table name with a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public JsonZerobusStream CreateJsonStream(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(auth);

        var stream = CreateStreamWithAuthCore(
            tableProperties,
            auth,
            NormalizeStreamOptions(options, RecordType.Json));

        return new JsonZerobusStream(stream);
    }

    /// <summary>
    /// Asynchronously creates a JSON-only stream that authenticates with
    /// <paramref name="auth"/>. This factory sets
    /// the record type to
    /// <see cref="RecordType.Json"/> automatically.
    /// </summary>
    /// <param name="tableProperties">The target table. JSON streams reject a descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="JsonZerobusStream"/>.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentException">JSON streams reject a table descriptor or a table name with a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    public Task<JsonZerobusStream> CreateJsonStreamAsync(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(auth);

        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Json);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapJsonStreamAsync(CreateStreamWithAuthCoreAsync(
                tableProperties,
                auth,
                normalizedOptions,
                cancellationToken));
    }

    /// <summary>
    /// Creates a protobuf-only stream that authenticates with <paramref name="auth"/>.
    /// This factory sets the record type to
    /// <see cref="RecordType.Proto"/> automatically.
    /// </summary>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <returns>A new <see cref="ProtoZerobusStream"/> ready for protobuf ingestion.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">The descriptor is missing or empty, or the table name contains a NUL character.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public ProtoZerobusStream CreateProtoStream(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(auth);

        var stream = CreateStreamWithAuthCore(
            tableProperties,
            auth,
            NormalizeStreamOptions(options, RecordType.Proto));

        return new ProtoZerobusStream(stream);
    }

    /// <summary>
    /// Asynchronously creates a protobuf-only stream that authenticates with
    /// <paramref name="auth"/>. This factory sets
    /// the record type to
    /// <see cref="RecordType.Proto"/> automatically.
    /// </summary>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration overrides.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="ProtoZerobusStream"/>.</returns>
    /// <exception cref="ZerobusException">
    /// Thrown if the stream cannot be created (auth failure, invalid table, etc.).
    /// The returned task reports this error.
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentException">The descriptor is missing or empty, or the table name contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// A value in <paramref name="options"/> is out of range.
    /// Thrown at the call.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    public Task<ProtoZerobusStream> CreateProtoStreamAsync(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(auth);

        var normalizedOptions = NormalizeStreamOptions(options, RecordType.Proto);
        ValidateStreamConfiguration(tableProperties, normalizedOptions);
        return WrapProtoStreamAsync(CreateStreamWithAuthCoreAsync(
                tableProperties,
                auth,
                normalizedOptions,
                cancellationToken));
    }

    /// <summary>Creates a multiplexed JSON stream (Beta).</summary>
    /// <remarks>
    /// Beta: this API may change in a minor release. Ingest calls go round-robin across
    /// sub-streams. Records are ordered within a sub-stream, not across them.
    /// Creation is all-or-nothing. With more than one sub-stream, each open starts after its
    /// own random delay of up to one second; that bound is on the start, not the total create time.
    /// With headers authentication, one provider serves all lanes and its calls are serialized;
    /// their time counts against each open timeout. Keep the provider fast and do not
    /// call the authenticated stream from the provider.
    /// </remarks>
    /// <param name="tableProperties">The target table; a descriptor is not allowed.</param>
    /// <param name="auth">Authentication for all sub-streams.</param>
    /// <param name="streamCount">Number of sub-streams, from 1 to 64.</param>
    /// <param name="options">Optional settings. The inflight budget is shared across sub-streams.</param>
    /// <returns>A JSON multiplexed stream.</returns>
    /// <exception cref="ArgumentException">The table or options are invalid.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The stream count or an option is out of range.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed.</exception>
    /// <exception cref="ZerobusException">
    /// A sub-stream could not be opened, or the call ran from a mux headers provider,
    /// a mux ack callback or an <see cref="IAckCallback"/> method
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public JsonZerobusMultiplexedStream CreateJsonMultiplexedStream(
        TableProperties tableProperties, StreamAuth auth, int streamCount, MultiplexedStreamOptions? options = null)
    {
        // Only the sync creates are rejected from a mux callback; the async ones may
        // start there.
        MultiplexedCallbackScope.ThrowIfInCallback();
        var nativeOpts = CheckMultiplexedCreate(tableProperties, auth, streamCount, options, RecordType.Json);
        var inner = new ZerobusMultiplexedStream();
        var stream = new JsonZerobusMultiplexedStream(inner);
        CreateMultiplexedStreamCore(inner, tableProperties, auth, streamCount, ref nativeOpts, options?.AckCallback);
        return stream;
    }

    /// <summary>Creates a multiplexed Protocol Buffer stream (Beta).</summary>
    /// <remarks>See <see cref="CreateJsonMultiplexedStream"/> for lifecycle and ordering.</remarks>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="auth">Authentication for all sub-streams.</param>
    /// <param name="streamCount">Number of sub-streams, from 1 to 64.</param>
    /// <param name="options">Optional settings. The inflight budget is shared across sub-streams.</param>
    /// <returns>A protobuf multiplexed stream.</returns>
    /// <exception cref="ArgumentException">The table or options are invalid.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The stream count or an option is out of range.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed.</exception>
    /// <exception cref="ZerobusException">
    /// A sub-stream could not be opened, or the call ran from a mux headers provider,
    /// a mux ack callback or an <see cref="IAckCallback"/> method
    /// (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>).
    /// </exception>
    public ProtoZerobusMultiplexedStream CreateProtoMultiplexedStream(
        TableProperties tableProperties, StreamAuth auth, int streamCount, MultiplexedStreamOptions? options = null)
    {
        // Only the sync creates are rejected from a mux callback; the async ones may
        // start there.
        MultiplexedCallbackScope.ThrowIfInCallback();
        var nativeOpts = CheckMultiplexedCreate(tableProperties, auth, streamCount, options, RecordType.Proto);
        var inner = new ZerobusMultiplexedStream();
        var stream = new ProtoZerobusMultiplexedStream(inner);
        CreateMultiplexedStreamCore(inner, tableProperties, auth, streamCount, ref nativeOpts, options?.AckCallback);
        return stream;
    }

    private CStreamConfigurationOptions CheckMultiplexedCreate(
        TableProperties table, StreamAuth auth, int streamCount, MultiplexedStreamOptions? options, RecordType type)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        // The callback check lives only in the sync create factories: an async
        // create may start inside a mux callback.
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(table.TableName, nameof(table));
        // Unlike the ordinary creates, this one also rejects a table name that is
        // only whitespace.
        ArgumentException.ThrowIfNullOrWhiteSpace(table.TableName, nameof(table));
        ArgumentNullException.ThrowIfNull(auth);
        if (streamCount is < 1 or > 64)
            throw new ArgumentOutOfRangeException(nameof(streamCount), streamCount, "streamCount must be between 1 and 64");
        var streamOptions = NormalizeStreamOptions(options?.Options, type);
        ValidateStreamConfiguration(table, streamOptions);
        if (streamOptions.AckCallback is not null)
            throw new ArgumentException(
                "StreamConfigurationOptions.AckCallback is only for ordinary streams; " +
                "use MultiplexedStreamOptions.AckCallback for a multiplexed stream.", nameof(options));
        // One check for the shared budget: the managed value must cover every
        // sub-stream before the native call, and the converted value again (it
        // can also be the native default when the caller set none).
        ValidateMuxMaxInflight(streamOptions.MaxInflightRequests, streamCount);
        var nativeOpts = NativeInterop.ConvertConfig(streamOptions);
        ValidateMuxMaxInflight(nativeOpts.MaxInflightRequests, streamCount);
        return nativeOpts;
    }

    private static void ValidateMuxMaxInflight(ulong? maxInflightRequests, int streamCount)
    {
        if (maxInflightRequests is { } value && value < (ulong)streamCount)
            throw new ArgumentException("MaxInflightRequests must be at least streamCount.", "options");
    }

    private void CreateMultiplexedStreamCore(
        ZerobusMultiplexedStream inner, TableProperties table, StreamAuth auth, int streamCount,
        ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback)
    {
        using var lease = new CreateLease(this);
        var ptr = NativeInterop.SdkCreateMultiplexedStream(lease.Pointer, table.TableName,
            table.DescriptorProto.GetValueOrDefault().Span, auth, streamCount, ref options, callback);
        inner.Initialize(ptr);
        GC.KeepAlive(this);
        GC.KeepAlive(table);
    }

    /// <summary>Creates a multiplexed JSON stream asynchronously (Beta).</summary>
    /// <param name="tableProperties">The target table; a descriptor is not allowed.</param>
    /// <param name="auth">Authentication for every sub-stream.</param>
    /// <param name="streamCount">Number of sub-streams, from 1 to 64.</param>
    /// <param name="options">Optional settings. The in-flight budget is shared across sub-streams.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native create. A stream delivered after cancellation is closed and freed.</param>
    /// <exception cref="ArgumentException">A null or invalid argument, stream count, or option; the task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ZerobusException">The native create fails.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<JsonZerobusMultiplexedStream> CreateJsonMultiplexedStreamAsync(
        TableProperties tableProperties, StreamAuth auth, int streamCount,
        MultiplexedStreamOptions? options = null, CancellationToken cancellationToken = default)
    {
        CStreamConfigurationOptions nativeOptions;
        try
        {
            nativeOptions = CheckMultiplexedCreate(tableProperties, auth, streamCount, options, RecordType.Json);
        }
        catch (ArgumentException error)
        {
            return Task.FromException<JsonZerobusMultiplexedStream>(error);
        }
        return CreateMultiplexedStreamAsync(tableProperties, auth, streamCount, options, nativeOptions,
            inner => new JsonZerobusMultiplexedStream(inner), cancellationToken);
    }

    /// <summary>Creates a multiplexed Protocol Buffer stream asynchronously (Beta).</summary>
    /// <param name="tableProperties">The target table and its non-empty descriptor.</param>
    /// <param name="auth">Authentication for every sub-stream.</param>
    /// <param name="streamCount">Number of sub-streams, from 1 to 64.</param>
    /// <param name="options">Optional settings. The in-flight budget is shared across sub-streams.</param>
    /// <param name="cancellationToken">Cancels the wait, not the native create. A stream delivered after cancellation is closed and freed.</param>
    /// <exception cref="ArgumentException">A null or invalid argument, descriptor, stream count, or option; the task faults with it.</exception>
    /// <exception cref="ObjectDisposedException">The SDK is disposed; thrown at the call.</exception>
    /// <exception cref="ZerobusException">The native create fails.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    public Task<ProtoZerobusMultiplexedStream> CreateProtoMultiplexedStreamAsync(
        TableProperties tableProperties, StreamAuth auth, int streamCount,
        MultiplexedStreamOptions? options = null, CancellationToken cancellationToken = default)
    {
        CStreamConfigurationOptions nativeOptions;
        try
        {
            nativeOptions = CheckMultiplexedCreate(tableProperties, auth, streamCount, options, RecordType.Proto);
        }
        catch (ArgumentException error)
        {
            return Task.FromException<ProtoZerobusMultiplexedStream>(error);
        }
        return CreateMultiplexedStreamAsync(tableProperties, auth, streamCount, options, nativeOptions,
            inner => new ProtoZerobusMultiplexedStream(inner), cancellationToken);
    }

    private async Task<T> CreateMultiplexedStreamAsync<T>(
        TableProperties table, StreamAuth auth, int streamCount,
        MultiplexedStreamOptions? options, CStreamConfigurationOptions nativeOptions,
        Func<ZerobusMultiplexedStream, T> wrap, CancellationToken cancellationToken)
        where T : TypedZerobusMultiplexedStream
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inner = new ZerobusMultiplexedStream();
        var stream = wrap(inner);
        Task<IntPtr> create;
        try
        {
            create = CreateMultiplexedStreamCoreAsync(
                table, auth, streamCount, ref nativeOptions, options?.AckCallback);
        }
        catch
        {
            GC.SuppressFinalize(inner);
            throw;
        }

        IntPtr ptr;
        try
        {
            ptr = await create.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The native create continues after the caller stops waiting. The cleanup
            // must not inherit a mux callback scope from an async headers provider, or its
            // Dispose is rejected and the handle leaks; suppressing the flow runs it without one.
            using (ExecutionContext.SuppressFlow())
                _ = Task.Run(() => DisposeCanceledMultiplexedCreateAsync(create, inner));
            throw;
        }
        inner.Initialize(ptr);
        GC.KeepAlive(this);
        GC.KeepAlive(table);
        return stream;
    }

    private Task<IntPtr> CreateMultiplexedStreamCoreAsync(
        TableProperties table, StreamAuth auth, int streamCount,
        ref CStreamConfigurationOptions options, IMultiplexedAckCallback? callback)
    {
        // The lease keeps the native SDK alive until the native create completes,
        // and rejects creates after Dispose.
        var sdkPtr = AcquireCreate();
        Task<IntPtr> create;
        try
        {
            create = NativeInterop.SdkCreateMultiplexedStreamAsync(
                sdkPtr, table.TableName, table.DescriptorProto.GetValueOrDefault().Span,
                auth, streamCount, ref options, callback);
        }
        catch
        {
            ReleaseCreate();
            throw;
        }
        return ReleaseSdkAfterCreateAsync(create, table);
    }

    private async Task<IntPtr> ReleaseSdkAfterCreateAsync(Task<IntPtr> create, TableProperties table)
    {
        try
        {
            var ptr = await create.ConfigureAwait(false);
            GC.KeepAlive(table);
            GC.KeepAlive(this);
            return ptr;
        }
        finally { ReleaseCreate(); }
    }

    private static async Task DisposeCanceledMultiplexedCreateAsync(
        Task<IntPtr> create, ZerobusMultiplexedStream inner)
    {
        IntPtr ptr;
        try { ptr = await create.ConfigureAwait(false); }
        catch { return; }
        try
        {
            inner.Initialize(ptr);
            inner.Dispose();
        }
        catch (Exception ex)
        {
            try { Trace.TraceError($"Zerobus: canceled multiplexed stream create cleanup failed: {ex}"); }
            catch { /* A trace listener must not fault this cleanup task. */ }
        }
    }

    /// <summary>
    /// Creates an Arrow Flight stream that ingests Arrow IPC record batches.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>Personal access token auth is rejected; see <see cref="ZerobusArrowStream"/>.</para>
    /// <para>The stream reports the Arrow event counters only if a listener for
    /// <see cref="ZerobusMetrics.MeterName"/> is enabled when it is created. The gauges and errors
    /// counter need no listener at create. See <see cref="ZerobusMetrics"/>.</para>
    /// </remarks>
    /// <param name="tableProperties">The target table and its schema IPC bytes.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration. <c>null</c> uses the native defaults.</param>
    /// <returns>A new <see cref="ZerobusArrowStream"/> ready for IPC ingestion.</returns>
    /// <exception cref="ZerobusException">The stream cannot be created (auth failure, invalid schema, unreachable server, etc.), or the native library rejects an option such as <see cref="ArrowStreamConfigurationOptions.MaxInflightBatches"/>.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null.</exception>
    /// <exception cref="ArgumentException">The schema is empty, or the table name contains a NUL character.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed.</exception>
    public ZerobusArrowStream CreateArrowStream(
        ArrowTableProperties tableProperties,
        StreamAuth auth,
        ArrowStreamConfigurationOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        MultiplexedCallbackScope.ThrowIfInCallback();
        ValidateArrowStream(tableProperties, auth, options);

        using var lease = new CreateLease(this);
        var nativeOpts = NativeArrowInterop.ConvertConfig(options);
        var stats = StreamStatRecorder.TryCreate(tableProperties.TableName);
        NativeArrowInterop.AttachStats(ref nativeOpts, stats);
        IntPtr streamPtr;
        try
        {
            streamPtr = NativeArrowInterop.CreateStreamWithAuth(
                lease.Pointer, tableProperties.TableName, tableProperties.SchemaIpc.Span, auth, ref nativeOpts);
        }
        catch
        {
            stats?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);

        return RegisterMetrics(new ZerobusArrowStream(streamPtr, stats), tableProperties.TableName);
    }

    /// <inheritdoc cref="CreateArrowStream" path="/*[not(self::exception or self::returns or self::param)]"/>
    /// <param name="tableProperties">The target table and its schema IPC bytes.</param>
    /// <param name="auth">How the stream authenticates.</param>
    /// <param name="options">Optional stream configuration. <c>null</c> uses the native defaults.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with a new <see cref="ZerobusArrowStream"/>.</returns>
    /// <exception cref="ZerobusException">The returned task reports a create failure, including an option the native library rejects, such as <see cref="ArrowStreamConfigurationOptions.MaxInflightBatches"/>.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="tableProperties"/>, its table name, or <paramref name="auth"/> is null. Thrown at the call.</exception>
    /// <exception cref="ArgumentException">The schema is empty, or the table name contains a NUL character. Thrown at the call.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A value in <paramref name="options"/> is out of range. Thrown at the call.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the SDK has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues, and a stream it delivers is disposed.</exception>
    public Task<ZerobusArrowStream> CreateArrowStreamAsync(
        ArrowTableProperties tableProperties,
        StreamAuth auth,
        ArrowStreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ValidateArrowStream(tableProperties, auth, options);
        return CreateArrowStreamCoreAsync(tableProperties, auth, options, cancellationToken);
    }

    private async Task<ZerobusArrowStream> CreateArrowStreamCoreAsync(
        ArrowTableProperties tableProperties,
        StreamAuth auth,
        ArrowStreamConfigurationOptions? options,
        CancellationToken cancellationToken)
    {
        using var lease = new CreateLease(this);
        cancellationToken.ThrowIfCancellationRequested();
        var nativeOpts = NativeArrowInterop.ConvertConfig(options);
        var stats = StreamStatRecorder.TryCreate(tableProperties.TableName);
        NativeArrowInterop.AttachStats(ref nativeOpts, stats);

        Task<IntPtr> createTask;
        try
        {
            createTask = NativeArrowInterop.CreateStreamWithAuthAsync(
                lease.Pointer, tableProperties.TableName, tableProperties.SchemaIpc.Span, auth, ref nativeOpts);
        }
        catch
        {
            stats?.Release();
            throw;
        }
        // A failed create delivers no stream, so it drops the creating reference here. A stream that the
        // create delivers takes that reference, also when the wait was canceled.
        if (stats is not null)
            ReleaseIfCreateFails(createTask, stats.Release);
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);
        var streamPtr = await AwaitStreamCreationAsync(
            createTask, cancellationToken, ptr => new ZerobusArrowStream(ptr, stats).DisposeAsync()).ConfigureAwait(false);

        return RegisterMetrics(new ZerobusArrowStream(streamPtr, stats), tableProperties.TableName);
    }

    private ZerobusStream CreateStreamWithAuthCore(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options)
    {
        // Sync creates only; the async creates share the lease and may run from a callback.
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var lease = new CreateLease(this);
        ValidateStreamConfiguration(tableProperties, options);

        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        IntPtr streamPtr;
        try
        {
            streamPtr = NativeInterop.SdkCreateStreamWithAuth(
                lease.Pointer,
                tableProperties.TableName,
                tableProperties.DescriptorProto.GetValueOrDefault().Span,
                auth,
                ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    private async Task<ZerobusStream> CreateStreamWithAuthCoreAsync(
        TableProperties tableProperties,
        StreamAuth auth,
        StreamConfigurationOptions? options,
        CancellationToken cancellationToken)
    {
        using var lease = new CreateLease(this);
        cancellationToken.ThrowIfCancellationRequested();
        var nativeOpts = NativeInterop.ConvertConfig(options);
        var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOpts);

        Task<IntPtr> createTask;
        try
        {
            createTask = NativeInterop.SdkCreateStreamWithAuthAsync(
                lease.Pointer,
                tableProperties.TableName,
                tableProperties.DescriptorProto.GetValueOrDefault().Span,
                auth,
                ref nativeOpts);
        }
        catch
        {
            ack?.Release();
            throw;
        }
        var streamPtr = await AwaitStreamCreationAsync(createTask, cancellationToken, ack).ConfigureAwait(false);
        GC.KeepAlive(this);
        GC.KeepAlive(tableProperties);

        return RegisterMetrics(new ZerobusStream(streamPtr, ack), tableProperties.TableName, options);
    }

    /// <summary>
    /// Recreates a stream from an existing stream.
    /// This is used for recovery scenarios where a stream needs to be re-established
    /// using the existing stream's configuration and state.
    /// </summary>
    /// <param name="stream">The existing stream to recreate from.</param>
    /// <remarks>
    /// <para>
    /// This method transfers ownership from <paramref name="stream"/> to the returned stream.
    /// On successful recreation, the input stream is disposed and cannot be used afterward.
    /// </para>
    /// <para>
    /// A later <see cref="IDisposable.Dispose"/> call on the original stream wrapper is a no-op,
    /// so <c>using</c> declarations remain safe:
    /// <code>
    /// using var stream = sdk.CreateJsonStream(...);
    /// stream.Close();
    /// using var recreated = sdk.RecreateStream(stream);
    /// </code>
    /// </para>
    /// <para>Deprecated; removed in 2.0.0. Use the typed RecreateStream overloads.</para>
    /// </remarks>
    /// <returns>A new <see cref="ZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ZerobusException">Recreation failed, the source is not closed or another recreate of it is running (InvalidState), or a headers provider, token supplier, ack callback or mux callback called this method (BlockingInAckCallback).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source stream is disposed before native recreation is scheduled.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    [Obsolete("Use the typed RecreateStream overloads. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public ZerobusStream RecreateStream(ZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        stream.ValidateNotDisposed();
        if (NativeCallbackScope.IsActive || MultiplexedCallbackScope.InCallback)
            throw BlockingRecreateFromCallback();
        stream.ClaimRecreate();
        var interrupted = false;
        try
        {
            IntPtr ptr;
            // The recreated stream shares the source's ack callback. It takes its own reference
            // before the native call, so the callback stays registered while either stream can call it.
            AckCallbackRegistration? ack = null;
            try
            {
                // The async FFI entry point retains both handles before returning.
                // Wait only after releasing the stream's read lock.
                var pending = stream.WithNativeOperation(source =>
                {
                    ThrowIfSourceOpen(source);
                    var sdk = AcquireCreate();
                    try
                    {
                        ack = stream.AckRegistration;
                        ack?.AddRef();
                        return NativeInterop.SdkRecreateStreamAsync(sdk, source);
                    }
                    finally { ReleaseCreate(); }
                });
                ptr = WaitForScheduledRecreate(pending, ref interrupted);
            }
            catch { ack?.Release(); stream.ReleaseRecreate(); throw; }
            GC.KeepAlive(this);
            try { return stream.Recreate(ptr, ack); }
            catch (Exception handoffError)
            {
                try { new ZerobusStream(ptr, ack).Dispose(); }
                catch (Exception closeError) { throw new AggregateException(handoffError, closeError); }
                throw;
            }
        }
        finally
        {
            // The claim and ack reference are held until the recreate ends; deliver the interrupt after that.
            if (interrupted) Thread.CurrentThread.Interrupt();
        }
    }

    private static ZerobusException BlockingRecreateFromCallback() =>
        new("Cannot recreate a stream synchronously from a native callback. Start RecreateStreamAsync on another thread and return from the callback without waiting for it.",
            isRetryable: false, ZerobusErrorCode.BlockingInAckCallback, grpcCode: null);

    // An interrupt must not release the recreate's claim and ack reference while the
    // native recreate still runs: wait it out; the caller re-raises the interrupt once it ends.
    private static IntPtr WaitForScheduledRecreate(Task<IntPtr> task, ref bool interrupted)
    {
        while (true)
        {
            try { return task.GetAwaiter().GetResult(); }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
    }

    /// <summary>
    /// Recreates a stream asynchronously from an existing stream.
    /// </summary>
    /// <param name="stream">The existing stream to recreate from.</param>
    /// <param name="cancellationToken">Cancels only before the native recreate is scheduled.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, the source is not closed, or another recreate of it is running (InvalidState).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed; thrown at the call. The task reports this if the source or SDK is disposed before native scheduling.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">Canceled before native scheduling, including while waiting for the source to close: no recreate starts, so a retry is safe. Once scheduled, cancellation is ignored.</exception>
    /// <remarks>Deprecated; removed in 2.0.0. Use the typed RecreateStreamAsync overloads.</remarks>
    [Obsolete("Use the typed RecreateStreamAsync overloads. This method will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
    public Task<ZerobusStream> RecreateStreamAsync(ZerobusStream stream, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);
        stream.ValidateNotDisposed();
        return RecreateStreamCoreAsync(stream, cancellationToken);
    }

    private async Task<ZerobusStream> RecreateStreamCoreAsync(
        ZerobusStream stream,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        stream.ClaimRecreate();
        IntPtr ptr;
        AckCallbackRegistration? ack = null;
        try
        {
            var createTask = stream.WithNativeOperationAsync(source =>
            {
                ThrowIfSourceOpen(source);
                var sdk = AcquireCreate();
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    // Reference taken before scheduling; released below if the recreate fails.
                    ack = stream.AckRegistration;
                    ack?.AddRef();
                    return NativeInterop.SdkRecreateStreamAsync(sdk, source);
                }
                finally { ReleaseCreate(); }
            }, cancellationToken);
            GC.KeepAlive(this);
            // After scheduling, the task ends only when the native recreate ends.
            ptr = await createTask.ConfigureAwait(false);
        }
        catch { ack?.Release(); stream.ReleaseRecreate(); throw; }
        try { return stream.Recreate(ptr, ack); }
        catch (Exception handoffError)
        {
            try { await new ZerobusStream(ptr, ack).DisposeAsync().ConfigureAwait(false); }
            catch (Exception closeError) { throw new AggregateException(handoffError, closeError); }
            throw;
        }
    }

    /// <summary>
    /// Recreates a closed Arrow stream and replays its unacknowledged IPC batches.
    /// </summary>
    /// <param name="stream">The closed Arrow source stream.</param>
    /// <returns>The replacement stream. Flush it to confirm the batches are durable.</returns>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>The source is disposed on success. On failure, the caller keeps ownership unless it
    /// disposed the source. A failed recreate may already have re-sent batches, so a retry can
    /// send them twice. Other calls on the source can fail with InvalidState while it is claimed.</para>
    /// <para>The replacement reports Arrow event counters only if the source did; the listener
    /// state at recreate time has no effect. See <see cref="ZerobusMetrics"/>.</para>
    /// </remarks>
    /// <exception cref="ArgumentNullException">The stream is null.</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed, or the source is disposed before handoff. A replacement closed after a failed handoff may already have written the source's unacknowledged batches, so sending them again can duplicate them.</exception>
    /// <exception cref="ZerobusException">Recreation failed, the source is open, another recreate is running, or a headers provider, token supplier, ack callback or mux callback called this method (BlockingInAckCallback).</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    public ZerobusArrowStream RecreateStream(ZerobusArrowStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);
        stream.ValidateNotDisposed();
        if (NativeCallbackScope.IsActive || MultiplexedCallbackScope.InCallback)
            throw BlockingRecreateFromCallback();
        // Allocate the wrapper before native recreation can produce an owned handle.
        var table = stream.MetricsTable;
        var replacement = new ZerobusArrowStream(IntPtr.Zero);
        var claimed = false;
        StreamStatRecorder? stats = null;
        IntPtr ptr;
        try
        {
            stream.ClaimRecreate();
            claimed = true;
            ptr = stream.WithRecreateOperation(source =>
            {
                var sdk = AcquireCreate();
                try
                {
                    stats = stream.AcquireRecorderForRecreate();
                    return NativeArrowInterop.RecreateStream(sdk, source);
                }
                finally { ReleaseCreate(); }
            });
        }
        catch
        {
            stats?.Release();
            if (claimed) stream.ReleaseRecreate();
            GC.SuppressFinalize(replacement);
            throw;
        }
        GC.KeepAlive(this);
        replacement.AdoptRecreatedPointer(ptr, stats);
        try
        {
            stream.FinishRecreate();
        }
        catch (Exception handoffError)
        {
            stream.ReleaseRecreate();
            try { replacement.Dispose(); }
            catch (Exception closeError) { throw new AggregateException(handoffError, closeError); }
            throw;
        }
        // After the handoff, so it cannot fail the recreate; registration does not throw.
        if (table is not null) replacement.RegisterMetrics(table);
        return replacement;
    }

    /// <inheritdoc cref="RecreateStream(ZerobusArrowStream)" path="/summary"/>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>The source is disposed on success. On failure, the caller keeps ownership unless it
    /// disposed the source. A failed recreate may already have re-sent batches, so a retry can
    /// send them twice. Other calls on the source can fail with InvalidState while it is claimed.</para>
    /// <para>The replacement reports Arrow event counters only if the source did; the listener
    /// state at recreate time has no effect. See <see cref="ZerobusMetrics"/>.</para>
    /// </remarks>
    /// <param name="stream">The closed Arrow source stream.</param>
    /// <param name="cancellationToken">Cancels only before native recreation is scheduled.</param>
    /// <returns>A task that completes with the replacement stream.</returns>
    /// <exception cref="ArgumentNullException">The stream is null; thrown at the call.</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed; thrown at the call. The task reports disposal before scheduling or handoff. A replacement closed after a failed handoff may already have written the source's unacknowledged batches, so sending them again can duplicate them.</exception>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, or another recreate is running.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    /// <exception cref="OperationCanceledException">Canceled before scheduling, including while waiting for the source to close: no recreate starts, so a retry is safe. A retry right after a cancel can fail with InvalidState until running sync calls on the source return. After scheduling, cancellation is ignored.</exception>
    public Task<ZerobusArrowStream> RecreateStreamAsync(ZerobusArrowStream stream, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);
        stream.ValidateNotDisposed();
        return RecreateArrowStreamCoreAsync(stream, cancellationToken);
    }

    private async Task<ZerobusArrowStream> RecreateArrowStreamCoreAsync(ZerobusArrowStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Allocate the wrapper before native recreation can produce an owned handle.
        var table = stream.MetricsTable;
        var replacement = new ZerobusArrowStream(IntPtr.Zero);
        var claimed = false;
        StreamStatRecorder? stats = null;
        IntPtr ptr;
        try
        {
            await stream.ClaimRecreateAsync(cancellationToken).ConfigureAwait(false);
            claimed = true;
            var task = stream.WithRecreateOperationAsync(source =>
            {
                var sdk = AcquireCreate();
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    // The reference belongs to the replacement. It is taken before the native call, so
                    // each exit below releases it once or hands it to the replacement.
                    stats = stream.AcquireRecorderForRecreate();
                    return NativeArrowInterop.RecreateStreamAsync(sdk, source);
                }
                finally { ReleaseCreate(); }
            }, cancellationToken);
            GC.KeepAlive(this);
            ptr = await task.ConfigureAwait(false);
        }
        catch
        {
            stats?.Release();
            if (claimed) stream.ReleaseRecreate();
            GC.SuppressFinalize(replacement);
            throw;
        }
        replacement.AdoptRecreatedPointer(ptr, stats);
        try
        {
            stream.FinishRecreate();
        }
        catch (Exception handoffError)
        {
            stream.ReleaseRecreate();
            try { await replacement.DisposeAsync().ConfigureAwait(false); }
            catch (Exception closeError) { throw new AggregateException(handoffError, closeError); }
            throw;
        }
        // After the handoff, so it cannot fail the recreate; registration does not throw.
        if (table is not null) replacement.RegisterMetrics(table);
        return replacement;
    }

    // Checked under the source's read lock, so no close can start between this check and scheduling.
    private static void ThrowIfSourceOpen(IntPtr source)
    {
        if (NativeMethods.StreamIsClosed(source)) return;
        throw new ZerobusException("The stream must be closed before it can be recreated.",
            isRetryable: false, ZerobusErrorCode.InvalidState, grpcCode: null);
    }

    /// <summary>
    /// Recreates a JSON-only stream after the original stream has failed or closed.
    /// </summary>
    /// <param name="stream">The JSON stream to recreate.</param>
    /// <returns>A replacement JSON stream ready for ingestion.</returns>
    /// <remarks>The input stream is disposed after successful recreation and cannot be used afterward. A failed recreate may already have re-sent some records, so a retry can write them twice.</remarks>
    /// <exception cref="ArgumentNullException">The stream is null.</exception>
    /// <exception cref="ZerobusException">Recreation failed, the source is not closed or another recreate of it is running (InvalidState), or a headers provider, token supplier, ack callback or mux callback called this method (BlockingInAckCallback).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source stream is disposed before native recreation is scheduled.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    public JsonZerobusStream RecreateStream(JsonZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return new JsonZerobusStream(RecreateStream(stream.InnerStream));
    }

    /// <summary>
    /// Recreates a JSON-only stream asynchronously after the original stream has failed or closed.
    /// </summary>
    /// <param name="stream">The failed or closed JSON stream to recreate.</param>
    /// <param name="cancellationToken">Cancels only before the native recreate is scheduled.</param>
    /// <returns>A task that completes with the replacement JSON stream.</returns>
    /// <remarks>The input stream is disposed after successful recreation and cannot be used afterward. A failed recreate may already have re-sent some records, so a retry can write them twice.</remarks>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, the source is not closed, or another recreate of it is running (InvalidState).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed; thrown at the call. The task reports this if the source or SDK is disposed before native scheduling.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">Canceled before native scheduling, including while waiting for the source to close: no recreate starts, so a retry is safe. Once scheduled, cancellation is ignored.</exception>
    public Task<JsonZerobusStream> RecreateStreamAsync(
        JsonZerobusStream stream,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);
        // The inner call validates the stream's state before the cancellation check.
        var innerTask = RecreateStreamAsync(stream.InnerStream, cancellationToken);
        return WrapJsonStreamAsync(innerTask);
    }

    /// <summary>
    /// Recreates a protobuf-only stream after the original stream has failed or closed.
    /// </summary>
    /// <param name="stream">The protobuf stream to recreate.</param>
    /// <returns>A replacement protobuf stream ready for ingestion.</returns>
    /// <remarks>The input stream is disposed after successful recreation and cannot be used afterward. A failed recreate may already have re-sent some records, so a retry can write them twice.</remarks>
    /// <exception cref="ArgumentNullException">The stream is null.</exception>
    /// <exception cref="ZerobusException">Recreation failed, the source is not closed or another recreate of it is running (InvalidState), or a headers provider, token supplier, ack callback or mux callback called this method (BlockingInAckCallback).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source stream is disposed before native recreation is scheduled.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    public ProtoZerobusStream RecreateStream(ProtoZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return new ProtoZerobusStream(RecreateStream(stream.InnerStream));
    }

    /// <summary>
    /// Recreates a protobuf-only stream asynchronously after the original stream has failed or closed.
    /// </summary>
    /// <param name="stream">The failed or closed protobuf stream to recreate.</param>
    /// <param name="cancellationToken">Cancels only before the native recreate is scheduled.</param>
    /// <returns>A task that completes with the replacement protobuf stream.</returns>
    /// <remarks>The input stream is disposed after successful recreation and cannot be used afterward. A failed recreate may already have re-sent some records, so a retry can write them twice.</remarks>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, the source is not closed, or another recreate of it is running (InvalidState).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed; thrown at the call. The task reports this if the source or SDK is disposed before native scheduling.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">Canceled before native scheduling, including while waiting for the source to close: no recreate starts, so a retry is safe. Once scheduled, cancellation is ignored.</exception>
    public Task<ProtoZerobusStream> RecreateStreamAsync(ProtoZerobusStream stream, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);
        // The inner call validates the stream's state before the cancellation check.
        var innerTask = RecreateStreamAsync(stream.InnerStream, cancellationToken);
        return WrapProtoStreamAsync(innerTask);
    }

    private static async Task<JsonZerobusStream> WrapJsonStreamAsync(Task<ZerobusStream> task)
    {
        return new JsonZerobusStream(await task.ConfigureAwait(false));
    }

    private static async Task<ProtoZerobusStream> WrapProtoStreamAsync(Task<ZerobusStream> task)
    {
        return new ProtoZerobusStream(await task.ConfigureAwait(false));
    }

    /// <summary>
    /// Recreates an Avro-only stream after the original stream has failed or closed (Beta).
    /// The Avro writer schema is carried over from the original stream.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This method transfers ownership from <paramref name="stream"/> to the returned stream.
    /// The input stream is disposed after successful recreation and cannot be used afterward.
    /// A failed recreate may already have re-sent some records, so a retry can write them twice.
    /// </para>
    /// <para>
    /// <strong>Beta.</strong> Requires a native library built with the FFI's <c>avro</c> feature.
    /// </para>
    /// </remarks>
    /// <param name="stream">The existing Avro stream to recreate from.</param>
    /// <returns>A new <see cref="AvroZerobusStream"/> ready for record ingestion.</returns>
    /// <exception cref="ArgumentNullException">The stream is null.</exception>
    /// <exception cref="ZerobusException">Recreation failed, the source is not closed or another recreate of it is running (InvalidState), or a native callback called this method (BlockingInAckCallback).</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source stream is disposed before native recreation is scheduled.</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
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
    /// <exception cref="ArgumentNullException">The stream is null; thrown at the call.</exception>
    /// <exception cref="ObjectDisposedException">The SDK or stream is disposed; thrown at the call. The task reports this if the source or SDK is disposed before native scheduling.</exception>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, the source is not closed, or another recreate of it is running (InvalidState).</exception>
    /// <exception cref="AggregateException">Both the ownership handoff and closing the replacement failed.</exception>
    public Task<AvroZerobusStream> RecreateStreamAsync(AvroZerobusStream stream)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(stream);

        return WrapAvroStreamAsync(RecreateStreamAsync(stream.InnerStream));
    }

    private static async Task<AvroZerobusStream> WrapAvroStreamAsync(Task<ZerobusStream> task)
    {
        return new AvroZerobusStream(await task.ConfigureAwait(false));
    }

    /// <summary>Creates an Avro stream with the given authentication (Beta).</summary>
    /// <remarks>
    /// The writer schema is read from <see cref="TableProperties.AvroSchema"/> and
    /// validated before connecting. Records are pre-encoded Avro binary datums.
    /// Avro streams are ephemeral and require the native <c>avro</c> feature.
    /// <see cref="RecreateStream(AvroZerobusStream)"/> carries the schema over.
    /// Personal access tokens are Private Preview, as for <see cref="StreamAuth.PersonalAccessToken"/>.
    /// </remarks>
    /// <param name="tableProperties">The table and Avro writer schema; no protobuf descriptor.</param>
    /// <param name="auth">A reusable OAuth, personal access token, federated, or headers-provider authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A stream ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentNullException">The table, table name, or authentication is null.</exception>
    /// <exception cref="ArgumentException">
    /// The table name or schema contains a NUL character, the schema is blank, or a descriptor is set.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">An option exceeds its supported range.</exception>
    /// <exception cref="ZerobusException">The schema can't be parsed (<see cref="ZerobusErrorCode.InvalidSchema"/>), or stream creation fails; a schema the server rejects is reported as <see cref="ZerobusErrorCode.CreateStream"/>.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    public AvroZerobusStream CreateAvroStream(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        MultiplexedCallbackScope.ThrowIfInCallback();
        ValidateAvroStreamConfiguration(tableProperties);
        ValidateStreamOptions(options);
        var nativeOptions = NativeInterop.ConvertConfig(NormalizeStreamOptions(options, RecordType.Avro));
        var sdkPtr = AcquireCreate();
        try
        {
            var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOptions);
            IntPtr ptr;
            try
            {
                ptr = NativeInterop.SdkCreateAvroStreamWithAuth(sdkPtr, tableProperties.TableName, tableProperties.AvroSchema!, auth, ref nativeOptions);
            }
            catch
            {
                ack?.Release();
                throw;
            }
            return new AvroZerobusStream(RegisterMetrics(new ZerobusStream(ptr, ack), tableProperties.TableName, RecordType.Avro));
        }
        finally
        {
            ReleaseCreate();
        }
    }

    /// <summary>Creates an Avro stream asynchronously (Beta).</summary>
    /// <remarks>Argument and disposal errors are thrown at the call. The returned task reports operational failures. This method takes no <see cref="System.Threading.CancellationToken"/> yet.</remarks>
    /// <param name="tableProperties">The table and Avro writer schema; no protobuf descriptor.</param>
    /// <param name="auth">A reusable OAuth, personal access token, federated, or headers-provider authentication value.</param>
    /// <param name="options">Optional stream configuration.</param>
    /// <returns>A task yielding a stream ready for Avro ingestion.</returns>
    /// <exception cref="ArgumentNullException">The table, table name, or authentication is null.</exception>
    /// <exception cref="ArgumentException">
    /// The table name or schema contains a NUL character, the schema is blank, or a descriptor is set.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">An option exceeds its supported range.</exception>
    /// <exception cref="ZerobusException">The schema can't be parsed (<see cref="ZerobusErrorCode.InvalidSchema"/>), or stream creation fails; a schema the server rejects is reported as <see cref="ZerobusErrorCode.CreateStream"/>.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    public Task<AvroZerobusStream> CreateAvroStreamAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(auth);
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ValidateAvroStreamConfiguration(tableProperties);
        ValidateStreamOptions(options);
        return CreateAvroStreamCoreAsync(tableProperties, auth, options);
    }

    private async Task<AvroZerobusStream> CreateAvroStreamCoreAsync(TableProperties tableProperties, StreamAuth auth, StreamConfigurationOptions? options)
    {
        var nativeOptions = NativeInterop.ConvertConfig(NormalizeStreamOptions(options, RecordType.Avro));
        var sdkPtr = AcquireCreate();
        try
        {
            var ack = AckCallbackRegistration.Attach(options?.AckCallback, ref nativeOptions);
            Task<IntPtr> createTask;
            try
            {
                createTask = NativeInterop.SdkCreateAvroStreamWithAuthAsync(
                    sdkPtr, tableProperties.TableName, tableProperties.AvroSchema!, auth, ref nativeOptions);
            }
            catch
            {
                ack?.Release();
                throw;
            }
            var ptr = await AwaitStreamCreationAsync(createTask, CancellationToken.None, ack).ConfigureAwait(false);
            return new AvroZerobusStream(RegisterMetrics(new ZerobusStream(ptr, ack), tableProperties.TableName, RecordType.Avro));
        }
        finally
        {
            ReleaseCreate();
        }
    }

    private static StreamConfigurationOptions NormalizeStreamOptions(
        StreamConfigurationOptions? options,
        RecordType recordType)
    {
        return (options ?? StreamConfigurationOptions.Default) with { RecordType = recordType };
    }

    // The native string marshaler would cut a value at a NUL.
    internal static void ThrowIfHasNul(string value, string paramName, string name = "Value")
    {
        if (value.Contains('\0'))
            throw new ArgumentException($"{name} must not contain a NUL character.", paramName);
    }

    private static void ValidateStreamConfiguration(
        TableProperties tableProperties,
        StreamConfigurationOptions? options)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ThrowIfHasNul(tableProperties.TableName, nameof(tableProperties), "TableName");

        var descriptor = tableProperties.DescriptorProto;
        var effectiveRecordType = options?.RecordType switch
        {
            null => StreamConfigurationOptions.Default.RecordType,
            RecordType.Unspecified => StreamConfigurationOptions.Default.RecordType,
            var recordType => recordType,
        };

        if (effectiveRecordType == RecordType.Avro)
        {
            // Pre-check so the managed error names the .NET factory (the FFI's own
            // rejection names its C function) and an Avro datum can never be misrouted
            // through the generic create path.
            throw new ZerobusException(
                "Avro record type requires CreateAvroStream, which takes the Avro writer schema; the generic create methods cannot create Avro streams.",
                isRetryable: false,
                ZerobusErrorCode.InvalidArgument,
                grpcCode: null);
        }

        if (tableProperties.AvroSchema is not null)
        {
            throw new ArgumentException(
                "AvroSchema applies only to Avro streams. Use CreateAvroStream(...).",
                nameof(tableProperties));
        }

        // TableProperties turns empty memory into null, so a descriptor here is non-empty.
        var hasDescriptor = descriptor is not null;

        if (effectiveRecordType == RecordType.Json && hasDescriptor)
        {
            throw new ArgumentException(
                "JSON streams cannot specify DescriptorProto. Use TableProperties(tableName).",
                nameof(tableProperties));
        }

        if (effectiveRecordType == RecordType.Proto && !hasDescriptor)
        {
            throw new ArgumentException(
                "Proto streams require a non-empty DescriptorProto. Use TableProperties(tableName, descriptorProto).",
                nameof(tableProperties));
        }

        ValidateStreamOptions(options);
    }

    private static void ValidateStreamOptions(StreamConfigurationOptions? options)
    {
        if (options is not null)
        {
            ValidateMaxInflightRequests(options.MaxInflightRequests, IntPtr.Size);
            ValidateDuration(options.RecoveryTimeout, nameof(options.RecoveryTimeout));
            ValidateDuration(options.RecoveryBackoff, nameof(options.RecoveryBackoff));
            ValidateDuration(options.ServerLackOfAckTimeout, nameof(options.ServerLackOfAckTimeout));
            ValidateDuration(options.FlushTimeout, nameof(options.FlushTimeout));
            ValidateDuration(options.StreamPausedMaxWaitTime, nameof(options.StreamPausedMaxWaitTime));
            ValidateCallbackMaxWaitTime(options.CallbackMaxWaitTime);
        }
    }

    internal static void ValidateMaxInflightRequests(ulong? value, int pointerSize)
    {
        if (pointerSize == 4 && value > uint.MaxValue)
            throw new ArgumentOutOfRangeException(
                "options", value, "MaxInflightRequests must not exceed 4294967295 on a 32-bit process.");
    }

    // Timeout.InfiniteTimeSpan means no limit. Any other negative value is rejected. Every other value
    // fits the millisecond field (the largest TimeSpan is about 9.2e14 ms, below u64 range).
    private static void ValidateCallbackMaxWaitTime(TimeSpan? value)
    {
        if (value is { } span && span != Timeout.InfiniteTimeSpan && span < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                "options", value, "CallbackMaxWaitTime must be non-negative or Timeout.InfiniteTimeSpan.");
    }

    private static void ValidateArrowStream(
        ArrowTableProperties tableProperties,
        StreamAuth auth,
        ArrowStreamConfigurationOptions? options)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ArgumentNullException.ThrowIfNull(auth);
        ThrowIfHasNul(tableProperties.TableName, nameof(tableProperties), "TableName");

        if (tableProperties.SchemaIpc.IsEmpty)
            throw new ArgumentException("Arrow streams require a non-empty SchemaIpc.", nameof(tableProperties));

        if (options is null)
            return;

        ValidateDuration(options.RecoveryTimeout, nameof(options.RecoveryTimeout));
        ValidateDuration(options.RecoveryBackoff, nameof(options.RecoveryBackoff));
        ValidateDuration(options.ServerLackOfAckTimeout, nameof(options.ServerLackOfAckTimeout));
        ValidateDuration(options.FlushTimeout, nameof(options.FlushTimeout));
        ValidateDuration(options.ConnectionTimeout, nameof(options.ConnectionTimeout));
        ValidateDuration(options.StreamPausedMaxWaitTime, nameof(options.StreamPausedMaxWaitTime));

        if (options.IpcCompression is { } compression && !Enum.IsDefined(compression))
            throw new ArgumentOutOfRangeException("options", compression, "IpcCompression is not a known value.");
        if (options.DictionaryHandling is { } handling && !Enum.IsDefined(handling))
            throw new ArgumentOutOfRangeException("options", handling, "DictionaryHandling is not a known value.");
    }

    private static void ValidateDuration(TimeSpan? value, string propertyName)
    {
        if (value < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                "options", value, $"{propertyName} must be non-negative.");
    }

    private readonly struct CreateLease(ZerobusSdk sdk) : IDisposable
    {
        public IntPtr Pointer { get; } = sdk.AcquireCreate();
        public void Dispose() => sdk.ReleaseCreate();
    }

    private static void ValidateAvroStreamConfiguration(TableProperties tableProperties)
    {
        ArgumentNullException.ThrowIfNull(tableProperties);
        ArgumentNullException.ThrowIfNull(tableProperties.TableName, nameof(tableProperties));
        ThrowIfHasNul(tableProperties.TableName, nameof(tableProperties), "TableName");

        if (string.IsNullOrWhiteSpace(tableProperties.AvroSchema))
        {
            throw new ArgumentException(
                "Avro streams require a non-blank TableProperties.AvroSchema with the writer schema. Set it with TableProperties { AvroSchema = schemaJson } or CreateAvroStream(...).",
                nameof(tableProperties));
        }

        ThrowIfHasNul(tableProperties.AvroSchema, nameof(tableProperties), "AvroSchema");
        if (tableProperties.DescriptorProto is not null)
        {
            throw new ArgumentException(
                "Avro streams cannot specify DescriptorProto. Use TableProperties(tableName) { AvroSchema = schemaJson } or CreateAvroStream(...).",
                nameof(tableProperties));
        }
    }

    // Disposal prevents new leases and defers native release until the last
    // admitted call no longer needs the handle.
    private IntPtr AcquireCreate()
    {
        lock (_lifetimeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            _activeCreates++;
            return _ptr;
        }
    }

    // An interrupt must not skip the decrement (it would leak the lease and never free a
    // disposed SDK): retry the wait; the exception can only fire before the lock is taken.
    private void ReleaseCreate()
    {
        var interrupted = false;
        while (true)
        {
            try
            {
                lock (_lifetimeLock)
                {
                    if (--_activeCreates == 0 && _disposed != 0)
                        FreeLocked();
                }
                break;
            }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
        if (interrupted) Thread.CurrentThread.Interrupt();
    }

    private void Free()
    {
        lock (_lifetimeLock)
        {
            if (_activeCreates == 0)
                FreeLocked();
        }
    }

    private void FreeLocked()
    {
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr != IntPtr.Zero)
            NativeMethods.SdkFree(ptr);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0) return;
        Free();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Releases the SDK's native handle, the same as <see cref="Dispose()"/>. Neither method
    /// waits: an admitted create or recreate keeps the native SDK alive, and the handle is
    /// released when the last one is done with it. Safe to call more than once.
    /// </summary>
    /// <returns>A completed <see cref="ValueTask"/> after disposal finishes.</returns>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    /// <summary>Safety-net release of native memory for leaked instances.</summary>
    ~ZerobusSdk() => Free();
}

#pragma warning restore ZEROBUS0001
