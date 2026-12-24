using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// A builder for creating <see cref="ZerobusSdk"/> instances with optional configuration.
/// </summary>
/// <remarks>
/// <para>
/// Obtain an instance via <see cref="ZerobusSdk.CreateBuilder()"/> and call the
/// fluent setter methods before calling <see cref="Build"/>.
/// </para>
/// <para>
/// The builder is single-use: calling <see cref="Build"/> or <see cref="Dispose"/>
/// consumes it. Any further method calls after either will throw
/// <see cref="ObjectDisposedException"/>.
/// </para>
/// <para>
/// See the <see href="https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id">connection URL table</see>
/// for cloud-specific endpoint formats.
/// </para>
/// </remarks>
/// <example>
/// OAuth client credentials or federated authentication:
/// <code>
/// using var sdk = ZerobusSdk.CreateBuilder()
///     .Endpoint(serverEndpoint)
///     .UnityCatalogUrl(workspaceUrl)
///     .ApplicationName("my-service")
///     .Build();
/// </code>
///
/// Custom headers provider or personal access token (workspace URL not required):
/// <code>
/// using var sdk = ZerobusSdk.CreateBuilder()
///     .Endpoint(serverEndpoint)
///     .ApplicationName("my-service")
///     .Build();
/// </code>
/// </example>
public sealed class ZerobusSdkBuilder : IDisposable
{
    private string? _endpoint;
    private string? _unityCatalogUrl;
    private string? _sdkIdentifier;
    private string? _applicationName;
    private string? _producerId;
    private bool? _connectionPerStream;
    private bool _disableTls;
    private bool? _tokenCacheEnabled;
    private ulong? _tokenRefreshBufferMs;
    private int _consumed;  // 0 = live, 1 = consumed/disposed

    internal ZerobusSdkBuilder() { }

    /// <summary>
    /// Sets the Zerobus gRPC endpoint URL (required).
    /// </summary>
    /// <param name="endpoint">The Zerobus gRPC endpoint.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="endpoint"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="endpoint"/> contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder Endpoint(string endpoint)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(endpoint);
        ZerobusSdk.ThrowIfHasNul(endpoint, nameof(endpoint));
        _endpoint = endpoint;
        return this;
    }

    /// <summary>
    /// Sets the Databricks workspace URL for OAuth client credentials or federated token exchange.
    /// Custom headers providers and personal access tokens can omit it.
    /// </summary>
    /// <param name="unityCatalogUrl">The Databricks workspace URL.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="unityCatalogUrl"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="unityCatalogUrl"/> contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder UnityCatalogUrl(string unityCatalogUrl)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(unityCatalogUrl);
        ZerobusSdk.ThrowIfHasNul(unityCatalogUrl, nameof(unityCatalogUrl));
        _unityCatalogUrl = unityCatalogUrl;
        return this;
    }

    /// <summary>
    /// Overrides the SDK identifier portion of the <c>User-Agent</c> header.
    /// Wrapper SDKs use this to identify themselves; end-user code should prefer
    /// <see cref="ApplicationName"/> instead.
    /// </summary>
    /// <remarks>
    /// The default is <c>zerobus-sdk-dotnet/&lt;version&gt;</c>, where
    /// <c>&lt;version&gt;</c> is the version of this package. An empty or
    /// whitespace-only value also uses the default.
    /// </remarks>
    /// <param name="sdkIdentifier">The SDK identifier string.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="sdkIdentifier"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="sdkIdentifier"/> contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder SdkIdentifier(string sdkIdentifier)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(sdkIdentifier);
        ZerobusSdk.ThrowIfHasNul(sdkIdentifier, nameof(sdkIdentifier));
        _sdkIdentifier = sdkIdentifier;
        return this;
    }

    /// <summary>
    /// Appends an application name to the <c>User-Agent</c> header.
    /// Useful for identifying which application is sending data in server-side logs.
    /// With the default SDK prefix, the SDK value has the form
    /// <c>zerobus-sdk-dotnet/&lt;version&gt;[ producer/&lt;id&gt;][ &lt;application name&gt;]</c>.
    /// </summary>
    /// <param name="applicationName">The application name.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="applicationName"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="applicationName"/> contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder ApplicationName(string applicationName)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(applicationName);
        ZerobusSdk.ThrowIfHasNul(applicationName, nameof(applicationName));
        _applicationName = applicationName;
        return this;
    }

    /// <summary>
    /// Sets a producer id: the name of the application or component that writes
    /// the data. Unlike <see cref="ApplicationName"/>, which names the client
    /// software and its version (for example <c>my-app/1.0</c>), the producer
    /// id is a stable name for the writer, with no version. It is sent as a
    /// <c>producer/&lt;id&gt;</c> token in the
    /// <c>User-Agent</c> header, right after the SDK prefix and before the
    /// application name. With the default SDK prefix, the SDK value has the form
    /// <c>zerobus-sdk-dotnet/&lt;version&gt;[ producer/&lt;id&gt;][ &lt;application name&gt;]</c>.
    /// The value is trimmed; a blank value means no
    /// producer id, and the last call wins.
    /// A <c>User-Agent</c> returned by a headers provider is sent before the
    /// SDK value in the same header.
    /// </summary>
    /// <param name="producerId">
    /// The producer id. After trimming, at most 128 bytes of ASCII letters,
    /// digits and <c>!#$%&amp;'*+-.^_`|~/</c>; otherwise <see cref="Build"/>
    /// throws a non-retryable <see cref="ZerobusException"/>. <see cref="Build"/>
    /// also throws it if a producer id is set and the application name is not
    /// ASCII. A <c>User-Agent</c> from a headers provider must be ASCII: the
    /// SDK does not check it, and the server drops a non-ASCII
    /// <c>User-Agent</c>. If it holds a <c>producer/</c> token, the server uses
    /// that token, not the one set with <c>ProducerId</c>.
    /// </param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="producerId"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="producerId"/> contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder ProducerId(string producerId)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(producerId);
        ZerobusSdk.ThrowIfHasNul(producerId, nameof(producerId), "Producer id");
        _producerId = producerId;
        return this;
    }

    /// <summary>
    /// Controls whether each JSON, protobuf, or Avro stream receives a dedicated gRPC
    /// connection. This is enabled by default. Pass <see langword="false"/> to
    /// share one HTTP/2 connection across streams.
    /// </summary>
    /// <param name="enabled">Whether to create a connection per stream.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder ConnectionPerStream(bool enabled)
    {
        ThrowIfConsumed();
        _connectionPerStream = enabled;
        return this;
    }

    /// <summary>Controls the per-SDK token cache for OAuth and federated credentials. Enabled by default.</summary>
    /// <param name="enabled">
    /// <see langword="false"/> mints a new token for every stream creation and recovery.
    /// </param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TokenCacheEnabled(bool enabled)
    {
        ThrowIfConsumed();
        _tokenCacheEnabled = enabled;
        return this;
    }

    /// <summary>
    /// Sets the proactive refresh window. A cached token is re-minted on the next stream creation
    /// or recovery once less than the smaller of this window and half its lifetime remains. Has no
    /// effect when the token cache is disabled. Defaults to five minutes.
    /// </summary>
    /// <param name="buffer">A non-negative window. Zero disables proactive refresh. Fractions of a millisecond are dropped.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown for a negative value.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TokenRefreshBuffer(TimeSpan buffer)
    {
        ThrowIfConsumed();
        if (buffer < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(buffer), "Use a non-negative value.");
        _tokenRefreshBufferMs = (ulong)(buffer.Ticks / TimeSpan.TicksPerMillisecond);
        return this;
    }

    /// <summary>
    /// Disables TLS for the gRPC connection. TLS is enabled by default.
    /// Only use this for local development or testing.
    /// </summary>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder DisableTls()
    {
        ThrowIfConsumed();
        _disableTls = true;
        return this;
    }

    /// <summary>
    /// Builds and returns a <see cref="ZerobusSdk"/> instance.
    /// Consumes the builder — any further calls will throw <see cref="ObjectDisposedException"/>.
    /// </summary>
    /// <returns>A fully initialised <see cref="ZerobusSdk"/>.</returns>
    /// <exception cref="ZerobusException">Thrown if the SDK cannot be initialised or the native library ABI is incompatible.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has already been consumed or disposed.</exception>
    public ZerobusSdk Build()
    {
        ThrowIfConsumed();

        if (Interlocked.CompareExchange(ref _consumed, 1, 0) != 0)
            throw new ObjectDisposedException(nameof(ZerobusSdkBuilder));

        var builderPtr = NativeInterop.SdkBuilderNew();

        try
        {
            if (_endpoint is not null)
                NativeMethods.SdkBuilderEndpoint(builderPtr, _endpoint);
            if (_unityCatalogUrl is not null)
                NativeMethods.SdkBuilderUnityCatalogUrl(builderPtr, _unityCatalogUrl);
            // Always send an identifier. Without one, the core sends its own
            // identifier, and the FFI ignores an empty value.
            NativeMethods.SdkBuilderSdkIdentifier(
                builderPtr,
                string.IsNullOrWhiteSpace(_sdkIdentifier) ? SdkVersion.DefaultSdkIdentifier : _sdkIdentifier);
            if (_applicationName is not null)
                NativeMethods.SdkBuilderApplicationName(builderPtr, _applicationName);
            if (_producerId is not null)
                NativeMethods.SdkBuilderProducerId(builderPtr, _producerId);
            if (_connectionPerStream.HasValue)
                NativeMethods.SdkBuilderConnectionPerStream(builderPtr, _connectionPerStream.Value);
            if (_tokenCacheEnabled.HasValue)
                NativeMethods.SdkBuilderTokenCacheEnabled(builderPtr, _tokenCacheEnabled.Value);
            if (_tokenRefreshBufferMs.HasValue)
                NativeMethods.SdkBuilderTokenRefreshBufferMs(builderPtr, _tokenRefreshBufferMs.Value);
            if (_disableTls)
                NativeMethods.SdkBuilderDisableTls(builderPtr);
        }
        catch
        {
            NativeMethods.SdkBuilderFree(builderPtr);
            throw;
        }

        // SdkBuilderBuild consumes the native pointer on both success and failure.
        var sdkPtr = NativeInterop.SdkBuilderBuild(builderPtr);
        return new ZerobusSdk(sdkPtr);
    }

    private void ThrowIfConsumed()
    {
        ObjectDisposedException.ThrowIf(_consumed != 0, this);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Interlocked.Exchange(ref _consumed, 1);
    }
}
