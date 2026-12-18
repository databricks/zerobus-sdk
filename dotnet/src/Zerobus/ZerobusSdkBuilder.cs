using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;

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
/// OAuth credentials:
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
public sealed partial class ZerobusSdkBuilder : IDisposable
{
    private ILoggerFactory? _loggerFactory;
    private string? _endpoint;
    private string? _unityCatalogUrl;
    private string? _sdkIdentifier;
    private string? _applicationName;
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
    /// <exception cref="ArgumentException">The value contains an embedded NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder Endpoint(string endpoint)
    {
        ThrowIfConsumed();
        ValidateString(endpoint);
        _endpoint = endpoint;
        return this;
    }

    /// <summary>
    /// Sets the Databricks workspace URL, used for Unity Catalog and OAuth token acquisition.
    /// Required when using OAuth credentials; optional with a custom headers provider or a
    /// personal access token.
    /// </summary>
    /// <param name="unityCatalogUrl">The Databricks workspace URL, used for Unity Catalog and OAuth.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="unityCatalogUrl"/> is null.</exception>
    /// <exception cref="ArgumentException">The value contains an embedded NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder UnityCatalogUrl(string unityCatalogUrl)
    {
        ThrowIfConsumed();
        ValidateString(unityCatalogUrl);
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
    /// <exception cref="ArgumentException">The value contains an embedded NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder SdkIdentifier(string sdkIdentifier)
    {
        ThrowIfConsumed();
        ValidateString(sdkIdentifier);
        _sdkIdentifier = sdkIdentifier;
        return this;
    }

    /// <summary>
    /// Appends an application name to the <c>User-Agent</c> header.
    /// Useful for identifying which application is sending data in server-side logs.
    /// </summary>
    /// <param name="applicationName">The application name.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="applicationName"/> is null.</exception>
    /// <exception cref="ArgumentException">The value contains an embedded NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder ApplicationName(string applicationName)
    {
        ThrowIfConsumed();
        ValidateString(applicationName);
        _applicationName = applicationName;
        return this;
    }

    /// <summary>
    /// Controls whether every JSON/protobuf stream receives a dedicated gRPC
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
    public ZerobusSdkBuilder TokenCacheEnabled(bool enabled)
    {
        ThrowIfConsumed();
        _tokenCacheEnabled = enabled;
        return this;
    }

    /// <summary>Sets the refresh window before a cached token expires. Defaults to five minutes.</summary>
    /// <param name="buffer">A non-negative whole number of milliseconds. Zero disables proactive refresh.</param>
    public ZerobusSdkBuilder TokenRefreshBuffer(TimeSpan buffer)
    {
        ThrowIfConsumed();
        _tokenRefreshBufferMs = TimeoutConverter.ToMilliseconds(buffer, nameof(buffer));
        return this;
    }

    /// <summary>
    /// Sends process-wide Zerobus logs, including events from other SDK instances, to the
    /// caller-owned factory under the <c>Databricks.Zerobus</c> category. All concurrently
    /// active registrations must use the same factory. The last release restores stderr.
    /// </summary>
    /// <remarks>
    /// A background reader delivers events. A slow provider can cause events to be dropped.
    /// The native minimum level is selected when the first SDK registers the factory.
    /// </remarks>
    public ZerobusSdkBuilder LoggerFactory(ILoggerFactory factory)
    {
        ThrowIfConsumed();
        ArgumentNullException.ThrowIfNull(factory);
        _loggerFactory = factory;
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

        NativeMethods.EnsureFfiAbi();
        var logger = _loggerFactory is null ? null : NativeLogger.Register(_loggerFactory);
        try
        {
            return new ZerobusSdk(BuildNative(), logger);
        }
        catch
        {
            logger?.Dispose();
            throw;
        }
        finally
        {
            _tlsSettings = null;
        }
    }

    private IntPtr BuildNative()
    {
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
            if (_connectionPerStream.HasValue)
                NativeMethods.SdkBuilderConnectionPerStream(builderPtr, _connectionPerStream.Value);
            if (_tokenCacheEnabled.HasValue)
                NativeMethods.SdkBuilderTokenCacheEnabled(builderPtr, _tokenCacheEnabled.Value);
            if (_tokenRefreshBufferMs.HasValue)
                NativeMethods.SdkBuilderTokenRefreshBufferMs(builderPtr, _tokenRefreshBufferMs.Value);
            ApplyTlsSettings(builderPtr);
            if (_disableTls)
                NativeMethods.SdkBuilderDisableTls(builderPtr);
        }
        catch
        {
            NativeMethods.SdkBuilderFree(builderPtr);
            throw;
        }

        // SdkBuilderBuild consumes the native pointer on both success and failure.
        return NativeInterop.SdkBuilderBuild(builderPtr);
    }

    // Native setters take NUL-terminated UTF-8 strings.
    private static void ValidateString(string value,
        [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(value))] string? parameter = null)
    {
        ArgumentNullException.ThrowIfNull(value, parameter);
        if (value.Contains('\0'))
            throw new ArgumentException("Value cannot contain a NUL character.", parameter);
    }

    private void ThrowIfConsumed()
    {
        ObjectDisposedException.ThrowIf(_consumed != 0, this);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _consumed, 1) == 0) _tlsSettings = null;
    }
}
