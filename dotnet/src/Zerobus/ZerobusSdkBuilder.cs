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
public sealed class ZerobusSdkBuilder : IDisposable
{
    private string? _endpoint;
    private string? _unityCatalogUrl;
    private string? _sdkIdentifier;
    private string? _applicationName;
    private string? _producerId;
    private bool? _connectionPerStream;
    private bool? _tokenCacheEnabled;
    private TimeSpan? _tokenRefreshBuffer;
    // TLS calls in call order, so the last call between DisableTls and a TLS setter wins.
    private readonly List<TlsStep> _tlsSteps = [];

    internal delegate bool TlsStep(IntPtr builder, ref CResult result);

    /// <summary>The FFI version that added the TLS builder setters.</summary>
    private const string TlsRequiredFfiVersion = "2.0.0";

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
    /// Sets the Databricks workspace URL, used for Unity Catalog and OAuth token acquisition.
    /// Required when using OAuth credentials; optional with a custom headers provider or a
    /// personal access token.
    /// </summary>
    /// <param name="unityCatalogUrl">The Databricks workspace URL, used for Unity Catalog and OAuth.</param>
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

    /// <summary>
    /// Controls whether tokens minted by the built-in OAuth and federated
    /// authentication paths are cached per table and reused across stream
    /// creations and recoveries until near expiry. This is enabled by default.
    /// Pass <see langword="false"/> to mint a fresh token for every stream
    /// creation and recovery. Tokens are shared only across streams of the
    /// same <see cref="ZerobusSdk"/>, so reuse the SDK. Reuse one
    /// <see cref="StreamAuth"/> value per identity; see <see cref="StreamAuth"/>.
    /// Has no effect on personal access token authentication or
    /// <see cref="IHeadersProvider"/> streams.
    /// </summary>
    /// <param name="enabled">Whether to cache authentication tokens.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TokenCacheEnabled(bool enabled)
    {
        ThrowIfConsumed();
        _tokenCacheEnabled = enabled;
        return this;
    }

    /// <summary>
    /// Sets how long before a cached token's expiry a new token is minted. A
    /// stream creation or recovery in the last <paramref name="buffer"/> of a
    /// cached token's lifetime mints a new token; there is no background
    /// refresh. The default is 5 minutes. The real lead time is capped at half the cached
    /// token's lifetime, and only applies when token caching is enabled.
    /// Sub-millisecond parts are truncated. Has no effect on personal access
    /// token authentication or <see cref="IHeadersProvider"/> streams.
    /// </summary>
    /// <param name="buffer">The refresh lead time. Must be zero or greater; zero refreshes only at expiry.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="buffer"/> is negative.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TokenRefreshBuffer(TimeSpan buffer)
    {
        ThrowIfConsumed();
        if (buffer < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(buffer), buffer, "The token refresh buffer must be zero or greater.");
        _tokenRefreshBuffer = buffer;
        return this;
    }

    /// <summary>
    /// Disables TLS for the gRPC connection. TLS is enabled by default.
    /// Only use this for local development or testing.
    /// </summary>
    /// <remarks>
    /// The last call between this method and a TLS method wins. A later TLS method turns
    /// TLS on again, with the settings of all earlier TLS methods. TLS settings apply to
    /// an <c>https://</c> endpoint or one with no scheme. An <c>http://</c> endpoint is
    /// always plaintext: TLS settings do not protect it, but TLS settings the SDK cannot
    /// read or use still fail stream creation. With TLS disabled, stream creation works
    /// only for an <c>http://</c> endpoint. An endpoint with no scheme becomes
    /// <c>https://</c> at build, so stream creation fails.
    /// </remarks>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder DisableTls()
    {
        ThrowIfConsumed();
        _tlsSteps.Add(static (IntPtr builder, ref CResult _) =>
        {
            NativeMethods.SdkBuilderDisableTls(builder);
            return true;
        });
        return this;
    }

    /// <summary>
    /// Adds a CA certificate in PEM format for the Zerobus channel. Call it again to add
    /// more CAs. The SDK copies the value before it returns.
    /// </summary>
    /// <remarks>
    /// The SDK checks the data when a stream connects. Invalid data fails with a
    /// non-retryable <see cref="ZerobusErrorCode.InvalidArgument"/> error, unless the
    /// settings also use files (then the error is a retryable
    /// <see cref="ZerobusErrorCode.ChannelCreation"/> error). PEM data with no certificate
    /// is ignored. It fails with a non-retryable error only when no trusted CA is left
    /// (see <see cref="TlsWithoutNativeRoots"/>). This method turns TLS on, and the last
    /// call between it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <param name="pem">The CA certificate PEM text.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="pem"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="pem"/> is empty or contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsCaCertificatePem(string pem)
    {
        ThrowIfConsumed();
        var bytes = RequirePem(pem, nameof(pem));
        _tlsSteps.Add((IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsCaCertificatePem(builder, bytes, (nuint)bytes.Length, ref result));
        return this;
    }

    /// <summary>
    /// Adds CA certificates from a PEM file for the Zerobus channel. Call it again to add
    /// more files.
    /// </summary>
    /// <remarks>
    /// The SDK reads the file when a stream connects and again on each connect, so a
    /// changed file is used on the next connect or reconnect. A missing, unreadable or
    /// non-regular file, or one larger than 1 MiB, fails with a non-retryable
    /// <see cref="ZerobusErrorCode.InvalidArgument"/> error. Content the SDK cannot use, such
    /// as a malformed certificate, fails with a retryable
    /// <see cref="ZerobusErrorCode.ChannelCreation"/> error. A file with no certificate is
    /// ignored like PEM data, unless it leaves no trusted CA; then it fails with that
    /// retryable error. If the SDK cannot read or use the file when it reuses a gRPC
    /// channel, it keeps that channel and logs a warning. Use an absolute path, because
    /// the SDK resolves a relative path when it opens the channel. This method turns TLS
    /// on, and the last call between it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <param name="path">The path of the PEM file.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="path"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="path"/> is empty or contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsCaCertificateFile(string path)
    {
        ThrowIfConsumed();
        RequireText(path, nameof(path));
        _tlsSteps.Add((IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsCaCertificateFile(builder, path, ref result));
        return this;
    }

    /// <summary>
    /// Sets the client certificate chain and private key for mutual TLS on the Zerobus
    /// channel, in PEM format. This replaces any earlier client identity. The SDK copies
    /// the values before it returns.
    /// </summary>
    /// <remarks>
    /// The SDK checks the data when a stream connects. Invalid data fails with a
    /// non-retryable <see cref="ZerobusErrorCode.InvalidArgument"/> error, unless the
    /// settings also use files (then the error is a retryable
    /// <see cref="ZerobusErrorCode.ChannelCreation"/> error). This method turns TLS on,
    /// and the last call between it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <param name="certificate">The certificate chain PEM text.</param>
    /// <param name="privateKey">The private key PEM text.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="certificate"/> or <paramref name="privateKey"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="certificate"/> or <paramref name="privateKey"/> is empty or contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsClientIdentityPem(string certificate, string privateKey)
    {
        ThrowIfConsumed();
        var cert = RequirePem(certificate, nameof(certificate));
        var key = RequirePem(privateKey, nameof(privateKey));
        _tlsSteps.Add((IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsClientIdentityPem(
                builder, cert, (nuint)cert.Length, key, (nuint)key.Length, ref result));
        return this;
    }

    /// <summary>
    /// Sets the client certificate chain and private key for mutual TLS on the Zerobus
    /// channel from two PEM files. This replaces any earlier client identity.
    /// </summary>
    /// <remarks>
    /// The SDK reads the files when a stream connects and again on each connect, so changed
    /// files are used on the next connect or reconnect. A missing, unreadable or
    /// non-regular file, or one larger than 1 MiB, fails with a non-retryable
    /// <see cref="ZerobusErrorCode.InvalidArgument"/> error. Content the SDK cannot use, such
    /// as a certificate that does not match its key, fails with a retryable
    /// <see cref="ZerobusErrorCode.ChannelCreation"/> error. If the SDK cannot read or use the
    /// files when it reuses a gRPC channel, it keeps that channel and logs a warning.
    /// Replace the certificate and the key together: write both into a new directory, then
    /// switch a symbolic link to that directory. Use absolute paths, because the SDK
    /// resolves a relative path when it opens the channel. This method turns TLS on, and
    /// the last call between it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <param name="certificatePath">The path of the certificate chain PEM file.</param>
    /// <param name="privateKeyPath">The path of the private key PEM file.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if a path is null.</exception>
    /// <exception cref="ArgumentException">Thrown if a path is empty or contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsClientIdentityFiles(string certificatePath, string privateKeyPath)
    {
        ThrowIfConsumed();
        RequireText(certificatePath, nameof(certificatePath));
        RequireText(privateKeyPath, nameof(privateKeyPath));
        _tlsSteps.Add((IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsClientIdentityFiles(builder, certificatePath, privateKeyPath, ref result));
        return this;
    }

    /// <summary>
    /// Sets the name the Zerobus channel checks the server certificate against: a DNS
    /// name or an IP address, with no scheme or port. This replaces any earlier domain
    /// name.
    /// </summary>
    /// <remarks>
    /// This method checks the value at once. This method turns TLS on, and the last call
    /// between it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <param name="domainName">The DNS name or IP address.</param>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="domainName"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="domainName"/> is empty or contains a NUL character.</exception>
    /// <exception cref="ZerobusException">
    /// Thrown (non-retryable, <see cref="ZerobusErrorCode.InvalidArgument"/>) if the value is not
    /// a DNS name or an IP address, for example <c>https://host:443</c>. The message names the value.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsDomainName(string domainName)
    {
        ThrowIfConsumed();
        RequireText(domainName, nameof(domainName));
        TlsStep step = (IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsDomainName(builder, domainName, ref result);
        // Check the value now with the native parser, on a builder that is then freed.
        var scratch = NativeInterop.SdkBuilderNew();
        try
        {
            ApplyTlsStep(scratch, step);
        }
        finally
        {
            NativeMethods.SdkBuilderFree(scratch);
        }
        _tlsSteps.Add(step);
        return this;
    }

    /// <summary>
    /// Stops the Zerobus channel from trusting the system CA certificates.
    /// </summary>
    /// <remarks>
    /// Add a CA certificate when you use it: with no CA certificate, stream creation fails
    /// with a non-retryable <see cref="ZerobusErrorCode.InvalidArgument"/> error. No method
    /// turns the system CA certificates on again. It does not change the OAuth token
    /// request to the workspace URL. This method turns TLS on, and the last call between
    /// it and <see cref="DisableTls"/> wins.
    /// </remarks>
    /// <returns>This builder, for chaining.</returns>
    /// <exception cref="ObjectDisposedException">Thrown if the builder has been consumed or disposed.</exception>
    public ZerobusSdkBuilder TlsWithoutNativeRoots()
    {
        ThrowIfConsumed();
        _tlsSteps.Add(static (IntPtr builder, ref CResult result) =>
            NativeMethods.SdkBuilderTlsWithoutNativeRoots(builder, ref result));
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
            {
                try
                {
                    NativeMethods.SdkBuilderTokenCacheEnabled(builderPtr, _tokenCacheEnabled.Value);
                }
                catch (EntryPointNotFoundException ex)
                {
                    throw NativeMethods.RequiresNewerFfi(
                        "zerobus_sdk_builder_token_cache_enabled", "TokenCacheEnabled", ex);
                }
            }
            if (_tokenRefreshBuffer.HasValue)
            {
                var bufferMs = NativeInterop.ToMilliseconds(_tokenRefreshBuffer)!.Value;
                try
                {
                    NativeMethods.SdkBuilderTokenRefreshBufferMs(builderPtr, bufferMs);
                }
                catch (EntryPointNotFoundException ex)
                {
                    throw NativeMethods.RequiresNewerFfi(
                        "zerobus_sdk_builder_token_refresh_buffer_ms", "TokenRefreshBuffer", ex);
                }
            }
            foreach (var step in _tlsSteps)
                ApplyTlsStep(builderPtr, step);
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

    internal static void ApplyTlsStep(IntPtr builder, TlsStep step)
    {
        var result = CResult.Create();
        bool ok;
        try
        {
            ok = step(builder, ref result);
        }
        catch (EntryPointNotFoundException ex)
        {
            // The TLS setters are additive, so a native library from before them passes
            // the ABI check but does not export them.
            throw TlsRequiresNewerFfi(ex);
        }
        if (!ok)
            throw NativeInterop.ToException(ref result)
                ?? new ZerobusException("Failed to apply a TLS setting", isRetryable: false);
    }

    private static ZerobusException TlsRequiresNewerFfi(EntryPointNotFoundException exception) =>
        new(
            $"The loaded zerobus_ffi native library does not export a TLS builder setter: {exception.Message}. The TLS settings need zerobus-ffi {TlsRequiredFfiVersion} or later. Install the native library that matches this SDK version.",
            isRetryable: false,
            ZerobusErrorCode.InvalidArgument,
            null);

    private static byte[] RequirePem(string value, string parameter)
    {
        RequireText(value, parameter);
        return System.Text.Encoding.UTF8.GetBytes(value);
    }

    private static void RequireText(string value, string parameter)
    {
        ArgumentException.ThrowIfNullOrEmpty(value, parameter);
        // A file path crosses as a C string, which the native side would cut at a NUL.
        // PEM data crosses as bytes with a length, so the NUL check is fail-closed there:
        // it rejects the input before the native side sees it.
        if (value.Contains('\0'))
            throw new ArgumentException("Value must not contain a NUL character.", parameter);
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
