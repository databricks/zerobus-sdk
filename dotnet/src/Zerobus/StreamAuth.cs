namespace Databricks.Zerobus;

/// <summary>
/// The authentication value for the stream create functions that take one
/// (Beta). Create it with <see cref="OAuth"/> or <see cref="Headers"/>.
/// </summary>
/// <remarks>
/// The variants are fixed: code outside the SDK cannot add new ones. A value is
/// immutable and can be used for several streams; then the SDK can call a
/// headers provider from several threads at the same time.
/// <see cref="object.ToString"/> never shows the client secret.
/// </remarks>
public abstract class StreamAuth
{
    private protected StreamAuth()
    {
    }

    /// <summary>
    /// OAuth with a service principal's client credentials (Beta). The SDK mints
    /// the token from its workspace URL, set with
    /// <see cref="ZerobusSdkBuilder.UnityCatalogUrl"/>.
    /// </summary>
    /// <param name="clientId">The OAuth client ID.</param>
    /// <param name="clientSecret">The OAuth client secret.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="clientId"/> or <paramref name="clientSecret"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="clientId"/> or <paramref name="clientSecret"/> is empty.
    /// </exception>
    public static StreamAuth OAuth(string clientId, string clientSecret)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentException.ThrowIfNullOrEmpty(clientSecret);
        return new OAuthCredentials(clientId, clientSecret);
    }

    /// <summary>
    /// Authentication headers from a custom provider (Beta). The SDK calls
    /// <paramref name="provider"/> on its own threads; see
    /// <see cref="IHeadersProvider"/>. When one value serves several streams,
    /// the SDK can call the provider from several threads at the same time.
    /// </summary>
    /// <param name="provider">The headers provider.</param>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> is null.</exception>
    public static StreamAuth Headers(IHeadersProvider provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return new HeadersProviderAuth(provider);
    }

    /// <summary>The <see cref="OAuth"/> variant.</summary>
    internal sealed class OAuthCredentials : StreamAuth
    {
        internal OAuthCredentials(string clientId, string clientSecret)
        {
            ClientId = clientId;
            ClientSecret = clientSecret;
        }

        internal string ClientId { get; }

        internal string ClientSecret { get; }

        /// <inheritdoc />
        public override string ToString() => $"StreamAuth.OAuth(ClientId = {ClientId}, ClientSecret = ***)";
    }

    /// <summary>The <see cref="Headers"/> variant.</summary>
    internal sealed class HeadersProviderAuth : StreamAuth
    {
        internal HeadersProviderAuth(IHeadersProvider provider)
        {
            Provider = provider;
        }

        internal IHeadersProvider Provider { get; }

        /// <inheritdoc />
        public override string ToString() => "StreamAuth.Headers";
    }
}
