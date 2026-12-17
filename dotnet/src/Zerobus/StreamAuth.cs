namespace Databricks.Zerobus;

/// <summary>
/// Authentication for stream creation. Values can be reused for multiple streams.
/// </summary>
public abstract class StreamAuth
{
    private protected StreamAuth() { }

    /// <summary>Uses OAuth client credentials and the SDK's workspace URL.</summary>
    /// <param name="clientId">The OAuth client ID.</param>
    /// <param name="clientSecret">The OAuth client secret.</param>
    /// <returns>A reusable authentication value that does not expose its secret in ToString().</returns>
    /// <exception cref="ArgumentNullException">A credential is null.</exception>
    /// <exception cref="ArgumentException">A credential is empty.</exception>
    public static StreamAuth OAuth(string clientId, string clientSecret)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentException.ThrowIfNullOrEmpty(clientSecret);
        return new OAuthCredentials(clientId, clientSecret);
    }

    /// <summary>Uses headers from a custom provider. The SDK may call it from its own threads.</summary>
    /// <param name="provider">The custom headers provider.</param>
    /// <returns>A reusable authentication value.</returns>
    /// <exception cref="ArgumentNullException">The provider is null.</exception>
    public static StreamAuth Headers(IHeadersProvider provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return new HeadersProviderAuth(provider);
    }

    // Keep the deprecated credential overloads compatible with empty strings.
    internal static StreamAuth LegacyOAuth(string clientId, string clientSecret)
    {
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        return new OAuthCredentials(clientId, clientSecret);
    }

    internal sealed class OAuthCredentials(string clientId, string clientSecret) : StreamAuth
    {
        internal string ClientId { get; } = clientId;
        internal string ClientSecret { get; } = clientSecret;
        public override string ToString() => "StreamAuth.OAuth";
    }

    internal sealed class HeadersProviderAuth(IHeadersProvider provider) : StreamAuth
    {
        internal IHeadersProvider Provider { get; } = provider;
        public override string ToString() => "StreamAuth.Headers";
    }
}
