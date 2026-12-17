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
        RejectNul(clientId, nameof(clientId));
        RejectNul(clientSecret, nameof(clientSecret));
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

    /// <summary>Uses a personal access token scoped to Zerobus (Private Preview).</summary>
    /// <remarks>Requires server enablement and the native pat-auth feature. Unavailable for Arrow.</remarks>
    public static StreamAuth PersonalAccessToken(string token)
    {
        ArgumentNullException.ThrowIfNull(token);
        if (string.IsNullOrWhiteSpace(token))
            throw new ZerobusException("personal access token must not be empty", isRetryable: false);
        RejectNul(token, nameof(token));
        return new PatAuth(token);
    }

    /// <summary>Obtains headers asynchronously during creation and recovery.</summary>
    /// <remarks>
    /// The token is shared by all streams using this authentication value. Cancel it
    /// to stop supplying credentials, including on future recovery attempts.
    /// </remarks>
    public static StreamAuth HeadersAsync(IAsyncHeadersProvider provider, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return Headers(new AsyncHeadersAdapter(provider, cancellationToken));
    }

    /// <summary>Exchanges an external identity provider token for a Databricks token.</summary>
    /// <param name="tokenSupplier">Thread-safe supplier called on a native blocking thread.
    /// Throw a retryable ZerobusException to report a temporary failure.</param>
    /// <param name="clientId">Service principal ID for workload identity federation.
    /// Omit for account-level federation.</param>
    public static StreamAuth Federated(Func<string> tokenSupplier, string? clientId = null)
    {
        ArgumentNullException.ThrowIfNull(tokenSupplier);
        if (clientId is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
            RejectNul(clientId, nameof(clientId));
        }
        return new FederatedAuth(tokenSupplier, clientId);
    }

    /// <summary>Exchanges tokens from an asynchronous identity provider.</summary>
    /// <param name="tokenSupplier">Thread-safe supplier of a fresh external token on demand.</param>
    /// <param name="clientId">Service principal ID, or null for account-level federation.</param>
    /// <param name="cancellationToken">Shared by all streams using this authentication value.
    /// Cancel it to stop supplying tokens on future refresh attempts.</param>
    public static StreamAuth FederatedAsync(Func<CancellationToken, Task<string>> tokenSupplier,
        string? clientId = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tokenSupplier);
        return Federated(() => InvokeAsync(tokenSupplier, cancellationToken), clientId);
    }

    // The C callback contract is synchronous. Run user code without a caller's
    // synchronization context, including when a sync create originates on a UI thread.
    private static T InvokeAsync<T>(Func<CancellationToken, Task<T>> callback, CancellationToken token) =>
        Task.Run(() => callback(token), token).GetAwaiter().GetResult();

    private static void RejectNul(string value, string name)
    {
        if (value.Contains('\0'))
            throw new ArgumentException("Credentials cannot contain a NUL character.", name);
    }

    private sealed class AsyncHeadersAdapter(IAsyncHeadersProvider provider, CancellationToken token) : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => InvokeAsync(provider.GetHeadersAsync, token);

        public IReadOnlyDictionary<string, ReadOnlyMemory<byte>>? GetBinaryHeaders() =>
            InvokeAsync(provider.GetBinaryHeadersAsync, token);
    }

    internal sealed class PatAuth(string token) : StreamAuth
    {
        internal string Token { get; } = token;
        public override string ToString() => "StreamAuth.PersonalAccessToken";
    }

    internal sealed class FederatedAuth(Func<string> supplyToken, string? clientId) : StreamAuth
    {
        internal Func<string> SupplyToken { get; } = supplyToken;
        internal string? ClientId { get; } = clientId;
        // Distinct account-level identities must never share an exchanged token.
        internal string CacheIdentity { get; } = Guid.NewGuid().ToString("N");
        public override string ToString() => "StreamAuth.Federated";
    }

    // Keep the deprecated credential overloads compatible with empty strings.
    internal static StreamAuth LegacyOAuth(string clientId, string clientSecret)
    {
        ArgumentNullException.ThrowIfNull(clientId);
        ArgumentNullException.ThrowIfNull(clientSecret);
        RejectNul(clientId, nameof(clientId));
        RejectNul(clientSecret, nameof(clientSecret));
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
