using System.Security.Cryptography;

namespace Databricks.Zerobus;

/// <summary>
/// The authentication value for the stream create functions that take one.
/// Create it with <see cref="OAuth"/>, <see cref="Headers"/>,
/// <see cref="PersonalAccessToken"/>, or <see cref="Federated(Func{string})"/>.
/// </summary>
/// <remarks>
/// The variants are fixed: code outside the SDK cannot add new ones. A value is
/// immutable and can be used for several streams; then the SDK can call a
/// headers provider or an identity-provider token supplier from several
/// threads at the same time.
/// <see cref="object.ToString"/> never shows the client secret or the token.
/// </remarks>
public abstract class StreamAuth
{
    private protected StreamAuth()
    {
    }

    /// <summary>
    /// OAuth with a service principal's client credentials. The SDK mints
    /// the token from its workspace URL, set with
    /// <see cref="ZerobusSdkBuilder.UnityCatalogUrl"/>.
    /// </summary>
    /// <param name="clientId">The OAuth client ID.</param>
    /// <param name="clientSecret">The OAuth client secret.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="clientId"/> or <paramref name="clientSecret"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="clientId"/> or <paramref name="clientSecret"/> is empty or contains a NUL character.
    /// </exception>
    public static StreamAuth OAuth(string clientId, string clientSecret)
    {
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentException.ThrowIfNullOrEmpty(clientSecret);
        RejectNul(clientId, nameof(clientId));
        RejectNul(clientSecret, nameof(clientSecret));
        return new OAuthCredentials(clientId, clientSecret);
    }

    private static void RejectNul(string value, string parameter)
    {
        if (value.Contains('\0'))
            throw new ArgumentException("Value must not contain a NUL character.", parameter);
    }

    /// <summary>
    /// Authentication headers from a custom provider. The SDK calls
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

    /// <summary>
    /// Authentication with a personal access token (PAT). Private Preview:
    /// the server must enable it for your workspace. The SDK sends the token
    /// as it is and does not refresh it. Stream creation requires a native
    /// library built with the pat-auth feature.
    /// </summary>
    /// <param name="token">The personal access token.</param>
    /// <exception cref="ArgumentNullException"><paramref name="token"/> is null.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="token"/> is empty, only white space, or contains a NUL character.
    /// </exception>
    public static StreamAuth PersonalAccessToken(string token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token);
        RejectNul(token, nameof(token));
        return new PersonalAccessTokenAuth(token);
    }

    /// <summary>
    /// Federated authentication with account federation. The SDK exchanges
    /// the identity-provider token from <paramref name="idpTokenSupplier"/>
    /// for a Databricks token at its workspace URL, set with
    /// <see cref="ZerobusSdkBuilder.UnityCatalogUrl"/>. A federation policy
    /// must already be configured in Databricks. No Databricks service
    /// principal is used: the token's subject resolves to an identity synced
    /// into Databricks, for example through automatic identity management. See
    /// <see cref="Federated(Func{string}, string)"/> for workload identity.
    /// Reuse one value per identity: tokens are cached per SDK, table, and value.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls
    /// it on native threads and cannot interrupt it. Set an IdP request timeout;
    /// do not wait on SDK calls that need the token being supplied. Do not call the stream it authenticates:
    /// a recreate or close of that stream can wait for this call to return (deadlock). On refresh
    /// failure, the SDK uses a still-valid cached token when available. Otherwise
    /// the error reaches create or recovery, which may retry it. An exception is
    /// retryable unless it is a <see cref="ZerobusException"/> with
    /// <see cref="ZerobusException.IsRetryable"/> false. A null or empty result,
    /// or one with a NUL character, is a non-retryable error.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="idpTokenSupplier"/> is null.</exception>
    public static StreamAuth Federated(Func<string> idpTokenSupplier)
    {
        ArgumentNullException.ThrowIfNull(idpTokenSupplier);
        return new FederatedAuth(idpTokenSupplier, null);
    }

    /// <summary>
    /// Federated authentication with workload identity. Like
    /// <see cref="Federated(Func{string})"/>, and the token exchange at the
    /// workspace URL (<see cref="ZerobusSdkBuilder.UnityCatalogUrl"/>) also
    /// sends <paramref name="clientId"/>. The SDK authenticates as the
    /// Databricks service principal with that client ID; it must have a
    /// federation policy and no secret. Reuse one value per identity: tokens
    /// are cached per SDK, table, and client ID. Values with the same client ID
    /// share tokens, so a supplier might not be called.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls
    /// it on native threads and cannot interrupt it. Set an IdP request timeout;
    /// do not wait on SDK calls that need the token being supplied. Do not call the stream it authenticates:
    /// a recreate or close of that stream can wait for this call to return (deadlock). On refresh
    /// failure, the SDK uses a still-valid cached token when available. Otherwise
    /// the error reaches create or recovery, which may retry it. An exception is
    /// retryable unless it is a <see cref="ZerobusException"/> with
    /// <see cref="ZerobusException.IsRetryable"/> false. A null or empty result,
    /// or one with a NUL character, is a non-retryable error.
    /// </param>
    /// <param name="clientId">The service principal's client ID.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="idpTokenSupplier"/> or <paramref name="clientId"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="clientId"/> is empty, only white space, or contains a NUL character.
    /// </exception>
    public static StreamAuth Federated(Func<string> idpTokenSupplier, string clientId)
    {
        ArgumentNullException.ThrowIfNull(idpTokenSupplier);
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        RejectNul(clientId, nameof(clientId));
        return new FederatedAuth(idpTokenSupplier, clientId);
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

    /// <summary>Exchanges tokens from an asynchronous identity provider.</summary>
    /// <param name="tokenSupplier">Thread-safe supplier of a fresh external token on demand.</param>
    /// <param name="clientId">Service principal ID, or null for account-level federation.</param>
    /// <param name="cancellationToken">Shared by all streams using this authentication value.
    /// Cancel it to stop supplying tokens on future refresh attempts.</param>
    public static StreamAuth FederatedAsync(Func<CancellationToken, Task<string>> tokenSupplier,
        string? clientId = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tokenSupplier);
        string Supply() => InvokeAsync(tokenSupplier, cancellationToken);
        return clientId is null ? Federated(Supply) : Federated(Supply, clientId);
    }

    // The C callback contract is synchronous. Run user code without a caller's
    // synchronization context, including when a sync create originates on a UI thread.
    private static T InvokeAsync<T>(Func<CancellationToken, Task<T>> callback, CancellationToken token)
    {
        try
        {
            return Task.Run(() => callback(token), token).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw new ZerobusException("The credential supplier was canceled.", isRetryable: false);
        }
    }

    private sealed class AsyncHeadersAdapter(IAsyncHeadersProvider provider, CancellationToken token) : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => InvokeAsync(provider.GetHeadersAsync, token);

        public IReadOnlyDictionary<string, ReadOnlyMemory<byte>>? GetBinaryHeaders() =>
            InvokeAsync(provider.GetBinaryHeadersAsync, token);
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

    /// <summary>The <see cref="PersonalAccessToken"/> variant.</summary>
    internal sealed class PersonalAccessTokenAuth : StreamAuth
    {
        internal PersonalAccessTokenAuth(string token)
        {
            Token = token;
        }

        internal string Token { get; }

        /// <inheritdoc />
        public override string ToString() => "StreamAuth.PersonalAccessToken(Token = ***)";
    }

    /// <summary>The <see cref="Federated(Func{string})"/> variant.</summary>
    internal sealed class FederatedAuth : StreamAuth
    {
        internal FederatedAuth(Func<string> idpTokenSupplier, string? clientId)
        {
            IdpTokenSupplier = idpTokenSupplier;
            ClientId = clientId;
            // Account federation needs a stable identity separate from the supplier pointer.
            CacheIdentity = "dotnet:" + Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant();
        }

        internal Func<string> IdpTokenSupplier { get; }

        internal string? ClientId { get; }

        internal string CacheIdentity { get; }

        /// <inheritdoc />
        public override string ToString() =>
            ClientId is null ? "StreamAuth.Federated" : $"StreamAuth.Federated(ClientId = {ClientId})";
    }
}
