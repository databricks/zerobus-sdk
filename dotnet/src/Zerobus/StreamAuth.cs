using System.Security.Cryptography;

namespace Databricks.Zerobus;

/// <summary>
/// The authentication value for the stream create functions that take one.
/// Create it with <see cref="OAuth"/>, <see cref="Headers"/>,
/// <see cref="PersonalAccessToken"/>, or <see cref="Federated(Func{string})"/>, or with the
/// asynchronous <see cref="Federated(Func{CancellationToken, Task{string}}, CancellationToken)"/>.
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
        ZerobusSdk.ThrowIfHasNul(clientId, nameof(clientId));
        ZerobusSdk.ThrowIfHasNul(clientSecret, nameof(clientSecret));
        return new OAuthCredentials(clientId, clientSecret);
    }

    /// <summary>
    /// Authentication headers from a custom provider. The SDK calls
    /// <paramref name="provider"/> on its own threads; see
    /// <see cref="IHeadersProvider"/>. When one value serves several streams,
    /// the SDK can call the provider from several threads at the same time.
    /// The SDK passes <paramref name="cancellationToken"/> to <see cref="IHeadersProvider.GetHeadersAsync"/>.
    /// The token is shared by all streams using this value. The SDK does not call
    /// <paramref name="provider"/> once the token is canceled: each later header request fails
    /// with a non-retryable <see cref="ZerobusException"/>. A call already running is not
    /// interrupted; if it then throws <see cref="OperationCanceledException"/>, that is the same
    /// error. Other exceptions keep the usual classification. Providers that implement only
    /// <see cref="IHeadersProvider.GetHeaders"/> cannot observe the token, but the SDK still stops
    /// calling them.
    /// </summary>
    /// <param name="provider">The headers provider. Bound the duration of each call.</param>
    /// <param name="cancellationToken">
    /// Cancel it only after the streams that use this value are closed. After cancellation, if a reconnect
    /// needs another header fetch, even during a final Flush or Close, it fails rather than calling the
    /// provider again. The default never cancels.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="provider"/> is null.</exception>
    public static StreamAuth Headers(IHeadersProvider provider, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return new HeadersProviderAuth(provider, cancellationToken);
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
        ZerobusSdk.ThrowIfHasNul(token, nameof(token));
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
    /// do not wait on SDK calls that need the token being supplied. While a recreate opens a replacement
    /// for the stream it authenticates, the supplier may close or dispose that source stream,
    /// but keep it until the recreate returns if you may need to retry; a retry can write some
    /// records twice. Arrow streams are an exception: an Arrow recreate holds the source until
    /// the replacement opens, and the open waits for this call, so do not call an Arrow source
    /// stream from here. At other times, do not
    /// call that stream: a close can wait for a running Flush that is waiting for this call. On refresh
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
    /// do not wait on SDK calls that need the token being supplied. While a recreate opens a replacement
    /// for the stream it authenticates, the supplier may close or dispose that source stream,
    /// but keep it until the recreate returns if you may need to retry; a retry can write some
    /// records twice. Arrow streams are an exception: an Arrow recreate holds the source until
    /// the replacement opens, and the open waits for this call, so do not call an Arrow source
    /// stream from here. At other times, do not
    /// call that stream: a close can wait for a running Flush that is waiting for this call. On refresh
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
        ZerobusSdk.ThrowIfHasNul(clientId, nameof(clientId));
        return new FederatedAuth(idpTokenSupplier, clientId);
    }

    /// <summary>
    /// Federated authentication with account federation, and an asynchronous supplier. Like
    /// <see cref="Federated(Func{string})"/>, the SDK exchanges the identity-provider token
    /// from <paramref name="tokenSupplier"/> for a Databricks token at its workspace URL.
    /// </summary>
    /// <param name="tokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls it on native
    /// threads and cannot interrupt it: bound each call, for example with an IdP request timeout,
    /// and do not wait on SDK calls that need the token being supplied. While a recreate opens a
    /// replacement for the stream it authenticates, the supplier may close or dispose that source
    /// stream, but keep it until the recreate returns if you may need to retry; a retry can write some
    /// records twice. Arrow streams are an exception: an Arrow recreate holds the source until the replacement
    /// opens, and the open waits for this call, so do not call an Arrow source stream from here. At other times,
    /// do not call that stream: a close can wait for a running Flush that is
    /// waiting for this call. An exception is retryable unless it is a <see cref="ZerobusException"/> with
    /// <see cref="ZerobusException.IsRetryable"/> false. A null or empty result, or one with a NUL
    /// character, is a non-retryable error. Do not put secrets in exception messages.
    /// </param>
    /// <param name="cancellationToken">
    /// Shared by all streams using this value. Once it is canceled, the SDK does not call
    /// <paramref name="tokenSupplier"/> again, so a create or recovery that needs a new token fails
    /// with a non-retryable error. A cached token can still serve one until it expires, or longer
    /// with workload identity while another value with the same client ID refreshes it. With
    /// <see cref="ZerobusSdkBuilder.TokenCacheEnabled"/> set to false, every create and recovery
    /// that starts after the cancel fails. Cancel only once the streams that use this value are closed.
    /// A reconnect that needs a new token, including during a final Flush or Close, fails instead of fetching one.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="tokenSupplier"/> is null.</exception>
    public static StreamAuth Federated(Func<CancellationToken, Task<string>> tokenSupplier,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tokenSupplier);
        return Federated(() => SupplyToken(tokenSupplier, cancellationToken));
    }

    /// <summary>
    /// Federated authentication with workload identity, and an asynchronous supplier. Like
    /// <see cref="Federated(Func{string}, string)"/>, the token exchange also sends
    /// <paramref name="clientId"/>.
    /// </summary>
    /// <param name="tokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls it on native
    /// threads and cannot interrupt it: bound each call, for example with an IdP request timeout,
    /// and do not wait on SDK calls that need the token being supplied. While a recreate opens a
    /// replacement for the stream it authenticates, the supplier may close or dispose that source
    /// stream, but keep it until the recreate returns if you may need to retry; a retry can write some
    /// records twice. Arrow streams are an exception: an Arrow recreate holds the source until the replacement
    /// opens, and the open waits for this call, so do not call an Arrow source stream from here. At other times,
    /// do not call that stream: a close can wait for a running Flush that is
    /// waiting for this call. An exception is retryable unless it is a <see cref="ZerobusException"/> with
    /// <see cref="ZerobusException.IsRetryable"/> false. A null or empty result, or one with a NUL
    /// character, is a non-retryable error. Do not put secrets in exception messages.
    /// </param>
    /// <param name="clientId">The service principal's client ID.</param>
    /// <param name="cancellationToken">
    /// Shared by all streams using this value. Once it is canceled, the SDK does not call
    /// <paramref name="tokenSupplier"/> again, so a create or recovery that needs a new token fails
    /// with a non-retryable error. A cached token can still serve one until it expires, or longer
    /// with workload identity while another value with the same client ID refreshes it. With
    /// <see cref="ZerobusSdkBuilder.TokenCacheEnabled"/> set to false, every create and recovery
    /// that starts after the cancel fails. Cancel only once the streams that use this value are closed.
    /// A reconnect that needs a new token, including during a final Flush or Close, fails instead of fetching one.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="tokenSupplier"/> or <paramref name="clientId"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="clientId"/> is empty, only white space, or contains a NUL character.
    /// </exception>
    public static StreamAuth Federated(Func<CancellationToken, Task<string>> tokenSupplier, string clientId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tokenSupplier);
        return Federated(() => SupplyToken(tokenSupplier, cancellationToken), clientId);
    }

    // The native callback is synchronous and runs on a blocking thread, so the supplier is
    // called directly. A caller's synchronization context is cleared so a continuation in
    // the supplier can't post back to it.
    private static string SupplyToken(Func<CancellationToken, Task<string>> tokenSupplier, CancellationToken token)
    {
        if (token.IsCancellationRequested)
            throw CanceledCredentialError();
        var synchronizationContext = SynchronizationContext.Current;
        try
        {
            SynchronizationContext.SetSynchronizationContext(null);
            var pending = tokenSupplier(token)
                ?? throw new ZerobusException("The identity-provider token supplier returned no token.", isRetryable: false);
            return pending.GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw CanceledCredentialError();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(synchronizationContext);
        }
    }

    // The error for a credential call after its lifetime token is canceled.
    internal static ZerobusException CanceledCredentialError() =>
        new("The credential supplier was canceled.", isRetryable: false);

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
        internal HeadersProviderAuth(IHeadersProvider provider, CancellationToken cancellationToken)
        {
            Provider = provider;
            CancellationToken = cancellationToken;
        }

        internal IHeadersProvider Provider { get; }

        internal CancellationToken CancellationToken { get; }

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
