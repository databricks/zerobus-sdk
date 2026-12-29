using System.Security.Cryptography;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// The authentication value for the stream create functions that take one.
/// Create it with <see cref="OAuth"/>, <see cref="Headers"/>,
/// <see cref="PersonalAccessToken"/>, or one of the <c>Federated</c> overloads.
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
    /// Reuse one value per identity: when the token cache is on (the default),
    /// tokens are cached per SDK, table, and value.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls it on native
    /// threads and cannot interrupt it. A call can still be running after a failed or canceled
    /// create returns; state it uses must stay valid until it returns. Set an IdP request timeout;
    /// do not wait on SDK calls that need the token being supplied. Do not call the stream it
    /// authenticates: a recreate or close of that stream can wait for this call to return
    /// (deadlock). On refresh failure, the SDK uses a still-valid cached token when available.
    /// Otherwise the error reaches create or recovery, which may retry it. An exception is
    /// retryable unless it is a <see cref="ZerobusException"/> with <see
    /// cref="ZerobusException.IsRetryable"/> false. A null or empty result, or one with a NUL
    /// character, is a non-retryable error.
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
    /// federation policy and no secret. Reuse one value per identity: when the
    /// token cache is on (the default), tokens are cached per SDK, table, and
    /// client ID. Values with the same client ID share tokens, so a supplier
    /// might not be called.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns an identity-provider token. It must be thread-safe. The SDK calls it on native
    /// threads and cannot interrupt it. A call can still be running after a failed or canceled
    /// create returns; state it uses must stay valid until it returns. Set an IdP request timeout;
    /// do not wait on SDK calls that need the token being supplied. Do not call the stream it
    /// authenticates: a recreate or close of that stream can wait for this call to return
    /// (deadlock). On refresh failure, the SDK uses a still-valid cached token when available.
    /// Otherwise the error reaches create or recovery, which may retry it. An exception is
    /// retryable unless it is a <see cref="ZerobusException"/> with <see
    /// cref="ZerobusException.IsRetryable"/> false. A null or empty result, or one with a NUL
    /// character, is a non-retryable error.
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
    /// Federated authentication with account federation and an asynchronous
    /// token supplier. Like <see cref="Federated(Func{string})"/>, but the
    /// supplier returns a task. See
    /// <see cref="Federated(Func{CancellationToken, Task{string}}, string)"/>
    /// for workload identity.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns a task with an identity-provider token. It must be thread-safe. The SDK calls it on
    /// native threads with no synchronization context, and blocks that thread until the task ends.
    /// A call can still be running after a failed or canceled create returns; state it uses must
    /// stay valid until it returns. The SDK currently passes <see cref="CancellationToken.None"/>,
    /// so set a timeout on the IdP request. The same rules as for <see
    /// cref="Federated(Func{string})"/> apply. An exception, or a faulted or canceled task, is
    /// retryable unless it is a <see cref="ZerobusException"/> with <see
    /// cref="ZerobusException.IsRetryable"/> false. A null task, a null or empty result, or one
    /// with a NUL character, is a non-retryable error.
    /// </param>
    /// <example>
    /// <code>
    /// var auth = StreamAuth.Federated(async cancellationToken =>
    ///     (await File.ReadAllTextAsync(tokenFile, cancellationToken)).Trim());
    /// </code>
    /// </example>
    /// <exception cref="ArgumentNullException"><paramref name="idpTokenSupplier"/> is null.</exception>
    public static StreamAuth Federated(Func<CancellationToken, Task<string>> idpTokenSupplier)
    {
        ArgumentNullException.ThrowIfNull(idpTokenSupplier);
        return new FederatedAuth(IdpTokenBridge.BlockOn(idpTokenSupplier), null);
    }

    /// <summary>
    /// Federated authentication with workload identity and an asynchronous
    /// token supplier. Like <see cref="Federated(Func{string}, string)"/>, but
    /// the supplier returns a task, with the rules of
    /// <see cref="Federated(Func{CancellationToken, Task{string}})"/>.
    /// </summary>
    /// <param name="idpTokenSupplier">
    /// Returns a task with an identity-provider token. See
    /// <see cref="Federated(Func{CancellationToken, Task{string}})"/>.
    /// </param>
    /// <param name="clientId">The service principal's client ID.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="idpTokenSupplier"/> or <paramref name="clientId"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="clientId"/> is empty, only white space, or contains a NUL character.
    /// </exception>
    public static StreamAuth Federated(Func<CancellationToken, Task<string>> idpTokenSupplier, string clientId)
    {
        ArgumentNullException.ThrowIfNull(idpTokenSupplier);
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        ZerobusSdk.ThrowIfHasNul(clientId, nameof(clientId));
        return new FederatedAuth(IdpTokenBridge.BlockOn(idpTokenSupplier), clientId);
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
