namespace Databricks.Zerobus;

/// <summary>
/// Returned by <see cref="ZerobusSdk.GetToken"/>. <see cref="ToString"/> redacts the token.
/// </summary>
public sealed class OAuthToken
{
    internal OAuthToken(string accessToken, DateTimeOffset? expiresAt)
    {
        AccessToken = accessToken;
        ExpiresAt = expiresAt;
    }

    /// <summary>The bearer token.</summary>
    public string AccessToken { get; }

    /// <summary>
    /// Measured from when the request was sent; <c>null</c> if the server reported no lifetime.
    /// </summary>
    public DateTimeOffset? ExpiresAt { get; }

    /// <inheritdoc/>
    public override string ToString() =>
        $"OAuthToken {{ AccessToken = <redacted>, ExpiresAt = {ExpiresAt?.ToString("O")} }}";
}
