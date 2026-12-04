using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class OAuthTokenIntegrationTests : IntegrationTestBase
{
    private const string AccessToken = "secret-token-value";

    private static OAuthToken GetToken(string workspaceUrl) =>
        ZerobusSdk.GetToken(workspaceUrl, TestTableName, "id", "secret", "ws");

    [Test]
    public async Task GetToken_ReturnsTokenAndExpiry()
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200,
            $$"""{"access_token":"{{AccessToken}}","token_type":"Bearer","expires_in":3600}""");

        var before = DateTimeOffset.UtcNow;
        var token = GetToken(endpoint.WorkspaceUrl);
        var after = DateTimeOffset.UtcNow;

        Assert.That(token.AccessToken, Is.EqualTo(AccessToken));
        Assert.That(
            token.ExpiresAt!.Value.ToUnixTimeMilliseconds(),
            Is.InRange(
                before.AddHours(1).ToUnixTimeMilliseconds(),
                after.AddHours(1).ToUnixTimeMilliseconds()));
        Assert.That(token.ToString(), Does.Not.Contain(AccessToken));
    }

    [Test]
    public async Task GetToken_RejectedRequest_ThrowsNonRetryable()
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            401,
            """{"error":"invalid_client"}""");

        var ex = Assert.Throws<ZerobusException>(() => GetToken(endpoint.WorkspaceUrl));

        Assert.That(ex!.IsRetryable, Is.False);
    }
}
