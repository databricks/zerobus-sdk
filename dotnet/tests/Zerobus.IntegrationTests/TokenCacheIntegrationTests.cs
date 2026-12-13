using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class TokenCacheIntegrationTests : IntegrationTestBase
{
    private const string ClientId = "id";
    private const string ClientSecret = "secret";

    /// <summary>
    /// Creates two streams on one SDK and counts the token requests made to the token endpoint.
    /// </summary>
    /// <param name="setup">Builder settings to apply. See <see cref="ConfigureBuilder"/>.</param>
    /// <param name="expiresIn">The <c>expires_in</c> value, in seconds, of the token the endpoint returns.</param>
    /// <param name="waitMs">Time to wait between the two stream creations.</param>
    /// <param name="expectedRequests">The number of token requests expected.</param>
    [TestCase("default", 3600, 0, 1)]
    [TestCase("cache_disabled", 3600, 0, 2)]
    [TestCase("cache_disabled_then_enabled", 3600, 0, 1)]
    [TestCase("short_lived_with_refresh_buffer", 5, 2600, 1)]
    public async Task CreateStream_TwoCreates_TokenRequestsMatchCacheSettings(
        string setup,
        int expiresIn,
        int waitMs,
        int expectedRequests)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200,
            $$"""{"access_token":"token-value","token_type":"Bearer","expires_in":{{expiresIn}}}""");
        await using var server = await MockServerFixture.StartAsync();

        server.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("token_cache_stream_1"),
            MockResponses.CreateStreamResponse("token_cache_stream_2"),
        ]);

        using var sdk = ConfigureBuilder(
                ZerobusSdk.CreateBuilder()
                    .Endpoint(server.ServerUrl)
                    .UnityCatalogUrl(endpoint.WorkspaceUrl)
                    .DisableTls(),
                setup)
            .Build();

        using var first = sdk.CreateStream(
            CreateTableProperties(),
            ClientId,
            ClientSecret,
            CreateDefaultOptions());
        Assert.That(first, Is.Not.Null);

        await Task.Delay(waitMs);

        using var second = sdk.CreateStream(
            CreateTableProperties(),
            ClientId,
            ClientSecret,
            CreateDefaultOptions());
        Assert.That(second, Is.Not.Null);

        Assert.That(endpoint.RequestCount, Is.EqualTo(expectedRequests));
    }

    private static ZerobusSdkBuilder ConfigureBuilder(ZerobusSdkBuilder builder, string setup) => setup switch
    {
        "default" => builder,
        "cache_disabled" => builder.TokenCacheEnabled(false),
        "cache_disabled_then_enabled" => builder.TokenCacheEnabled(false).TokenCacheEnabled(true),
        "short_lived_with_refresh_buffer" => builder.TokenRefreshBuffer(
            TimeSpan.FromMilliseconds(1000) + TimeSpan.FromTicks(9999)),
        _ => throw new ArgumentOutOfRangeException(nameof(setup), setup, "Unknown token cache setup."),
    };
}
