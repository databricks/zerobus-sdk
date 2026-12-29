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
    /// <param name="expectedRequests">The number of token requests expected.</param>
    [TestCase("default", 1)]
    [TestCase("cache_disabled", 2)]
    [TestCase("cache_disabled_then_enabled", 1)]
    public async Task CreateStream_TwoCreates_TokenRequestsMatchCacheSettings(
        string setup,
        int expectedRequests)
    {
        await using var target = await TokenTarget.StartAsync(expiresIn: 3600);

        using var sdk = ConfigureBuilder(target.CreateBuilder(), setup).Build();

        using var first = CreateStream(sdk);
        using var second = CreateStream(sdk);

        Assert.That(target.Endpoint.RequestCount, Is.EqualTo(expectedRequests));
    }

    /// <summary>
    /// Proves the refresh buffer reaches native in milliseconds. The token lives 6 s, so the
    /// lead is capped at 3 s. After 4 s, about 2 s remain: a 1 s lead keeps the cached token,
    /// a 3 s lead fetches a new one. A unit that is too large caps the 1 s lead at 3 s; a unit
    /// that is too small turns the 3 s lead into 3 ms. Either way one count changes.
    /// </summary>
    [Test]
    public async Task CreateStream_TokenRefreshBuffer_IsAppliedInMilliseconds()
    {
        await using var shortLead = await TokenTarget.StartAsync(expiresIn: 6);
        await using var longLead = await TokenTarget.StartAsync(expiresIn: 6);

        // The extra 9999 ticks are below 1 ms; they must be truncated, not rejected.
        using var shortLeadSdk = shortLead.CreateBuilder()
            .TokenRefreshBuffer(TimeSpan.FromMilliseconds(1000) + TimeSpan.FromTicks(9999))
            .Build();
        using var longLeadSdk = longLead.CreateBuilder()
            .TokenRefreshBuffer(TimeSpan.FromMilliseconds(3000))
            .Build();

        using var shortLeadFirst = CreateStream(shortLeadSdk);
        using var longLeadFirst = CreateStream(longLeadSdk);

        await Task.Delay(TimeSpan.FromSeconds(4));

        using var shortLeadSecond = CreateStream(shortLeadSdk);
        using var longLeadSecond = CreateStream(longLeadSdk);

        Assert.Multiple(() =>
        {
            Assert.That(shortLead.Endpoint.RequestCount, Is.EqualTo(1), "1 s lead must reuse the cached token");
            Assert.That(longLead.Endpoint.RequestCount, Is.EqualTo(2), "3 s lead must fetch a new token");
        });
    }

    private static JsonZerobusStream CreateStream(ZerobusSdk sdk)
    {
        var stream = sdk.CreateJsonStream(
            new TableProperties(TestTableName),
            StreamAuth.OAuth(ClientId, ClientSecret),
            CreateDefaultOptions());
        Assert.That(stream, Is.Not.Null);
        return stream;
    }

    private static ZerobusSdkBuilder ConfigureBuilder(ZerobusSdkBuilder builder, string setup) => setup switch
    {
        "default" => builder,
        "cache_disabled" => builder.TokenCacheEnabled(false),
        "cache_disabled_then_enabled" => builder.TokenCacheEnabled(false).TokenCacheEnabled(true),
        _ => throw new ArgumentOutOfRangeException(nameof(setup), setup, "Unknown token cache setup."),
    };

    /// <summary>
    /// A token endpoint and a mock Zerobus server that answers two stream creations.
    /// </summary>
    private sealed class TokenTarget : IAsyncDisposable
    {
        public TokenEndpointFixture Endpoint { get; }

        private readonly MockServerFixture _server;

        private TokenTarget(TokenEndpointFixture endpoint, MockServerFixture server)
        {
            Endpoint = endpoint;
            _server = server;
        }

        public static async Task<TokenTarget> StartAsync(int expiresIn)
        {
            var endpoint = await TokenEndpointFixture.StartAsync(
                200,
                $$"""{"access_token":"token-value","token_type":"Bearer","expires_in":{{expiresIn}}}""");
            var server = await MockServerFixture.StartAsync();
            server.MockServer.InjectResponses(TestTableName,
            [
                MockResponses.CreateStreamResponse("token_cache_stream_1"),
                MockResponses.CreateStreamResponse("token_cache_stream_2"),
            ]);
            return new TokenTarget(endpoint, server);
        }

        public ZerobusSdkBuilder CreateBuilder() => ZerobusSdk.CreateBuilder()
            .Endpoint(_server.ServerUrl)
            .UnityCatalogUrl(Endpoint.WorkspaceUrl)
            .DisableTls();

        public async ValueTask DisposeAsync()
        {
            await _server.DisposeAsync();
            await Endpoint.DisposeAsync();
        }
    }
}
