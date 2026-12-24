using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ProxyIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task GrpcProxyAppliesExceptToHostsInNoGrpcProxy()
    {
        // proxy.runsettings supplies an invalid proxy and bypasses only 127.0.0.1.
        // Target the same mock service through two different host names.
        await using var fixture = await MockServerFixture.StartAsync();
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var options = CreateDefaultOptions();

        using var proxied = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl.Replace("127.0.0.1", "localhost"))
            .DisableTls()
            .Build();
        var error = Assert.Throws<ZerobusException>(() =>
            proxied.CreateJsonStream(new TableProperties(TestTableName), auth, options));
        Assert.That(error!.RawMessage, Does.Contain("failed to parse proxy URL"));

        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("direct")]);
        using var direct = CreateDefaultSdk(fixture);
        await using var stream = await direct.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, options);
        Assert.That(stream.IsClosed(), Is.False);
    }
}
