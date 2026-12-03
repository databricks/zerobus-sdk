using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class UserAgentIntegrationTests : IntegrationTestBase
{
    private static string ExpectedDotnetSdkIdentifier()
    {
        return $"zerobus-sdk-dotnet/{typeof(ZerobusSdk).Assembly.GetName().Version!.ToString(3)}";
    }

    [Test]
    public async Task Build_WithoutSdkIdentifier_SendsDotnetDefaultUserAgentWithApplicationName()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_user_agent_application_name"),
        ]);

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .ApplicationName("my-app/1.0")
            .Build();

        using var stream = sdk.CreateStreamWithHeadersProvider(
            CreateTableProperties(),
            new CountingHeadersProvider(new Dictionary<string, string>()),
            StreamConfigurationOptions.Default with { Recovery = false });

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("user-agent", out var userAgent), Is.True,
            $"no user-agent header observed; keys: {string.Join(", ", observedHeaders.Keys)}");
        Assert.That(userAgent, Does.StartWith($"{ExpectedDotnetSdkIdentifier()} my-app/1.0 "));
        Assert.That(userAgent, Does.Not.Contain("zerobus-sdk-rs/"));
    }

    [Test]
    public async Task Build_WithCustomSdkIdentifier_SendsCustomUserAgent()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_user_agent_custom_identifier"),
        ]);

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .SdkIdentifier("custom-sdk/1.0")
            .Build();

        using var stream = sdk.CreateStreamWithHeadersProvider(
            CreateTableProperties(),
            new CountingHeadersProvider(new Dictionary<string, string>()),
            StreamConfigurationOptions.Default with { Recovery = false });

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("user-agent", out var userAgent), Is.True,
            $"no user-agent header observed; keys: {string.Join(", ", observedHeaders.Keys)}");
        Assert.That(userAgent, Does.StartWith("custom-sdk/1.0 "));
        Assert.That(userAgent, Does.Not.Contain("zerobus-sdk-dotnet/"));
    }

    [TestCase("")]
    [TestCase("   ")]
    public async Task Build_WithBlankSdkIdentifier_SendsDotnetDefaultUserAgent(string sdkIdentifier)
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_user_agent_blank_identifier"),
        ]);

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .SdkIdentifier(sdkIdentifier)
            .Build();

        using var stream = sdk.CreateStreamWithHeadersProvider(
            CreateTableProperties(),
            new CountingHeadersProvider(new Dictionary<string, string>()),
            StreamConfigurationOptions.Default with { Recovery = false });

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("user-agent", out var userAgent), Is.True,
            $"no user-agent header observed; keys: {string.Join(", ", observedHeaders.Keys)}");
        Assert.That(userAgent, Does.StartWith($"{ExpectedDotnetSdkIdentifier()} "));
    }
}
