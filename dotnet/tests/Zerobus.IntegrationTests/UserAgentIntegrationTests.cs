#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class UserAgentIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task Build_WithoutSdkIdentifier_SendsDotnetDefaultUserAgentWithApplicationName()
    {
        var userAgent = await CaptureUserAgentAsync(
            "test_stream_user_agent_application_name",
            builder => builder.ApplicationName("my-app/1.0"));

        Assert.That(userAgent, Does.StartWith($"{SdkVersion.DefaultSdkIdentifier} my-app/1.0 "));
        Assert.That(userAgent, Does.Not.Contain("zerobus-sdk-rs/"));
    }

    [Test]
    public async Task Build_WithProducerId_SendsProducerBeforeApplicationName()
    {
        var userAgent = await CaptureUserAgentAsync(
            "test_stream_user_agent_producer_id",
            builder => builder.ProducerId("writer").ApplicationName("my-app/1.0"));

        Assert.That(userAgent, Does.StartWith($"{SdkVersion.DefaultSdkIdentifier} producer/writer my-app/1.0 "));
        Assert.That(userAgent, Does.Not.Contain("zerobus-sdk-rs/"));
    }

    [Test]
    public async Task Build_WithCustomSdkIdentifier_SendsCustomUserAgent()
    {
        var userAgent = await CaptureUserAgentAsync(
            "test_stream_user_agent_custom_identifier",
            builder => builder.SdkIdentifier("custom-sdk/1.0"));

        Assert.That(userAgent, Does.StartWith("custom-sdk/1.0 "));
        Assert.That(userAgent, Does.Not.Contain("zerobus-sdk-dotnet/"));
    }

    [TestCase("")]
    [TestCase("   ")]
    public async Task Build_WithBlankSdkIdentifier_SendsDotnetDefaultUserAgent(string sdkIdentifier)
    {
        var userAgent = await CaptureUserAgentAsync(
            "test_stream_user_agent_blank_identifier",
            builder => builder.SdkIdentifier(sdkIdentifier));

        Assert.That(userAgent, Does.StartWith($"{SdkVersion.DefaultSdkIdentifier} "));
    }

    private static async Task<string> CaptureUserAgentAsync(
        string streamId,
        Func<ZerobusSdkBuilder, ZerobusSdkBuilder> configure)
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse(streamId),
        ]);

        using var sdk = configure(ZerobusSdk.CreateBuilder()
                .Endpoint(fixture.ServerUrl)
                .UnityCatalogUrl("https://mock-uc.com")
                .DisableTls())
            .Build();

        using var stream = sdk.CreateStream(
            CreateTableProperties(),
            StreamAuth.Headers(new CountingHeadersProvider(new Dictionary<string, string>())),
            StreamConfigurationOptions.Default with { Recovery = false });

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("user-agent", out var userAgent), Is.True,
            $"no user-agent header observed; keys: {string.Join(", ", observedHeaders.Keys)}");
        return userAgent!;
    }
}

#pragma warning restore ZEROBUS0001
