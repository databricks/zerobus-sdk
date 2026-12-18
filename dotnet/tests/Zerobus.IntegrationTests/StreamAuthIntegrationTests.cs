using System.Runtime.CompilerServices;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamAuthIntegrationTests : IntegrationTestBase
{
    [TestCase(false, false, false)]
    [TestCase(false, false, true)]
    [TestCase(false, true, false)]
    [TestCase(false, true, true)]
    [TestCase(true, false, false)]
    [TestCase(true, false, true)]
    [TestCase(true, true, false)]
    [TestCase(true, true, true)]
    public async Task ReusableAuthCreatesAndFlushesStreams(bool oauth, bool proto, bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var tokenEndpoint = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"test_token","token_type":"Bearer","expires_in":3600}""");
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("first"),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1), MockResponses.RecordAckResponse(2),
            MockResponses.CreateStreamResponse("second"),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1), MockResponses.RecordAckResponse(2),
        ]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(tokenEndpoint.WorkspaceUrl).DisableTls().Build();
        var auth = oauth ? StreamAuth.OAuth("id", "secret") : StreamAuth.Headers(new TestHeadersProvider());
        var options = CreateDefaultOptions();

        for (int streamIndex = 0; streamIndex < 2; streamIndex++)
        {
            if (proto)
            {
                await using var stream = asyncCreate
                    ? await sdk.CreateProtoStreamAsync(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options)
                    : sdk.CreateProtoStream(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options);
                for (int i = 0; i < 3; i++) stream.IngestRecord(new byte[] { 0x08, (byte)i });
                stream.Flush();
                stream.Close();
            }
            else
            {
                await using var stream = asyncCreate
                    ? await sdk.CreateJsonStreamAsync(TestTableName, auth, options)
                    : sdk.CreateJsonStream(TestTableName, auth, options);
                for (int i = 0; i < 3; i++) stream.IngestRecord($$"""{"id":{{i}}}""");
                stream.Flush();
                stream.Close();
            }
        }
        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers["authorization"], Is.EqualTo("Bearer test_token"));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task RejectedOAuthFails(bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var endpoint = await TokenEndpointFixture.StartAsync(401, """{"error":"invalid_client"}""");
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = StreamAuth.OAuth("id", "secret");
        if (asyncCreate)
            Assert.ThrowsAsync<ZerobusException>(async () => await sdk.CreateJsonStreamAsync(TestTableName, auth, CreateDefaultOptions()));
        else
            Assert.Throws<ZerobusException>(() => sdk.CreateJsonStream(TestTableName, auth, CreateDefaultOptions()));
    }

    [Test]
    public async Task CreateRejectsNullAuth()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var descriptor = TestDescriptor.CreateTestDescriptorProto();
        Assert.Throws<ArgumentNullException>(() => sdk.CreateStream(CreateTableProperties(), (StreamAuth)null!));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateJsonStream(TestTableName, (StreamAuth)null!));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateProtoStream(TestTableName, descriptor, (StreamAuth)null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await sdk.CreateStreamAsync(CreateTableProperties(), (StreamAuth)null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await sdk.CreateJsonStreamAsync(TestTableName, (StreamAuth)null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await sdk.CreateProtoStreamAsync(TestTableName, descriptor, (StreamAuth)null!));
    }

    [Test]
    public async Task DisposeDuringAsyncCreateKeepsNativeSdkAlive()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("delayed", delayMs: 200)]);
        var sdk = CreateDefaultSdk(fixture);
        var create = sdk.CreateJsonStreamAsync(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        sdk.Dispose();
        await using var stream = await create;
        Assert.That(stream, Is.Not.Null);
    }

    [Test]
    public async Task DisposeDuringAsyncRecreateKeepsNativeSdkAlive()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.CreateStreamResponse("recreated", delayMs: 300),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        var sdk = CreateDefaultSdk(fixture);
        await using var original = await sdk.CreateJsonStreamAsync(
            TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        await original.CloseAsync();
        var recreate = sdk.RecreateStreamAsync(original);
        Assert.That(recreate.IsCompleted, Is.False);
        sdk.Dispose();
        await using var stream = await recreate;
        for (int i = 0; i < 2; i++) stream.IngestRecord($$"""{"id":{{i}}}""");
        await stream.FlushAsync();
        await stream.CloseAsync();
    }

    [Test]
    public async Task SuccessfulStreamDisposalReleasesProvider()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("provider-lifetime"),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        var provider = CreateAndDisposeStream(fixture);
        for (int i = 0; i < 100 && provider.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            await Task.Delay(20);
        }
        Assert.That(provider.IsAlive, Is.False, "The disposed stream retained its provider");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference CreateAndDisposeStream(MockServerFixture fixture)
    {
        var provider = new TestHeadersProvider();
        var weak = new WeakReference(provider);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(provider), CreateDefaultOptions());
        for (int i = 0; i < 2; i++) stream.IngestRecord($$"""{"id":{{i}}}""");
        stream.Flush();
        return weak;
    }

    [Test]
    public async Task ObsoleteAsyncWrappersReturnFaultedTasks()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
#pragma warning disable CS0618
        Assert.ThrowsAsync<ArgumentNullException>(async () => await sdk.CreateStreamAsync(null!, "id", "secret"));
        var oauth = sdk.CreateJsonStreamAsync(TestTableName, null!, "secret");
        var headers = sdk.CreateJsonStreamWithHeadersProviderAsync(TestTableName, null!);
#pragma warning restore CS0618
        Assert.ThrowsAsync<ArgumentNullException>(async () => await oauth);
        Assert.ThrowsAsync<ArgumentNullException>(async () => await headers);
    }

    [Test]
    public async Task ObsoleteWrappersStillCreateStreams()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var endpoint = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"test_token","token_type":"Bearer","expires_in":3600}""");
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
#pragma warning disable CS0618
        using var first = sdk.CreateJsonStream(TestTableName, "", "", CreateDefaultOptions());
        await using var second = await sdk.CreateJsonStreamWithHeadersProviderAsync(TestTableName, new TestHeadersProvider(), CreateDefaultOptions());
#pragma warning restore CS0618
        Assert.That(first, Is.Not.Null);
        Assert.That(second, Is.Not.Null);
    }
}
