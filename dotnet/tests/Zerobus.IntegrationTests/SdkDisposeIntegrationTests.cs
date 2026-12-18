#pragma warning disable CS0618 // Exercise legacy untyped stream APIs.
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class SdkDisposeIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task DisposeAsync_ThenCreateCalls_ThrowObjectDisposedException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var sdk = CreateDefaultSdk(fixture);
        var properties = CreateTableProperties();
        var descriptor = properties.DescriptorProto!;
        var options = CreateDefaultOptions();
        var provider = new TestHeadersProvider();
        var oauth = StreamAuth.OAuth("client-id", "client-secret");
        var headers = StreamAuth.Headers(provider);
        const string tableName = TestTableName;
        const string token = "test-token";

        await sdk.DisposeAsync();

#pragma warning disable ZEROBUS0001
        Action[] createCalls =
        [
            () => sdk.CreateStream(properties, "client-id", "client-secret", options),
            () => _ = sdk.CreateStreamAsync(properties, "client-id", "client-secret", options),
            () => sdk.CreateJsonStream(tableName, "client-id", "client-secret", options),
            () => _ = sdk.CreateJsonStreamAsync(tableName, "client-id", "client-secret", options),
            () => sdk.CreateProtoStream(tableName, descriptor, "client-id", "client-secret", options),
            () => _ = sdk.CreateProtoStreamAsync(tableName, descriptor, "client-id", "client-secret", options),
            () => sdk.CreateStreamWithHeadersProvider(properties, provider, options),
            () => _ = sdk.CreateStreamWithHeadersProviderAsync(properties, provider, options),
            () => sdk.CreateJsonStreamWithHeadersProvider(tableName, provider, options),
            () => _ = sdk.CreateJsonStreamWithHeadersProviderAsync(tableName, provider, options),
            () => sdk.CreateProtoStreamWithHeadersProvider(tableName, descriptor, provider, options),
            () => _ = sdk.CreateProtoStreamWithHeadersProviderAsync(tableName, descriptor, provider, options),
        ];
#pragma warning restore ZEROBUS0001
        createCalls =
        [
            .. createCalls,
            () => sdk.CreateStream(properties, oauth, options),
            () => _ = sdk.CreateStreamAsync(properties, oauth, options),
            () => sdk.CreateJsonStream(tableName, oauth, options),
            () => _ = sdk.CreateJsonStreamAsync(tableName, oauth, options),
            () => sdk.CreateProtoStream(tableName, descriptor, oauth, options),
            () => _ = sdk.CreateProtoStreamAsync(tableName, descriptor, oauth, options),
            () => sdk.CreateStream(properties, headers, options),
            () => _ = sdk.CreateStreamAsync(properties, headers, options),
            () => sdk.CreateJsonStream(tableName, headers, options),
            () => _ = sdk.CreateJsonStreamAsync(tableName, headers, options),
            () => sdk.CreateProtoStream(tableName, descriptor, headers, options),
            () => _ = sdk.CreateProtoStreamAsync(tableName, descriptor, headers, options),
            () => sdk.CreateStreamWithPersonalAccessToken(properties, token, options),
            () => _ = sdk.CreateStreamWithPersonalAccessTokenAsync(properties, token, options),
            () => sdk.CreateJsonStreamWithPersonalAccessToken(tableName, token, options),
            () => _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(tableName, token, options),
            () => sdk.CreateProtoStreamWithPersonalAccessToken(tableName, descriptor, token, options),
            () => _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(tableName, descriptor, token, options),
        ];

        foreach (var create in createCalls)
            Assert.Throws<ObjectDisposedException>(() => create());
    }

    [Test]
    public async Task DisposeAsync_CalledRepeatedly_AndAfterDispose_IsSafe()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var sdk = CreateDefaultSdk(fixture);

        sdk.Dispose();
        await sdk.DisposeAsync();
        Assert.That(async () => await sdk.DisposeAsync(), Throws.Nothing);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateAsyncPendingAtSdkDispose_CompletesAndIngests(bool asyncDispose)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pending_at_dispose", delayMs: 1000),
            MockResponses.RecordAckResponse(0),
        ]);

        var sdk = CreateDefaultSdk(fixture);
        var createTask = sdk.CreateStreamAsync(CreateTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "the native create must reach the server");
        if (asyncDispose)
            await sdk.DisposeAsync();
        else
            sdk.Dispose();
        Assert.That(createTask.IsCompleted, Is.False, "the delayed create must still be pending after disposal");

        using var stream = await createTask;
        _ = stream.IngestRecord("after-sdk-dispose"u8.ToArray());
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
    }

    [Test]
    public async Task StreamCreatedBeforeSdkDispose_KeepsIngesting()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_sdk_disposed"),
            MockResponses.RecordAckResponse(0),
        ]);

        var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        await sdk.DisposeAsync();

        _ = stream.IngestRecord("after-sdk-dispose"u8.ToArray());
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1UL));
        stream.Dispose();
    }
}

#pragma warning restore CS0618
