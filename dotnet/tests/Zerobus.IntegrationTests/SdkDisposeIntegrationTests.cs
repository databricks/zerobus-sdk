#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using System.Reflection;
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
        var descriptor = properties.DescriptorProto!.Value.ToArray();
        var jsonProperties = new TableProperties(TestTableName);
        var options = CreateDefaultOptions();
        var provider = new TestHeadersProvider();
        var oauth = StreamAuth.OAuth("client-id", "client-secret");
        var headers = StreamAuth.Headers(provider);
        const string tableName = TestTableName;
        const string token = "test-token";

        await sdk.DisposeAsync();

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
        createCalls =
        [
            .. createCalls,
            () => sdk.CreateStream(properties, oauth, options),
            () => _ = sdk.CreateStreamAsync(properties, oauth, options),
            () => sdk.CreateJsonStream(jsonProperties, oauth, options),
            () => _ = sdk.CreateJsonStreamAsync(jsonProperties, oauth, options),
            () => sdk.CreateProtoStream(properties, oauth, options),
            () => _ = sdk.CreateProtoStreamAsync(properties, oauth, options),
            () => sdk.CreateStream(properties, headers, options),
            () => _ = sdk.CreateStreamAsync(properties, headers, options),
            () => sdk.CreateJsonStream(jsonProperties, headers, options),
            () => _ = sdk.CreateJsonStreamAsync(jsonProperties, headers, options),
            () => sdk.CreateProtoStream(properties, headers, options),
            () => _ = sdk.CreateProtoStreamAsync(properties, headers, options),
            () => sdk.CreateStreamWithPersonalAccessToken(properties, token, options),
            () => _ = sdk.CreateStreamWithPersonalAccessTokenAsync(properties, token, options),
            () => sdk.CreateJsonStreamWithPersonalAccessToken(jsonProperties, token, options),
            () => _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(jsonProperties, token, options),
            () => sdk.CreateProtoStreamWithPersonalAccessToken(properties, token, options),
            () => _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(properties, token, options),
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
        var sdkPtr = typeof(ZerobusSdk).GetField("_ptr", BindingFlags.Instance | BindingFlags.NonPublic)!;
        Assert.That((IntPtr)sdkPtr.GetValue(sdk)!, Is.EqualTo(IntPtr.Zero),
            "the last admitted create must free the native SDK");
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

#pragma warning restore ZEROBUS0001
