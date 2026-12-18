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

        await sdk.DisposeAsync();

        var auth = StreamAuth.Headers(new TestHeadersProvider());
        Assert.Throws<ObjectDisposedException>(() =>
            sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions()));
        Assert.Throws<ObjectDisposedException>(() =>
            _ = sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions()));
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

    [Test]
    public async Task CreateAsyncPendingAtSdkDispose_CompletesAndIngests()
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
        sdk.Dispose();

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
