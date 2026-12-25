#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class HeadersProviderIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task CreateStream_WithHeaders_InvokesCallbackAndSendsHeaders()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_headers_provider"),
        ]);

        var provider = new CountingHeadersProvider(new Dictionary<string, string>
        {
            ["authorization"] = "Bearer callback_token",
            ["x-databricks-zerobus-table-name"] = TestTableName,
            ["x-test-callback-header"] = "headers-bridge-path",
        });

        using var sdk = CreateDefaultSdk(fixture);

        var tableProps = CreateTableProperties();

        using var stream = sdk.CreateStream(
            tableProps,
            StreamAuth.Headers(provider),
            StreamConfigurationOptions.Default with { Recovery = false });

        Assert.That(provider.CallCount, Is.GreaterThan(0));

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("x-test-callback-header", out var callbackHeader), Is.True);
        Assert.That(callbackHeader, Is.EqualTo("headers-bridge-path"));
        Assert.That(observedHeaders.TryGetValue("authorization", out var authHeader), Is.True);
        Assert.That(authHeader, Is.EqualTo("Bearer callback_token"));
    }

    [Test]
    public async Task CreateStreamAsync_WithHeaders_InvokesCallbackAndSendsHeaders()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_headers_provider_async"),
        ]);

        var provider = new CountingHeadersProvider(new Dictionary<string, string>
        {
            ["authorization"] = "Bearer callback_token",
            ["x-databricks-zerobus-table-name"] = TestTableName,
            ["x-test-callback-header"] = "headers-bridge-path",
        });

        using var sdk = CreateDefaultSdk(fixture);

        var tableProps = CreateTableProperties();

        await using var stream = await sdk.CreateStreamAsync(
            tableProps,
            StreamAuth.Headers(provider),
            StreamConfigurationOptions.Default with { Recovery = false });

        Assert.That(provider.CallCount, Is.GreaterThan(0));

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("x-test-callback-header", out var callbackHeader), Is.True);
        Assert.That(callbackHeader, Is.EqualTo("headers-bridge-path"));
        Assert.That(observedHeaders.TryGetValue("authorization", out var authHeader), Is.True);
        Assert.That(authHeader, Is.EqualTo("Bearer callback_token"));
    }

    [Test]
    public async Task CreateStream_AsyncOnlyProvider_UsesGetHeadersAsync()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_async_headers"),
        ]);

        var provider = new AsyncHeadersProvider();
        using var sdk = CreateDefaultSdk(fixture);
        var options = StreamConfigurationOptions.Default with { Recovery = false };

        await using var stream = await sdk.CreateStreamAsync(CreateTableProperties(), StreamAuth.Headers(provider), options);

        Assert.That(provider.AsyncCallCount, Is.GreaterThan(0));

        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders, Does.ContainKey("x-test-async-header").WithValue("headers-async-path"));
        Assert.That(observedHeaders, Does.ContainKey("authorization").WithValue("Bearer async_token"));
    }

    [Test]
    public async Task CreateStream_Base64BinHeader_ReachesServerAsBytes()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_binary_headers"),
        ]);
        byte[] bytes = [0x00, 0xff, 0xc3, 0x28];
        var provider = new CountingHeadersProvider(new Dictionary<string, string>
        {
            ["authorization"] = "Bearer token",
            ["x-context-bin"] = Convert.ToBase64String(bytes),
        });
        using var sdk = CreateDefaultSdk(fixture);
        var options = StreamConfigurationOptions.Default with { Recovery = false };
        using var stream = sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider), options);

        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers.TryGetValue("x-context-bin", out var encoded), Is.True);
        // The mock base64-encodes the server's decoded ValueBytes when it snapshots metadata.
        Assert.That(Convert.FromBase64String(encoded!), Is.EqualTo(bytes));
    }

    [TestCase("x-context-bin", "not base64!")]
    [TestCase("x-context-Bin", "AP8=")]
    [TestCase("x-context-BIN", "AP8=")]
    public async Task CreateStream_InvalidBinaryHeader_ReturnsNonRetryableInvalidArgument(string key, string value)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string> { [key] = value });
        var options = StreamConfigurationOptions.Default with { Recovery = false };

        var ex = Assert.Throws<ZerobusException>(() =>
            sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider), options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo($"Invalid argument: Invalid metadata for header '{key}'."));
        Assert.That(ex.RawMessage, Does.Not.Contain(value));
    }

    [Test]
    public async Task CreateStream_AsyncHeadersProviderThrows_SurfacesAsZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new ThrowingAsyncHeadersProvider("headers boom"));

        var ex = Assert.Throws<ZerobusException>(() =>
            sdk.CreateStream(CreateTableProperties(), auth, StreamConfigurationOptions.Default with { Recovery = false }));

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("headers boom"));
    }
}

/// <summary>Headers provider whose async method throws. The sync method is never called.</summary>
internal sealed class ThrowingAsyncHeadersProvider(string message) : IHeadersProvider
{
    public IDictionary<string, string> GetHeaders() =>
        throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

    public ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default) =>
        ValueTask.FromException<IDictionary<string, string>>(new InvalidOperationException(message));
}

#pragma warning restore ZEROBUS0001
