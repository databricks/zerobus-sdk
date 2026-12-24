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

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_BinaryHeaders_ReachesServerAsBytes(bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_binary_headers"),
        ]);
        byte[] bytes = [0x00, 0xff, 0xc3, 0x28];
        var provider = new BinaryHeadersProvider(bytes, "X-context-bin");
        using var sdk = CreateDefaultSdk(fixture);
        var options = StreamConfigurationOptions.Default with { Recovery = false };
        using var stream = asyncCreate
            ? await sdk.CreateStreamAsync(CreateTableProperties(), StreamAuth.Headers(provider), options)
            : sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider), options);

        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers.TryGetValue("x-context-bin", out var encoded), Is.True);
        // The mock base64-encodes the server's decoded ValueBytes when it snapshots metadata.
        Assert.That(Convert.FromBase64String(encoded!), Is.EqualTo(bytes));
    }

    [Test]
    public async Task CreateStream_TextBinaryHeader_PreservesUnpaddedBase64()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_text_binary_header"),
        ]);
        var provider = new CountingHeadersProvider(new Dictionary<string, string> { ["x-context-bin"] = "AP8" });
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider),
            StreamConfigurationOptions.Default with { Recovery = false });

        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(Convert.FromBase64String(headers["x-context-bin"]), Is.EqualTo(new byte[] { 0, 255 }));
    }

    [Test]
    public async Task CreateStream_InvalidTextBinaryHeader_ReturnsNonRetryableInvalidArgument()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string> { ["x-context-bin"] = "not base64!" });
        var options = StreamConfigurationOptions.Default with { Recovery = false };

        var ex = Assert.Throws<ZerobusException>(() =>
            sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider), options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo("Invalid argument: Invalid metadata for header 'x-context-bin'."));
        Assert.That(ex.RawMessage, Does.Not.Contain("not base64!"));
    }

    [Test]
    public async Task CreateStream_InvalidBinaryHeader_ReturnsNonRetryableInvalidArgument()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new BinaryHeadersProvider([1], "missing-suffix");
        var options = StreamConfigurationOptions.Default with { Recovery = false };

        var ex = Assert.Throws<ZerobusException>(() =>
            sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(provider), options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo("Invalid argument: Headers provider error: Invalid binary header key 'missing-suffix': expected a valid metadata key ending in lowercase -bin."));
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

internal sealed class BinaryHeadersProvider(byte[] bytes, string key = "x-context-bin") : IHeadersProvider
{
    public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>
    {
        ["authorization"] = "Bearer token",
    };

    public IReadOnlyDictionary<string, ReadOnlyMemory<byte>>? GetBinaryHeaders() =>
        new Dictionary<string, ReadOnlyMemory<byte>> { [key] = bytes };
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
