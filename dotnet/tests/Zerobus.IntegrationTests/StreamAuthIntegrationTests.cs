using System.Text;
using Databricks.Zerobus.Native;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamAuthIntegrationTests : IntegrationTestBase
{
    [TestCase("generic", false)]
    [TestCase("generic", true)]
    [TestCase("json", false)]
    [TestCase("json", true)]
    [TestCase("proto", false)]
    [TestCase("proto", true)]
    public async Task CreateStream_Headers_SendsHeadersAndIngests(string format, bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("headers_stream"),
            MockResponses.RecordAckResponse(0),
        ]);
        var provider = new CountingHeadersProvider(new Dictionary<string, string> { ["x-test"] = "v" });
        var auth = StreamAuth.Headers(provider);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();
        switch (format)
        {
            case "generic":
                using (var stream = useAsync
                    ? await sdk.CreateStreamAsync(CreateTableProperties(), auth, options)
                    : sdk.CreateStream(CreateTableProperties(), auth, options))
                {
                    stream.IngestRecord("proto-payload"u8.ToArray());
                    stream.Flush();
                }
                break;
            case "json":
                using (var stream = useAsync
                    ? await sdk.CreateJsonStreamAsync(TestTableName, auth, options)
                    : sdk.CreateJsonStream(TestTableName, auth, options))
                {
                    stream.IngestRecord("{\"message\":\"json\"}");
                    stream.Flush();
                }
                break;
            case "proto":
                using (var stream = useAsync
                    ? await sdk.CreateProtoStreamAsync(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options)
                    : sdk.CreateProtoStream(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options))
                {
                    stream.IngestRecord("proto-payload"u8.ToArray());
                    stream.Flush();
                }
                break;
        }
        Assert.Multiple(() =>
        {
            Assert.That(provider.CallCount, Is.GreaterThanOrEqualTo(1));
            Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Does.ContainKey("x-test").WithValue("v"));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateProtoStream_JsonOptions_UsesProtoWithoutChangingOptions(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("proto_override"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Json };
        var auth = StreamAuth.Headers(new CountingHeadersProvider(new Dictionary<string, string>()));
        using var stream = useAsync
            ? await sdk.CreateProtoStreamAsync(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options)
            : sdk.CreateProtoStream(TestTableName, TestDescriptor.CreateTestDescriptorProto(), auth, options);
        foreach (var record in new[] { "payload"u8.ToArray() })
            stream.IngestRecord(record);
        stream.Flush();
        Assert.Multiple(() =>
        {
            Assert.That(options.RecordType, Is.EqualTo(RecordType.Json));
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
            Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_OAuth_SendsMintedToken(bool useAsync)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("oauth_stream")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = StreamAuth.OAuth("id", "secret");
        using var stream = useAsync
            ? await sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions())
            : sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions());
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Does.ContainKey("authorization").WithValue("Bearer token-value"));
    }

    [Test]
    public async Task CreateStream_OAuth_MarshalsCredentialsAsUtf8InOrder()
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("oauth_utf8")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        using var stream = sdk.CreateStream(CreateTableProperties(), StreamAuth.OAuth("id-ü", "sécret-ß"), CreateDefaultOptions());
        var authorization = endpoint.LastAuthorization;
        Assert.That(authorization, Does.StartWith("Basic "));
        Assert.That(Encoding.UTF8.GetString(Convert.FromBase64String(authorization![6..])), Is.EqualTo("id-ü:sécret-ß"));
    }
}

// The ownership hooks and counters exist only in Debug builds.
#if DEBUG
[TestFixture]
[NonParallelizable]
public class StreamAuthOwnershipIntegrationTests : IntegrationTestBase
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_ReusedAuth_ServesMultipleStreams(bool headers)
    {
        const string tableA = "catalog.schema.a";
        const string tableB = "catalog.schema.b";
        const string tableC = "catalog.schema.c";
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        foreach (var table in new[] { tableA, tableB, tableC })
            fixture.MockServer.InjectResponses(table, [MockResponses.CreateStreamResponse(table)]);
        var provider = new CountingHeadersProvider(new Dictionary<string, string> { ["x-test"] = "v" });
        var auth = headers ? StreamAuth.Headers(provider) : StreamAuth.OAuth("id", "secret");
        using (var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build())
        {
            using (var first = sdk.CreateStream(new TableProperties(tableA, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()))
            {
                if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
            }
            if (headers) Assert.That(() => HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(0).After(5000, 10));
            using var second = await sdk.CreateStreamAsync(new TableProperties(tableB, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions());
            if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
            using var third = sdk.CreateStream(new TableProperties(tableC, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions());
            if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(2));
            var key = headers ? "x-test" : "authorization";
            var expected = headers ? "v" : "Bearer token-value";
            Assert.That(fixture.MockServer.GetLastRequestHeaders(tableB), Does.ContainKey(key).WithValue(expected));
            Assert.That(fixture.MockServer.GetLastRequestHeaders(tableC), Does.ContainKey(key).WithValue(expected));
        }
        if (headers)
        {
            Assert.That(() => HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(0).After(5000, 10));
            Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
        }
        Assert.That(() => NativeInterop.LiveStreamAuthCompletionHandles, Is.EqualTo(0).After(5000, 10));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_PreEntryFailure_FreesHandles(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string>());
        try
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = () =>
            {
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
                if (useAsync) Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.GreaterThanOrEqualTo(1));
                throw new InvalidOperationException("seam");
            };
            var auth = StreamAuth.Headers(provider);
            if (useAsync)
            {
                var task = sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions());
                Assert.ThrowsAsync<InvalidOperationException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(5)));
            }
            else
                Assert.Throws<InvalidOperationException>(() => sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions()));
            Assert.Multiple(() =>
            {
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
                Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
                Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
                Assert.That(provider.CallCount, Is.Zero);
            });
        }
        finally
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateProtoStream_InvalidDescriptor_FfiFreesProviderOnce(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string>());
        var auth = StreamAuth.Headers(provider);
        // Not a valid descriptor: the FFI fails after it takes the handle.
        var descriptor = new byte[] { 0xFF, 0xFF };
        ZerobusException? ex;
        if (useAsync)
        {
            var task = sdk.CreateProtoStreamAsync(TestTableName, descriptor, auth, CreateDefaultOptions());
            ex = Assert.ThrowsAsync<ZerobusException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        else
            ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(TestTableName, descriptor, auth, CreateDefaultOptions()));
        Assert.Multiple(() =>
        {
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.RawMessage, Is.EqualTo(useAsync
                ? "failed to decode Protobuf message: invalid varint"
                : "Invalid argument: failed to decode Protobuf message: invalid varint."));
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
            Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
            Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_ServerError_FreesHandles(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.ErrorResponse(StatusCode.InvalidArgument, "unique-auth-create-rejection")]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string>());
        var auth = StreamAuth.Headers(provider);
        ZerobusException? ex;
        if (useAsync)
        {
            var task = sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions());
            ex = Assert.ThrowsAsync<ZerobusException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        else
            ex = Assert.Throws<ZerobusException>(() => sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions()));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("unique-auth-create-rejection"));
        Assert.That(() => HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(0).After(5000, 10));
        Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
        Assert.That(() => NativeInterop.LiveStreamAuthCompletionHandles, Is.EqualTo(0).After(5000, 10));
    }
}
#endif
