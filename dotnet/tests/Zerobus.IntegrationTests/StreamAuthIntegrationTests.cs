#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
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
                    ? await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, options)
                    : sdk.CreateJsonStream(new TableProperties(TestTableName), auth, options))
                {
                    stream.IngestRecord("{\"message\":\"json\"}");
                    stream.Flush();
                }
                break;
            case "proto":
                using (var stream = useAsync
                    ? await sdk.CreateProtoStreamAsync(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), auth, options)
                    : sdk.CreateProtoStream(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), auth, options))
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
    public async Task CreateProtoStream_DescriptorSlice_UsesProtoWithoutChangingOptions(bool useAsync)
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
        var descriptor = TestDescriptor.CreateTestDescriptorProto();
        var buffer = new byte[descriptor.Length + 2];
        buffer[0] = buffer[^1] = 0xff;
        descriptor.CopyTo(buffer, 1);
        var table = new TableProperties(TestTableName, new ReadOnlyMemory<byte>(buffer, 1, descriptor.Length));
        using var stream = useAsync
            ? await sdk.CreateProtoStreamAsync(table, auth, options)
            : sdk.CreateProtoStream(table, auth, options);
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

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_Pat_SendsTokenWithoutTokenRequest(bool useAsync)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, "{}");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("pat_stream")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = StreamAuth.PersonalAccessToken("dapi-x");
        using var stream = useAsync
            ? await sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions())
            : sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions());
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Does.ContainKey("authorization").WithValue("Bearer dapi-x"));
        Assert.That(endpoint.RequestCount, Is.Zero);
    }

    [TestCase(false, true, false)]
    [TestCase(true, false, false)]
    [TestCase(false, false, true)]
    [TestCase(false, true, true)]
    [TestCase(true, false, true)]
    [TestCase(true, true, true)]
    public async Task CreateStream_Federated_ExchangesTokenAndSendsBearer(bool useAsync, bool withClientId, bool asyncSupplier)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("federated_stream")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = FederatedAuth(() => "jwt-😀", asyncSupplier, withClientId ? "id" : null);
        using var stream = useAsync
            ? await sdk.CreateStreamAsync(CreateTableProperties(), auth, CreateDefaultOptions())
            : sdk.CreateStream(CreateTableProperties(), auth, CreateDefaultOptions());
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Does.ContainKey("authorization").WithValue("Bearer token-value"));
        Assert.That(endpoint.LastForm, Is.Not.Null);
        Assert.That(endpoint.LastForm!, Does.ContainKey("subject_token").WithValue("jwt-😀"));
        if (withClientId) Assert.That(endpoint.LastForm!, Does.ContainKey("client_id").WithValue("id"));
        else Assert.That(endpoint.LastForm!, Does.Not.ContainKey("client_id"));
        Assert.That(endpoint.LastAuthorization, Is.Empty);
    }

    [TestCase(true, false, false)]
    [TestCase(false, false, false)]
    [TestCase(true, false, true)]
    [TestCase(false, false, true)]
    [TestCase(true, true, true)]
    [TestCase(false, true, true)]
    public async Task CreateStream_FederatedSupplierFailure_PreservesRetryability(
        bool ordinary, bool useAsync, bool asyncSupplier)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, "{}");
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        Func<string> supplier = ordinary
            ? () => throw new InvalidOperationException("idp down")
            : () => throw new ZerobusException("idp down", false);
        var auth = FederatedAuth(supplier, asyncSupplier, null);
        var options = CreateDefaultOptions() with { Recovery = false };
        var ex = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(() => sdk.CreateStreamAsync(CreateTableProperties(), auth, options))
            : Assert.Throws<ZerobusException>(() => sdk.CreateStream(CreateTableProperties(), auth, options));
        Assert.That(ex!.IsRetryable, Is.EqualTo(ordinary));
        Assert.That(endpoint.RequestCount, Is.Zero);
        // The IdP part carries the supplier's raw message once, without the
        // "ZerobusException: " prefix of a ZerobusException supplier failure.
        var raw = ex.RawMessage;
        Assert.That(raw.Split("idp down").Length - 1, Is.EqualTo(1), raw);
        Assert.That(raw, Does.Not.Contain("ZerobusException"));
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task CreateStream_FederatedNullToken_FailsNonRetryableWithoutExchange(bool useAsync, bool asyncSupplier)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, "{}");
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = FederatedAuth(() => null!, asyncSupplier, null);
        var options = CreateDefaultOptions() with { Recovery = false };
        var ex = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(() => sdk.CreateStreamAsync(CreateTableProperties(), auth, options))
            : Assert.Throws<ZerobusException>(() => sdk.CreateStream(CreateTableProperties(), auth, options));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("The identity-provider token supplier returned no token."));
        Assert.That(endpoint.RequestCount, Is.Zero);
    }

    // The async supplier yields first, so the token or the exception comes from a task
    // that completes later on another thread, not from the call itself.
    private static StreamAuth FederatedAuth(Func<string> token, bool asyncSupplier, string? clientId)
    {
        if (!asyncSupplier)
            return clientId is null ? StreamAuth.Federated(token) : StreamAuth.Federated(token, clientId);
        Func<CancellationToken, Task<string>> supplier = async _ =>
        {
            await Task.Yield();
            return token();
        };
        return clientId is null ? StreamAuth.Federated(supplier) : StreamAuth.Federated(supplier, clientId);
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
    [TestCase("oauth")]
    [TestCase("headers")]
    [TestCase("federated")]
    public async Task CreateStream_ReusedAuth_ServesMultipleStreams(string kind)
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
        var headers = kind == "headers";
        var federated = kind == "federated";
        Func<string> supplier = () => "jwt";
        var auth = headers ? StreamAuth.Headers(provider) : federated ? StreamAuth.Federated(supplier) : StreamAuth.OAuth("id", "secret");
        using (var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build())
        {
            using (var first = sdk.CreateStream(new TableProperties(tableA, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()))
            {
                if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
                if (federated) Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(1));
            }
            if (headers) Assert.That(() => HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(0).After(5000, 10));
            if (federated) Assert.That(() => IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(0).After(5000, 10));
            using var second = await sdk.CreateStreamAsync(new TableProperties(tableB, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions());
            if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
            if (federated) Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(1));
            using var third = sdk.CreateStream(new TableProperties(tableC, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions());
            if (headers) Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(2));
            if (federated) Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(2));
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
        if (federated)
        {
            Assert.That(() => IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(0).After(5000, 10));
            Assert.That(IdpTokenBridge.UnmatchedFrees, Is.Zero);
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

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task CreateProtoStream_InvalidDescriptor_FfiFreesProviderOnce(bool useAsync, bool federated)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new CountingHeadersProvider(new Dictionary<string, string>());
        var calls = 0;
        Func<string> supplier = () => { Interlocked.Increment(ref calls); return "jwt"; };
        var auth = federated ? StreamAuth.Federated(supplier) : StreamAuth.Headers(provider);
        // Not a valid descriptor: the FFI fails after it takes the handle.
        var descriptor = new byte[] { 0xFF, 0xFF };
        ZerobusException? ex;
        if (useAsync)
        {
            var task = sdk.CreateProtoStreamAsync(new TableProperties(TestTableName, descriptor), auth, CreateDefaultOptions());
            ex = Assert.ThrowsAsync<ZerobusException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        else
            ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(new TableProperties(TestTableName, descriptor), auth, CreateDefaultOptions()));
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
        Assert.That(() => IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(0).After(5000, 10));
        Assert.That(IdpTokenBridge.UnmatchedFrees, Is.Zero);
        Assert.That(calls, Is.Zero);
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task CreateStream_ServerError_FreesHandles(bool useAsync, bool federated)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.ErrorResponse(StatusCode.InvalidArgument, "unique-auth-create-rejection")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var provider = new CountingHeadersProvider(new Dictionary<string, string>());
        var calls = 0;
        Func<string> supplier = () => { Interlocked.Increment(ref calls); return "jwt"; };
        var auth = federated ? StreamAuth.Federated(supplier) : StreamAuth.Headers(provider);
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
        if (federated) Assert.That(calls, Is.EqualTo(1));
        Assert.That(() => IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(0).After(5000, 10));
        Assert.That(IdpTokenBridge.UnmatchedFrees, Is.Zero);
        Assert.That(() => NativeInterop.LiveStreamAuthCompletionHandles, Is.EqualTo(0).After(5000, 10));
    }
}
#endif

#pragma warning restore ZEROBUS0001
