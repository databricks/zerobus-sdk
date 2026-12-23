using System.Diagnostics;
using System.Text;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamCreationIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task CreateStream_NullTableProperties_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);

#pragma warning disable ZEROBUS0001
        var ex = Assert.Throws<ArgumentNullException>(() => sdk.CreateStream(null!, "id", "secret"));
#pragma warning restore ZEROBUS0001
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
    }

    [Test]
    public async Task CreateStreamAsync_NullTableProperties_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);

#pragma warning disable ZEROBUS0001
        var ex = Assert.Throws<ArgumentNullException>(() => _ = sdk.CreateStreamAsync(null!, "id", "secret"));
#pragma warning restore ZEROBUS0001
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
    }

    [Test]
    public async Task CreateStream_NullClientId_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        Assert.Throws<ArgumentNullException>(() =>
        {
#pragma warning disable ZEROBUS0001
            sdk.CreateStream(new TableProperties("test_table"), null!, "secret");
#pragma warning restore ZEROBUS0001
        });
    }

    [Test]
    public async Task CreateStreamAsync_NullClientId_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        Assert.Throws<ArgumentNullException>(() =>
        {
#pragma warning disable ZEROBUS0001
            _ = sdk.CreateStreamAsync(new TableProperties("test_table"), null!, "secret");
#pragma warning restore ZEROBUS0001
        });
    }

    [Test]
    public async Task CreateStream_NullClientSecret_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        Assert.Throws<ArgumentNullException>(() =>
        {
#pragma warning disable ZEROBUS0001
            sdk.CreateStream(new TableProperties("test_table"), "id", null!);
#pragma warning restore ZEROBUS0001
        });
    }

    [Test]
    public async Task CreateStreamAsync_NullClientSecret_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        Assert.Throws<ArgumentNullException>(() =>
        {
#pragma warning disable ZEROBUS0001
            _ = sdk.CreateStreamAsync(new TableProperties("test_table"), "id", null!);
#pragma warning restore ZEROBUS0001
        });
    }

    [Test]
    public async Task SuccessfulStreamCreation()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_1"),
        ]);

        var provider = new CountingHeadersProvider(new Dictionary<string, string>
        {
            ["authorization"] = "Bearer callback_token",
            ["x-databricks-zerobus-table-name"] = TestTableName,
            ["x-test-callback-header"] = "headers-bridge-path",
        });
        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

#pragma warning disable ZEROBUS0001
        using var stream = sdk.CreateStreamWithHeadersProvider(tableProps, provider, options);
#pragma warning restore ZEROBUS0001

        Assert.That(stream, Is.Not.Null);
        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.Multiple(() =>
        {
            Assert.That(observedHeaders, Does.ContainKey("authorization").WithValue("Bearer callback_token"));
            Assert.That(observedHeaders, Does.ContainKey("x-test-callback-header").WithValue("headers-bridge-path"));
        });
    }

    [Test]
    public async Task SuccessfulStreamCreation_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_async_success"),
        ]);

        var provider = new CountingHeadersProvider(new Dictionary<string, string>
        {
            ["authorization"] = "Bearer callback_token",
            ["x-databricks-zerobus-table-name"] = TestTableName,
            ["x-test-callback-header"] = "headers-bridge-path",
        });
        using var sdk = CreateDefaultSdk(fixture);
#pragma warning disable ZEROBUS0001
        await using var stream = await sdk.CreateStreamWithHeadersProviderAsync(CreateTableProperties(), provider, CreateDefaultOptions());
#pragma warning restore ZEROBUS0001

        Assert.That(stream, Is.Not.Null);
        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.Multiple(() =>
        {
            Assert.That(observedHeaders, Does.ContainKey("authorization").WithValue("Bearer callback_token"));
            Assert.That(observedHeaders, Does.ContainKey("x-test-callback-header").WithValue("headers-bridge-path"));
        });
    }

    [TestCase("generic", false)]
    [TestCase("generic", true)]
    [TestCase("json", false)]
    [TestCase("json", true)]
    [TestCase("proto", false)]
    [TestCase("proto", true)]
    public async Task CreateStream_DeprecatedOAuth_CreatesStreamAndSendsMintedToken(string format, bool useAsync)
    {
        const string clientId = "id-ü";
        const string clientSecret = "sécret-ß";
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("deprecated_oauth_stream"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var options = CreateDefaultOptions() with { Recovery = false };
        // The old Proto creates must override a Json record type.
        var jsonOptions = options with { RecordType = RecordType.Json };
        switch (format)
        {
            case "generic":
#pragma warning disable ZEROBUS0001
                using (var stream = useAsync
                    ? await sdk.CreateStreamAsync(CreateTableProperties(), clientId, clientSecret, options)
                    : sdk.CreateStream(CreateTableProperties(), clientId, clientSecret, options))
#pragma warning restore ZEROBUS0001
                {
                    stream.IngestRecord("proto-payload"u8.ToArray());
                    stream.Flush();
                }
                break;
            case "json":
#pragma warning disable ZEROBUS0001
                using (var stream = useAsync
                    ? await sdk.CreateJsonStreamAsync(TestTableName, clientId, clientSecret, options)
                    : sdk.CreateJsonStream(TestTableName, clientId, clientSecret, options))
#pragma warning restore ZEROBUS0001
                {
                    stream.IngestRecord("{\"message\":\"json\"}");
                    stream.Flush();
                }
                break;
            case "proto":
#pragma warning disable ZEROBUS0001
                using (var stream = useAsync
                    ? await sdk.CreateProtoStreamAsync(TestTableName, TestDescriptor.CreateTestDescriptorProto(), clientId, clientSecret, jsonOptions)
                    : sdk.CreateProtoStream(TestTableName, TestDescriptor.CreateTestDescriptorProto(), clientId, clientSecret, jsonOptions))
#pragma warning restore ZEROBUS0001
                {
                    stream.IngestRecord("proto-payload"u8.ToArray());
                    stream.Flush();
                }
                break;
        }
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Does.ContainKey("authorization").WithValue("Bearer token-value"));
        var authorization = endpoint.LastAuthorization;
        Assert.That(authorization, Does.StartWith("Basic "));
        Assert.That(Encoding.UTF8.GetString(Convert.FromBase64String(authorization![6..])), Is.EqualTo($"{clientId}:{clientSecret}"));
    }

    [Test]
    public async Task CreateJsonStreamWithHeadersProvider_ReturnsTypedJsonStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_json"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

#pragma warning disable ZEROBUS0001
        using var stream = sdk.CreateJsonStreamWithHeadersProvider(
            TestTableName,
            new TestHeadersProvider(),
            options);
#pragma warning restore ZEROBUS0001

        var offset = stream.IngestRecord("{\"message\":\"json\"}");
        stream.WaitForOffset(offset);

        Assert.That(offset, Is.EqualTo(0));
    }

    [Test]
    public async Task CreateJsonStreamWithHeadersProviderAsync_ReturnsTypedJsonStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_json_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

#pragma warning disable ZEROBUS0001
        await using var stream = await sdk.CreateJsonStreamWithHeadersProviderAsync(
            TestTableName,
            new TestHeadersProvider(),
            options);
#pragma warning restore ZEROBUS0001

        var offset = await stream.IngestRecordAsync("{\"message\":\"json\"}");
        await stream.WaitForOffsetAsync(offset);

        Assert.That(offset, Is.EqualTo(0));
    }

    [Test]
    public async Task CreateProtoStreamWithHeadersProvider_ReturnsTypedProtoStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_proto"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

#pragma warning disable ZEROBUS0001
        using var stream = sdk.CreateProtoStreamWithHeadersProvider(
            TestTableName,
            TestDescriptor.CreateTestDescriptorProto(),
            new TestHeadersProvider(),
            options);
#pragma warning restore ZEROBUS0001

        var offset = stream.IngestRecord("proto-payload"u8.ToArray());
        stream.WaitForOffset(offset);

        Assert.That(offset, Is.EqualTo(0));
    }

    [Test]
    public async Task CreateProtoStreamWithHeadersProviderAsync_ReturnsTypedProtoStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_proto_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

#pragma warning disable ZEROBUS0001
        await using var stream = await sdk.CreateProtoStreamWithHeadersProviderAsync(
            TestTableName,
            TestDescriptor.CreateTestDescriptorProto(),
            new TestHeadersProvider(),
            options);
#pragma warning restore ZEROBUS0001

        var offset = await stream.IngestRecordAsync("proto-payload"u8.ToArray());
        await stream.WaitForOffsetAsync(offset);

        Assert.That(offset, Is.EqualTo(0));
    }

    [Test]
    public async Task CreateStream_JsonRecordTypeWithDescriptor_ThrowsArgumentException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Json };
        var tableProperties = CreateTableProperties();

        var ex = Assert.Throws<ArgumentException>(() =>
        {
            sdk.CreateStream(tableProperties, StreamAuth.Headers(new TestHeadersProvider()), options);
        });

        Assert.That(ex!.Message, Does.Contain("JSON streams cannot specify DescriptorProto"));
    }

    [Test]
    public async Task CreateStream_ProtoRecordTypeWithoutDescriptor_ThrowsArgumentException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Proto };

        var ex = Assert.Throws<ArgumentException>(() =>
        {
            sdk.CreateStream(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                options);
        });

        Assert.That(ex!.Message, Does.Contain("Proto streams require a non-empty DescriptorProto"));
    }

    [Test]
    public async Task TimeoutedStreamCreation()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_1", delayMs: 300),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            RecoveryTimeout = TimeSpan.FromMilliseconds(100),
            Recovery = false,
        };

        Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });

        await Task.Delay(100);
    }

    [Test]
    public async Task TimeoutedStreamCreation_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_timeout_async", delayMs: 300),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            RecoveryTimeout = TimeSpan.FromMilliseconds(100),
            Recovery = false,
        };

        Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });
    }

    [Test]
    public async Task NonRetriableErrorDuringStreamCreation()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        // A non-auth non-retriable error (auth rejections may get one initial-setup
        // retry; a permanent error like InvalidArgument must still fail at once).
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.InvalidArgument, "Non-retriable error"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = true,
        };

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        Assert.That(ex.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
        Assert.That(ex.RawMessage, Is.EqualTo("Failed to create stream: code: 'Client specified an invalid argument', message: \"Non-retriable error\"."));
    }

    [Test]
    public async Task NonRetriableErrorDuringStreamCreation_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        // A non-auth non-retriable error (auth rejections may get one initial-setup
        // retry; a permanent error like InvalidArgument must still fail at once).
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.InvalidArgument, "Non-retriable error"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = true,
        };

        var task = sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await task);
        Assert.That(ex!.RawMessage, Is.EqualTo("Failed to create stream: code: 'Client specified an invalid argument', message: \"Non-retriable error\"."));
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        Assert.That(ex.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
    }

    [Test]
    public async Task InitialAuthRejectionRetriesOnceThenSucceeds()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        // One Unauthenticated response consumes one recovery retry, after which the
        // stream is created.
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.Unauthenticated, "initial authentication rejected"),
            MockResponses.CreateStreamResponse("test_stream_1"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = true,
            RecoveryBackoff = TimeSpan.FromMilliseconds(0),
            RecoveryRetries = 1,
        };

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        Assert.That(stream, Is.Not.Null);
    }

    [Test]
    public async Task RepeatedInitialAuthRejectionIsTerminal()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.Unauthenticated, "initial authentication rejected"),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "second authentication rejected"),
            // A regression that retries auth failures repeatedly would consume this
            // third response instead of surfacing the second rejection.
            MockResponses.CreateStreamResponse("unexpected_third_attempt"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = true,
            RecoveryBackoff = TimeSpan.FromMilliseconds(0),
            RecoveryRetries = 5,
        };

        Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });
    }

    [Test]
    public async Task RetriableErrorWithoutRecoveryDuringStreamCreation()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.Unavailable, "Retriable error"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromMilliseconds(100),
            RecoveryBackoff = TimeSpan.FromMilliseconds(100),
        };

        var sw = Stopwatch.StartNew();

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.IsRetryable, Is.True);

        sw.Stop();

        Assert.That(sw.ElapsedMilliseconds, Is.LessThan(1000),
            $"Expected reasonable failure time, but took {sw.ElapsedMilliseconds}ms");
    }

    [Test]
    public async Task RetriableErrorWithoutRecoveryDuringStreamCreation_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.Unavailable, "Retriable error"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromMilliseconds(100),
            RecoveryBackoff = TimeSpan.FromMilliseconds(100),
        };

        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);
        });

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.IsRetryable, Is.True);
    }

    [Test]
    public async Task Builder_CreatesWorkingSdk()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_builder"),
        ]);

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .ApplicationName("integration-test")
            .DisableTls()
            .Build();

        var tableProps = CreateTableProperties();

        using var stream = sdk.CreateStream(
            tableProps,
            StreamAuth.Headers(new TestHeadersProvider()),
            StreamConfigurationOptions.Default with { Recovery = false });

        Assert.That(stream, Is.Not.Null);
    }
}
