#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class PersonalAccessTokenIntegrationTests : IntegrationTestBase
{
    // Distinctive so a leak into an exception message cannot match by accident.
    private const string TestToken = "dapi-test-pat-4f9c2e";

    // Pinned because wrappers surface the core's message verbatim.
    private const string EmptyTokenMessage = "personal access token must not be empty";

    [Test]
    public async Task CreateStreamsWithPersonalAccessToken_NullToken_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        var untyped = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), null!);
        });
        var json = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(TestTableName), null!);
        });
        var proto = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
                null!);
        });

        Assert.That(untyped!.ParamName, Is.EqualTo("token"));
        Assert.That(json!.ParamName, Is.EqualTo("token"));
        Assert.That(proto!.ParamName, Is.EqualTo("token"));
    }

    [Test]
    public async Task CreateStreamsWithPersonalAccessTokenAsync_NullToken_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        var untyped = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateStreamWithPersonalAccessTokenAsync(CreateTableProperties(), null!);
        });
        var json = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName), null!);
        });
        var proto = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
                null!);
        });

        Assert.That(untyped!.ParamName, Is.EqualTo("token"));
        Assert.That(json!.ParamName, Is.EqualTo("token"));
        Assert.That(proto!.ParamName, Is.EqualTo("token"));
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_NullTableProperties_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(null!, TestToken);
        });
        Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateStreamWithPersonalAccessTokenAsync(null!, TestToken);
        });
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_NullTableName_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var table = new TableProperties(null!, TestDescriptor.CreateTestDescriptorProto());

        var syncError = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(table, TestToken);
        });
        var asyncError = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateStreamWithPersonalAccessTokenAsync(table, TestToken);
        });

        Assert.That(syncError!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(asyncError!.ParamName, Is.EqualTo("tableProperties"));
    }

    [Test]
    public async Task CreateTypedStreamsWithPersonalAccessToken_NullTableNameOrDescriptor_ThrowsArgumentNullException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var descriptor = TestDescriptor.CreateTestDescriptorProto();

        var json = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateJsonStreamWithPersonalAccessToken(null!, TestToken);
        });
        var jsonAsync = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(null!, TestToken);
        });
        var protoTable = Assert.Throws<ArgumentNullException>(() =>
        {
            sdk.CreateProtoStreamWithPersonalAccessToken(null!, TestToken);
        });
        var protoTableAsync = Assert.Throws<ArgumentNullException>(() =>
        {
            _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(null!, TestToken);
        });
        var protoDescriptor = Assert.Throws<ArgumentException>(() =>
        {
            sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(TestTableName, null!), TestToken);
        });
        var protoDescriptorAsync = Assert.Throws<ArgumentException>(() =>
        {
            _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, null!), TestToken);
        });

        Assert.That(json!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(jsonAsync!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(protoTable!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(protoTableAsync!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(protoDescriptor!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(protoDescriptorAsync!.ParamName, Is.EqualTo("tableProperties"));
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_EmptyToken_ThrowsNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), string.Empty, CreateDefaultOptions());
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(EmptyTokenMessage));
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessTokenAsync_EmptyToken_ThrowsNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateStreamWithPersonalAccessTokenAsync(CreateTableProperties(), string.Empty, CreateDefaultOptions());
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(EmptyTokenMessage));
    }

    [Test]
    public async Task CreateJsonStreamWithPersonalAccessToken_EmptyToken_ThrowsNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(TestTableName), string.Empty, CreateDefaultOptions());
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(EmptyTokenMessage));
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_ProtoRecordTypeWithoutDescriptor_ThrowsArgumentException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Proto };

        var ex = Assert.Throws<ArgumentException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(new TableProperties(TestTableName), TestToken, options);
        });

        Assert.That(ex!.Message, Does.Contain("Proto streams require a non-empty DescriptorProto"));
    }

    [Test]
    public async Task CreateStreamsWithPersonalAccessToken_DisposedSdk_ThrowsObjectDisposedException()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        var sdk = CreateDefaultSdk(fixture);
        sdk.Dispose();

        Assert.Throws<ObjectDisposedException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), TestToken);
        });
        Assert.Throws<ObjectDisposedException>(() =>
        {
            _ = sdk.CreateStreamWithPersonalAccessTokenAsync(CreateTableProperties(), TestToken);
        });
        Assert.Throws<ObjectDisposedException>(() =>
        {
            sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(TestTableName), TestToken);
        });
        Assert.Throws<ObjectDisposedException>(() =>
        {
            _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName), TestToken);
        });
        Assert.Throws<ObjectDisposedException>(() =>
        {
            sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
                TestToken);
        });
        Assert.Throws<ObjectDisposedException>(() =>
        {
            _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
                TestToken);
        });
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_SendsBearerTokenAndIngests()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        using var stream = sdk.CreateStreamWithPersonalAccessToken(
            CreateTableProperties(),
            TestToken,
            CreateDefaultOptions());

        stream.IngestRecord("proto-payload"u8.ToArray());
        stream.Flush();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessTokenAsync_SendsBearerTokenAndIngests()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        await using var stream = await sdk.CreateStreamWithPersonalAccessTokenAsync(
            CreateTableProperties(),
            TestToken,
            CreateDefaultOptions());

        await stream.IngestRecordAsync("proto-payload"u8.ToArray());
        await stream.FlushAsync();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateJsonStreamWithPersonalAccessToken_ReturnsTypedJsonStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_json"),
            MockResponses.RecordAckResponse(0),
        ]);

        // PAT authentication does not use the workspace URL, so this happy path builds
        // the SDK without UnityCatalogUrl to keep that claim honest.
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .DisableTls()
            .Build();

        using var stream = sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(TestTableName),
            TestToken,
            CreateDefaultOptions());

        stream.IngestRecord("{\"message\":\"json\"}");
        stream.Flush();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateJsonStreamWithPersonalAccessTokenAsync_ReturnsTypedJsonStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_json_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        await using var stream = await sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName),
            TestToken,
            CreateDefaultOptions());

        await stream.IngestRecordAsync("{\"message\":\"json\"}");
        await stream.FlushAsync();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateProtoStreamWithPersonalAccessToken_ReturnsTypedProtoStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_proto"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        using var stream = sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
            TestToken,
            CreateDefaultOptions());

        stream.IngestRecord("proto-payload"u8.ToArray());
        stream.Flush();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateProtoStreamWithPersonalAccessTokenAsync_ReturnsTypedProtoStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_proto_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        await using var stream = await sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
            TestToken,
            CreateDefaultOptions());

        await stream.IngestRecordAsync("proto-payload"u8.ToArray());
        await stream.FlushAsync();

        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task RecreateStream_PersonalAccessTokenStream_RecreatedStreamSendsBearerToken()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_pat_1"),
            MockResponses.CreateStreamResponse("test_stream_pat_2"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        var stream = sdk.CreateStreamWithPersonalAccessToken(
            CreateTableProperties(),
            TestToken,
            CreateDefaultOptions());
        stream.Close();

        var unacked = stream.GetUnackedRecords();
        Assert.That(unacked, Is.Empty);

        using var recreatedStream = sdk.RecreateStream(stream);

        Assert.That(recreatedStream, Is.Not.Null);
        Assert.That(recreatedStream, Is.Not.SameAs(stream));

        Assert.That(() => stream.IngestRecord("old stream"u8.ToArray()),
            Throws.InstanceOf<ObjectDisposedException>());

        var offsetId = recreatedStream.IngestRecord("recreated stream"u8.ToArray());
        Assert.That(offsetId, Is.EqualTo(0));

        recreatedStream.WaitForOffset(offsetId);

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));

        // The mock records headers per create-stream call, so these are the recreate's.
        AssertPersonalAccessTokenHeadersSent(fixture);
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessToken_RejectedToken_IsNonRetryableAndNotRetried()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        // A headers provider would spend its one-shot auth retry on the second
        // response (see InitialAuthRejectionRetriesOnceThenSucceeds); a PAT cannot
        // be refreshed, so the first rejection must surface.
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.Unauthenticated, "token expired"),
            MockResponses.CreateStreamResponse("unexpected_second_attempt"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = true,
            RecoveryBackoff = TimeSpan.FromMilliseconds(0),
            RecoveryRetries = 1,
        };

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), TestToken, options);
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Not.Contain(TestToken));
    }

    [Test]
    public async Task CreateStreamWithPersonalAccessTokenAsync_RejectedToken_IsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "token revoked"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);

        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateStreamWithPersonalAccessTokenAsync(CreateTableProperties(), TestToken, CreateDefaultOptions());
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Not.Contain(TestToken));
    }

    [Test]
    public async Task CreateProtoStreamWithPersonalAccessTokenAsync_UndecodableDescriptor_IsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);

        // The bytes pass managed validation. The FFI fails to decode them as a
        // DescriptorProto before it starts the create, so the call returns false
        // without scheduling anything.
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, new byte[] { 0xFF }), TestToken);
        });

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Not.Contain(TestToken));
    }

    [Test]
    public void CreateStreamWithPersonalAccessToken_UnreachableEndpoint_DoesNotLeakToken()
    {
        // Port 1 refuses connections, so creation fails in the transport, after the
        // token has passed validation. PAT authentication does not need a workspace URL.
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint("http://127.0.0.1:1")
            .DisableTls()
            .Build();

        var ex = Assert.Throws<ZerobusException>(() =>
        {
            sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), TestToken, CreateDefaultOptions());
        });
        var asyncEx = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName), TestToken, CreateDefaultOptions());
        });

        Assert.That(ex!.IsRetryable, Is.True);
        Assert.That(ex.Message, Does.Not.Contain(TestToken));
        Assert.That(asyncEx!.IsRetryable, Is.True);
        Assert.That(asyncEx.Message, Does.Not.Contain(TestToken));
    }

    private static void AssertPersonalAccessTokenHeadersSent(MockServerFixture fixture)
    {
        var observedHeaders = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(observedHeaders.TryGetValue("authorization", out var authHeader), Is.True);
        Assert.That(authHeader, Is.EqualTo($"Bearer {TestToken}"));
        Assert.That(observedHeaders.TryGetValue("x-databricks-zerobus-table-name", out var tableHeader), Is.True);
        Assert.That(tableHeader, Is.EqualTo(TestTableName));
    }
}

#pragma warning restore ZEROBUS0001
