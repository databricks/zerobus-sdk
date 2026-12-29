#pragma warning disable ZEROBUS0001 // Avro uses the internal untyped stream and tests its compatibility path.
using System.Text;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class AvroIntegrationTests : IntegrationTestBase
{
    internal const string TestAvroSchema =
        """{"type":"record","name":"TestMessage","fields":[{"name":"id","type":"long"},{"name":"message","type":"string"}]}""";

    private const string GenericCreateAvroMessage =
        "Avro record type requires CreateAvroStream, which takes the Avro writer schema; the generic create methods cannot create Avro streams.";

    private const string BlankSchemaMessage =
        "Avro streams require a non-blank TableProperties.AvroSchema with the writer schema. Set it with TableProperties { AvroSchema = schemaJson } or CreateAvroStream(...).";

    private const string DescriptorSchemaMessage =
        "Avro streams cannot specify DescriptorProto. Use TableProperties(tableName) { AvroSchema = schemaJson } or CreateAvroStream(...).";

    private static TableProperties CreateAvroTableProperties() =>
        new(TestTableName) { AvroSchema = TestAvroSchema };

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task StreamAuthCreatesAvroAndFlushes(bool oauth, bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var tokenEndpoint = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"test_token","token_type":"Bearer","expires_in":3600}""");
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_auth"),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(tokenEndpoint.WorkspaceUrl).DisableTls().Build();
        var auth = oauth ? StreamAuth.OAuth("id", "secret") : StreamAuth.Headers(new TestHeadersProvider());
        const string schema = """
            {
              "type": "record", "name": "TestMessage", "doc": "Données de test",
              "fields": [{"name": "id", "type": "long"}, {"name": "message", "type": "string"}]
            }
            """;
        var table = new TableProperties(TestTableName) { AvroSchema = schema };
        await using var stream = asyncCreate
            ? await sdk.CreateAvroStreamAsync(table, auth, CreateDefaultOptions())
            : sdk.CreateAvroStream(table, auth, CreateDefaultOptions());
        var request = fixture.MockServer.GetLastCreateRequest();
        Assert.That(request, Is.Not.Null);
        Assert.That(request!.RecordType, Is.EqualTo(Protos.RecordType.Avro));
        Assert.That(request.AvroSchemaJson, Is.EqualTo(schema));
        for (int i = 0; i < 2; i++) stream.IngestRecord(AvroTestDatum.Encode(i, "test"));
        await stream.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers["authorization"], Is.EqualTo("Bearer test_token"));
    }

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task AsyncFederatedSupplierCreatesAvro(bool asyncCreate, bool withClientId)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var endpoint = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"test_token","token_type":"Bearer","expires_in":3600}""");
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("avro_federated")]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var calls = 0;
        async Task<string> Supplier(CancellationToken _)
        {
            await Task.Yield();
            Interlocked.Increment(ref calls);
            return "jwt-😀";
        }
        var auth = withClientId ? StreamAuth.Federated(Supplier, "id") : StreamAuth.Federated(Supplier);
        await using var stream = asyncCreate
            ? await sdk.CreateAvroStreamAsync(CreateAvroTableProperties(), auth, CreateDefaultOptions())
            : sdk.CreateAvroStream(CreateAvroTableProperties(), auth, CreateDefaultOptions());
        Assert.That(calls, Is.EqualTo(1));
        Assert.That(endpoint.LastForm, Does.ContainKey("subject_token").WithValue("jwt-😀"));
        if (withClientId) Assert.That(endpoint.LastForm, Does.ContainKey("client_id").WithValue("id"));
        else Assert.That(endpoint.LastForm, Does.Not.ContainKey("client_id"));
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName),
            Does.ContainKey("authorization").WithValue("Bearer test_token"));
        Assert.That(fixture.MockServer.GetLastCreateRequest()!.RecordType, Is.EqualTo(Protos.RecordType.Avro));
    }

    [Test]
    public async Task DisposeDuringAsyncAvroCreateKeepsSdkAlive()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("delayed", delayMs: 200)]);
        var sdk = CreateDefaultSdk(fixture);
        var create = sdk.CreateAvroStreamAsync(CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        sdk.Dispose();
        await using var stream = await create;
        Assert.That(stream, Is.Not.Null);
    }

    [Test]
    public async Task AvroCreateRejectsNullArguments()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var noName = new TableProperties(null!) { AvroSchema = TestAvroSchema };
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStream(tableProperties: null!, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStream(CreateAvroTableProperties(), null!));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStream(noName, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStreamAsync(tableProperties: null!, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStreamAsync(CreateAvroTableProperties(), null!));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStreamAsync(noName, auth));
        sdk.Dispose();
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStream(null!, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateAvroStreamAsync(null!, auth));
    }

    [Test]
    public async Task IngestSingleRecord()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_1"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        var datum = AvroTestDatum.Encode(1, "avro record");
        var offsetId = stream.IngestRecord(datum);

        Assert.That(offsetId, Is.EqualTo(0));

        stream.Flush();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(new[] { datum }));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [Test]
    public async Task IngestSingleRecord_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_async_1"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateAvroStreamAsync(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        var datum = AvroTestDatum.Encode(2, "avro record async");
        var offsetId = await stream.IngestRecordAsync(datum);

        Assert.That(offsetId, Is.EqualTo(0));

        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(new[] { datum }));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestEmptyDatum(bool asyncIngest)
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_empty"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        var table = new TableProperties(TestTableName)
        {
            AvroSchema = """{"type":"record","name":"Empty","fields":[]}""",
        };
        using var stream = sdk.CreateAvroStream(table, StreamAuth.Headers(new TestHeadersProvider()), options);

        var offsetId = asyncIngest
            ? await stream.IngestRecordAsync(Array.Empty<byte>())
            : stream.IngestRecord(Array.Empty<byte>());

        Assert.That(offsetId, Is.EqualTo(0));

        stream.Flush();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
        // The empty datum must arrive as a zero-length payload, not be dropped.
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(new[] { Array.Empty<byte>() }));
    }

    [Test]
    public async Task IngestRejectsNullArraysWithoutSending()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("avro_null")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateAvroStream(CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()));

        Assert.Throws<ArgumentNullException>(() => stream.IngestRecord((byte[])null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await stream.IngestRecordAsync(null!));
        Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await stream.IngestRecordsAsync(null!));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    [Test]
    public async Task ClosedStreamReportsAsyncIngestFailureWithoutSending()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("avro_closed")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateAvroStream(CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()));
        stream.Close();

        var datum = AvroTestDatum.Encode(7, "closed");
        var single = stream.IngestRecordAsync(datum);
        var batch = stream.IngestRecordsAsync([datum]);
        Assert.ThrowsAsync<ZerobusException>(async () => await single);
        Assert.ThrowsAsync<ZerobusException>(async () => await batch);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    [Test]
    public async Task IngestBatchRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_batch"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        byte[][] batch =
        [
            AvroTestDatum.Encode(1, "avro batch 1"),
            AvroTestDatum.Encode(2, "avro batch 2"),
            AvroTestDatum.Encode(3, "avro batch 3"),
            AvroTestDatum.Encode(4, "avro batch 4"),
            AvroTestDatum.Encode(5, "avro batch 5"),
        ];

        var offsetId = stream.IngestRecords(batch);

        // The whole batch gets one offset.
        Assert.That(offsetId, Is.EqualTo(0));

        stream.Flush();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo((ulong)batch.Length));
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(batch));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [Test]
    public async Task IngestBatchRecords_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_batch_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateAvroStreamAsync(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        byte[][] batch =
        [
            AvroTestDatum.Encode(1, "avro batch async 1"),
            AvroTestDatum.Encode(2, "avro batch async 2"),
            AvroTestDatum.Encode(3, "avro batch async 3"),
        ];

        var offsetId = await stream.IngestRecordsAsync(batch);

        Assert.That(offsetId, Is.EqualTo(0));

        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo((ulong)batch.Length));
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(batch));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestLargeBatchRecords_UsesHeapBuffers(bool asyncIngest)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_large_batch"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        var batch = Enumerable.Range(0, 600).Select(i => AvroTestDatum.Encode(i, "x")).ToArray();

        var offsetId = asyncIngest
            ? await stream.IngestRecordsAsync(batch)
            : stream.IngestRecords(batch);
        await stream.FlushAsync();

        Assert.That(offsetId, Is.EqualTo(0));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo((ulong)batch.Length));
        Assert.That(fixture.MockServer.GetIngestedAvroRecords(), Is.EqualTo(batch));
    }

    [Test]
    public async Task IngestBatchWithNullDatumFailsBeforeSending()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("avro_null_datum")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateAvroStream(CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        byte[][] records = [AvroTestDatum.Encode(1, "ok"), null!];
        var syncError = Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(records));
        var asyncError = Assert.Throws<ArgumentNullException>(() => stream.IngestRecordsAsync(records));
        Assert.That(syncError!.Message, Does.Contain("Batch record at index 1 is null."));
        Assert.That(asyncError!.Message, Does.Contain("Batch record at index 1 is null."));
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    [Test]
    public async Task IngestEmptyBatch_ReturnsNull()
    {
        // Mirror the JSON/proto batch contract: an empty batch returns null and sends nothing.
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_empty_batch"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        Assert.That(stream.IngestRecords([]), Is.Null);
        Assert.That(await stream.IngestRecordsAsync([]), Is.Null);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(0));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task AvroFactoriesRejectEmbeddedNulBeforeOpeningStream(bool nulInTableName)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("avro_nul")]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var table = new TableProperties(nulInTableName ? TestTableName + "\0suffix" : TestTableName)
        {
            AvroSchema = nulInTableName ? TestAvroSchema : TestAvroSchema + "\0suffix",
        };

        var syncError = Assert.Throws<ArgumentException>(() => sdk.CreateAvroStream(table, auth));
        var asyncError = Assert.Throws<ArgumentException>(() => _ = sdk.CreateAvroStreamAsync(table, auth));

        var expected = $"{(nulInTableName ? "TableName" : "AvroSchema")} must not contain a NUL character. (Parameter 'tableProperties')";
        Assert.That(syncError!.Message, Is.EqualTo(expected));
        Assert.That(asyncError!.Message, Is.EqualTo(expected));
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    [Test]
    public async Task CreateAvroStream_BadSchema_ThrowsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var properties = new TableProperties(TestTableName) { AvroSchema = "{not a schema" };
        var options = CreateDefaultOptions();

        var error = Assert.Throws<ZerobusException>(
            () => sdk.CreateAvroStream(properties, StreamAuth.OAuth("id", "secret"), options));

        Assert.That(error!.IsRetryable, Is.False);
        Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidSchema));
        // The suffix is the Apache Avro parser's detail; pin the deterministic prefix.
        Assert.That(error.RawMessage, Does.StartWith("Avro schema parse failed: Failed to parse Avro schema: "));
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    [Test]
    public async Task CreateAvroStreamAsync_BadSchema_ThrowsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        using var sdk = CreateDefaultSdk(fixture);
        var properties = new TableProperties(TestTableName) { AvroSchema = "{not a schema" };
        var options = CreateDefaultOptions();

        var error = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateAvroStreamAsync(properties, StreamAuth.OAuth("id", "secret"), options);
        });

        Assert.That(error!.IsRetryable, Is.False);
        Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidSchema));
        Assert.That(error.RawMessage, Does.StartWith("Avro schema parse failed: Failed to parse Avro schema: "));
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    [Test]
    public void CreateAvroStream_BlankSchema_ThrowsArgumentException()
    {
        Assert.Multiple(() =>
        {
            var ex1 = Assert.Throws<ArgumentException>(
                () => new ZerobusSdk(IntPtr.Zero).CreateAvroStream(
                    new TableProperties(TestTableName), StreamAuth.OAuth("id", "secret")));
            Assert.That(ex1!.Message, Does.Contain(BlankSchemaMessage));

            var ex2 = Assert.Throws<ArgumentException>(
                () => new ZerobusSdk(IntPtr.Zero).CreateAvroStream(
                    new TableProperties(TestTableName) { AvroSchema = "  " }, StreamAuth.OAuth("id", "secret")));
            Assert.That(ex2!.Message, Does.Contain(BlankSchemaMessage));
        });
    }

    [Test]
    public void CreateAvroStream_WithDescriptor_ThrowsArgumentException()
    {
        var ex = Assert.Throws<ArgumentException>(
            () => new ZerobusSdk(IntPtr.Zero).CreateAvroStream(
                new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()) { AvroSchema = TestAvroSchema },
                StreamAuth.OAuth("id", "secret")));

        Assert.That(ex!.Message, Does.Contain(DescriptorSchemaMessage));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task GenericCreate_WithAvroRecordType_ThrowsNonRetryable(bool emptyDescriptor)
    {
        // The managed pre-check fires before any native call, so no mock traffic happens.
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Avro };
        var avroProperties = new TableProperties(TestTableName, emptyDescriptor ? ReadOnlyMemory<byte>.Empty : null) { AvroSchema = TestAvroSchema };

        var generic = Assert.Throws<ZerobusException>(
            () => sdk.CreateStream(avroProperties, StreamAuth.OAuth("id", "secret"), options));
        var headersProvider = Assert.Throws<ZerobusException>(
            () => sdk.CreateStream(avroProperties, StreamAuth.Headers(new TestHeadersProvider()), options));
        // The async generic create reports the error through its task instead of throwing at the call.
        var asyncCreate = sdk.CreateStreamAsync(avroProperties, StreamAuth.Headers(new TestHeadersProvider()), options);
        Assert.That(asyncCreate.IsFaulted, Is.True);
        var asyncError = Assert.ThrowsAsync<ZerobusException>(async () => await asyncCreate);
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
        foreach (var error in new[] { generic, headersProvider, asyncError })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.RawMessage, Is.EqualTo(GenericCreateAvroMessage));
        }
    }

    [Test]
    public async Task WrongFormatIngest_OnAvroStream_RejectedWithoutSending()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_wrong_format"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        // JSON and proto ingest must both fail without sending anything.
        var jsonError = Assert.Throws<ZerobusException>(() => stream.InnerStream.IngestRecord("{\"id\": 1}"));
        var protoError = Assert.Throws<ZerobusException>(() => stream.InnerStream.IngestRecord("x"u8.ToArray()));

        foreach (var error in new[] { jsonError, protoError })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.RawMessage, Does.Contain("Record type does not match stream configuration"));
        }

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(0));
    }

    [Test]
    public async Task FlushFailure_GetUnackedRecords_ThenRecreateStream_Works()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_flush_failure_1"),
            MockResponses.ErrorResponse(StatusCode.Unavailable, "transient ack failure"),
            MockResponses.CreateStreamResponse("avro_stream_flush_failure_2"),
            MockResponses.RecordAckResponse(1),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);

        var failedDatum = AvroTestDatum.Encode(7, "failed-before-flush");
        _ = stream.IngestRecord(failedDatum);

        Assert.That(() => stream.Flush(), Throws.InstanceOf<ZerobusException>());

        var unacked = stream.GetUnackedRecords();
        Assert.That(unacked, Has.Length.EqualTo(1));
        Assert.That(unacked[0].ToArray(), Is.EqualTo(failedDatum));

        using var recreated = sdk.RecreateStream(stream);

        // The recreated stream carries the Avro schema over, so an Avro datum is accepted.
        var recoveredOffset = recreated.IngestRecord(AvroTestDatum.Encode(8, "recovered-record"));
        Assert.That(recoveredOffset, Is.GreaterThanOrEqualTo(0));
        recreated.Flush();
    }

    [Test]
    public async Task RecreateStream_ClosedStream_RecreatedStreamUsable()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_recreate_1"),
            MockResponses.CreateStreamResponse("avro_stream_recreate_2"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        var stream = sdk.CreateAvroStream(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);
        stream.Close();

        var unacked = stream.GetUnackedRecords();
        Assert.That(unacked, Is.Empty);

        using var recreatedStream = sdk.RecreateStream(stream);

        Assert.That(recreatedStream, Is.Not.Null);
        Assert.That(recreatedStream, Is.Not.SameAs(stream));

        Assert.That(() => stream.IngestRecord(AvroTestDatum.Encode(0, "old stream")),
            Throws.InstanceOf<ObjectDisposedException>());

        var offsetId = recreatedStream.IngestRecord(AvroTestDatum.Encode(9, "recreated stream"));
        Assert.That(offsetId, Is.EqualTo(0));

        recreatedStream.Flush();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [Test]
    public async Task RecreateStream_ClosedStream_RecreatedStreamUsable_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("avro_stream_recreate_async_1"),
            MockResponses.CreateStreamResponse("avro_stream_recreate_async_2"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions();

        var stream = await sdk.CreateAvroStreamAsync(
            CreateAvroTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), options);
        await stream.CloseAsync();

        var unacked = await stream.GetUnackedRecordsAsync();
        Assert.That(unacked, Is.Empty);

        await using var recreatedStream = await sdk.RecreateStreamAsync(stream);

        Assert.That(recreatedStream, Is.Not.SameAs(stream));

        var offsetId = await recreatedStream.IngestRecordAsync(AvroTestDatum.Encode(10, "recreated async"));
        Assert.That(offsetId, Is.EqualTo(0));

        await recreatedStream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }
}

/// <summary>
/// Encodes a raw Avro binary datum for the <see cref="AvroIntegrationTests.TestAvroSchema"/>
/// record (long id, string message) without a dependency on Apache.Avro. Zig-zag varints
/// per the Avro spec.
/// </summary>
internal static class AvroTestDatum
{
    public static byte[] Encode(long id, string message)
    {
        using var buffer = new MemoryStream();
        WriteLong(buffer, id);
        WriteString(buffer, message);
        return buffer.ToArray();
    }

    private static void WriteLong(MemoryStream stream, long value)
    {
        var n = (value << 1) ^ (value >> 63);
        while ((n & ~0x7FL) != 0)
        {
            stream.WriteByte((byte)((n & 0x7F) | 0x80));
            n >>= 7;
        }
        stream.WriteByte((byte)n);
    }

    private static void WriteString(MemoryStream stream, string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        WriteLong(stream, bytes.Length);
        stream.Write(bytes);
    }
}
