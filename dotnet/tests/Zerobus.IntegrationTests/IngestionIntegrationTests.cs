#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class IngestionIntegrationTests : IntegrationTestBase
{
    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task EmptyBatchReturnsNull(bool json, bool typed)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("empty_batch"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var options = CreateDefaultOptions();

        if (typed && json)
        {
            await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), auth, options);
            Assert.That(stream.IngestRecords(Array.Empty<string>()), Is.Null);
            Assert.That(await stream.IngestRecordsAsync(Array.Empty<string>()), Is.Null);
            await stream.FlushAsync();
        }
        else if (typed)
        {
            await using var stream = sdk.CreateProtoStream(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), auth, options);
            Assert.That(stream.IngestRecords(Array.Empty<byte[]>()), Is.Null);
            Assert.That(await stream.IngestRecordsAsync(Array.Empty<byte[]>()), Is.Null);
            await stream.FlushAsync();
        }
        else
        {
            var table = json ? new TableProperties(TestTableName) : CreateTableProperties();
            var config = options with { RecordType = json ? RecordType.Json : RecordType.Proto };
            await using var stream = sdk.CreateStream(table, auth, config);
            if (json)
            {
                Assert.That(stream.IngestRecords(Array.Empty<string>()), Is.Null);
                Assert.That(await stream.IngestRecordsAsync(Array.Empty<string>()), Is.Null);
            }
            else
            {
                Assert.That(stream.IngestRecords(Array.Empty<byte[]>()), Is.Null);
                Assert.That(await stream.IngestRecordsAsync(Array.Empty<byte[]>()), Is.Null);
            }
            await stream.FlushAsync();
        }

        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task NullBatchRecordThrowsArgumentNullExceptionAtCall(bool json, bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("null_batch_record"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var options = CreateDefaultOptions();
        ArgumentNullException? ex;

        if (json)
        {
            await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), auth, options);
            string[] records = ["{\"id\":1}", null!];
            ex = useAsync
                ? Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(records))
                : Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(records));
            await stream.FlushAsync();
        }
        else
        {
            await using var stream = sdk.CreateProtoStream(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), auth, options);
            byte[][] records = ["record 1"u8.ToArray(), null!];
            ex = useAsync
                ? Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(records))
                : Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(records));
            await stream.FlushAsync();
        }

        Assert.That(ex!.Message, Is.EqualTo("Batch record at index 1 is null. (Parameter 'records')"));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    [Test]
    public async Task JsonBatchReturnsOffsets()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("json_batches"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());

        var first = stream.IngestRecords(["{\"id\":1}"]);
        var second = await stream.IngestRecordsAsync(["{\"id\":2}"]);
        await stream.FlushAsync();

        Assert.That(first, Is.EqualTo(0));
        Assert.That(second, Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }

    [Test]
    public async Task IngestBatchWithEmptyProtoRecord()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("empty_proto_batch"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = sdk.CreateProtoStream(new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());

        var firstOffset = stream.IngestRecords([Array.Empty<byte>()]);
        var secondOffset = await stream.IngestRecordsAsync([Array.Empty<byte>()]);
        await stream.FlushAsync();

        Assert.That(firstOffset, Is.EqualTo(0));
        Assert.That(secondOffset, Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(1));
    }

    [Test]
    public async Task IngestSingleRecord()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_1"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var testRecord = "test record data"u8.ToArray();
        var offsetId = stream.IngestRecord(testRecord);

        Assert.That(offsetId, Is.EqualTo(0));

        await fixture.MockServer.WaitForWritesAsync(1);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo(1));
        Assert.That(maxOffset, Is.EqualTo(0));
    }

    [Test]
    public async Task IngestSingleRecord_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_async_1"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var testRecord = "test record data"u8.ToArray();
        var offsetId = await stream.IngestRecordAsync(testRecord);

        Assert.That(offsetId, Is.EqualTo(0));

        await stream.FlushAsync();

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo(1));
        Assert.That(maxOffset, Is.EqualTo(0));
    }

    [Test]
    public async Task IngestEmptyRecord()
    {
        // An all-default proto message encodes to zero bytes, which is a valid record. The SDK
        // must accept it (as Go and C++ do), not reject it with "empty data" (issue #1382).
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_empty"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var offsetId = stream.IngestRecord(Array.Empty<byte>());

        Assert.That(offsetId, Is.EqualTo(0));

        // Flush (not a fixed delay) so the write is durable before asserting: IngestRecord only
        // queues, and the mock counts the write before it acks, so Flush makes the count reliable.
        stream.Flush();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [Test]
    public async Task IngestEmptyRecord_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_empty_async"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var offsetId = await stream.IngestRecordAsync(Array.Empty<byte>());

        Assert.That(offsetId, Is.EqualTo(0));

        await stream.WaitForOffsetAsync(offsetId);

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(0));
    }

    [Test]
    public async Task IngestMultipleRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_1"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
            MockResponses.RecordAckResponse(2),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        const int numRecords = 3;
        for (var i = 0; i < numRecords; i++)
        {
            var testRecord = System.Text.Encoding.UTF8.GetBytes($"test record {i}");
            var offsetId = stream.IngestRecord(testRecord);

            Assert.That(offsetId, Is.EqualTo(i));
        }

        await fixture.MockServer.WaitForWritesAsync(numRecords);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)numRecords));
        Assert.That(maxOffset, Is.EqualTo(numRecords - 1));
    }

    [Test]
    public async Task IngestMultipleRecords_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_async_2"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
            MockResponses.RecordAckResponse(2),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        const int numRecords = 3;
        for (var i = 0; i < numRecords; i++)
        {
            var testRecord = System.Text.Encoding.UTF8.GetBytes($"test record {i}");
            var offsetId = await stream.IngestRecordAsync(testRecord);

            Assert.That(offsetId, Is.EqualTo(i));
        }

        await stream.WaitForOffsetAsync(numRecords - 1);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)numRecords));
        Assert.That(maxOffset, Is.EqualTo(numRecords - 1));
    }

    [Test]
    public async Task IngestSingleStreamConcurrently()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        const int numRecords = 32;

        var responses = new List<MockResponse>
        {
            MockResponses.CreateStreamResponse("test_stream_concurrent_1"),
        };

        for (var i = 0; i < numRecords; i++)
        {
            responses.Add(MockResponses.RecordAckResponse(i));
        }

        fixture.MockServer.InjectResponses(TestTableName, responses);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var offsets = new long[numRecords];
        var tasks = new Task[numRecords];

        for (var i = 0; i < numRecords; i++)
        {
            var index = i;
            tasks[index] = Task.Run(() =>
            {
                var payload = System.Text.Encoding.UTF8.GetBytes($"concurrent test record {index}");
                offsets[index] = stream.IngestRecord(payload);
            });
        }

        await Task.WhenAll(tasks);

        var sortedOffsets = (long[])offsets.Clone();
        Array.Sort(sortedOffsets);

        for (var i = 0; i < numRecords; i++)
        {
            Assert.That(sortedOffsets[i], Is.EqualTo(i));
        }

        stream.WaitForOffset(numRecords - 1);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)numRecords));
        Assert.That(maxOffset, Is.EqualTo(numRecords - 1));
    }

    [Test]
    public async Task IngestSingleStreamConcurrently_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        const int numRecords = 32;

        var responses = new List<MockResponse>
        {
            MockResponses.CreateStreamResponse("test_stream_concurrent_async_1"),
        };

        for (var i = 0; i < numRecords; i++)
        {
            responses.Add(MockResponses.RecordAckResponse(i));
        }

        fixture.MockServer.InjectResponses(TestTableName, responses);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        var offsets = new long[numRecords];
        var tasks = new Task[numRecords];

        for (var i = 0; i < numRecords; i++)
        {
            var index = i;
            tasks[index] = Task.Run(async () =>
            {
                var payload = System.Text.Encoding.UTF8.GetBytes($"concurrent test record {index}");
                offsets[index] = await stream.IngestRecordAsync(payload);
            });
        }

        await Task.WhenAll(tasks);

        var sortedOffsets = (long[])offsets.Clone();
        Array.Sort(sortedOffsets);

        for (var i = 0; i < numRecords; i++)
        {
            Assert.That(sortedOffsets[i], Is.EqualTo(i));
        }

        await stream.WaitForOffsetAsync(numRecords - 1);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)numRecords));
        Assert.That(maxOffset, Is.EqualTo(numRecords - 1));
    }

    [Test]
    public async Task IngestBatchRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_1"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        using var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        byte[][] batch =
        [
            "record 1"u8.ToArray(),
            "record 2"u8.ToArray(),
            "record 3"u8.ToArray(),
            "record 4"u8.ToArray(),
            "record 5"u8.ToArray(),
        ];

        var offsetId = stream.IngestRecords(batch);

        Assert.That(offsetId, Is.EqualTo(0));

        await fixture.MockServer.WaitForWritesAsync((ulong)batch.Length);

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)batch.Length));
        Assert.That(maxOffset, Is.EqualTo(0));
    }

    [Test]
    public async Task IngestBatchRecords_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_async_batch"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        await using var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        byte[][] batch =
        [
            "record 1"u8.ToArray(),
            "record 2"u8.ToArray(),
            "record 3"u8.ToArray(),
            "record 4"u8.ToArray(),
            "record 5"u8.ToArray(),
        ];

        var offsetId = await stream.IngestRecordsAsync(batch);

        Assert.That(offsetId, Is.EqualTo(0));

        await stream.FlushAsync();

        var writeCount = fixture.MockServer.GetWriteCount();
        var maxOffset = fixture.MockServer.GetMaxOffsetSent();

        Assert.That(writeCount, Is.EqualTo((ulong)batch.Length));
        Assert.That(maxOffset, Is.EqualTo(0));
    }

    [Test]
    public async Task IngestRecordsAfterClose()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_batch_after_close"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        var stream = sdk.CreateStream(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        stream.Close();

        byte[][] batch = ["record 1"u8.ToArray(), "record 2"u8.ToArray()];

        Assert.That(() => stream.IngestRecords(batch),
            Throws.InstanceOf<Exception>());
    }

    [Test]
    public async Task IngestRecordsAfterClose_AsyncApi()
    {
        await using var fixture = await MockServerFixture.StartAsync();

        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("test_stream_batch_after_close_async"),
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        var tableProps = CreateTableProperties();
        var options = CreateDefaultOptions();

        var stream = await sdk.CreateStreamAsync(tableProps, StreamAuth.Headers(new TestHeadersProvider()), options);

        await stream.CloseAsync();

        byte[][] batch = ["record 1"u8.ToArray(), "record 2"u8.ToArray()];

        var task = stream.IngestRecordsAsync(batch);
        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await task);
        Assert.That(ex!.RawMessage, Is.EqualTo("Stream is in invalid state: Stream is closed"));
    }
}

#pragma warning restore ZEROBUS0001
