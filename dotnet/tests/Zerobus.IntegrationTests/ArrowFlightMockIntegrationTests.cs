using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class ArrowFlightMockIntegrationTests
{
    private const string Table = "catalog.schema.table";
    // The nullable string column sends offsets, values and validity buffers through each path.
    private static readonly Schema Schema = new Schema.Builder()
        .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false))
        .Field(f => f.Name("name").DataType(StringType.Default).Nullable(true)).Build();
    private static readonly ArrowStreamConfigurationOptions Options = new()
    {
        Recovery = false,
        CreateRetries = 0,
        // The Flight 18 server reader has no compression codec factory configured.
        IpcCompression = ArrowIpcCompression.None,
        FlushTimeout = TimeSpan.FromSeconds(5),
    };

    // Batch n holds the ids n*100 + i, so every batch has its own values. Each odd row has a null name.
    private static RecordBatch MakeBatch(int rows, int batchNumber)
    {
        var values = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            values.Append(batchNumber * 100 + i);
            if (i % 2 == 0) names.Append($"n{batchNumber * 100 + i}"); else names.AppendNull();
        }
        return new RecordBatch(Schema, [values.Build(), names.Build()], rows);
    }

    private static byte[] ToIpc(RecordBatch batch)
    {
        using var bytes = new MemoryStream();
        using (var writer = new ArrowStreamWriter(bytes, Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return bytes.ToArray();
    }

    private static ZerobusArrowStream CreateStream(ZerobusSdk sdk) => sdk.CreateArrowStream(
        new ArrowTableProperties(Table, Schema), StreamAuth.Headers(new TestHeadersProvider()), Options);

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestBatch_MultipleBatches_FlushConfirmsOrderAndRows(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new BatchAck(2, 6));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        var offsets = new List<long>();
        // The scripted ack for offset 2 (6 records) is the only ack, so the flush depends on it.
        for (int rows = 1; rows <= 3; rows++)
        {
            using var batch = MakeBatch(rows, rows);
            offsets.Add(useAsync ? await stream.IngestBatchAsync(batch) : stream.IngestBatch(batch));
        }
        if (useAsync) await stream.FlushAsync(); else stream.Flush();

        Assert.That(offsets, Is.EqualTo(new long[] { 0, 1, 2 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(offsets));
        Assert.That(flight.MockServer.Batches.Select(b => b.Rows), Is.EqualTo(new[] { 1, 2, 3 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[]
        {
            new long[] { 100 },
            new long[] { 200, 201 },
            new long[] { 300, 301, 302 },
        }));
        Assert.That(stream.GetStats().LastAckedOffset, Is.EqualTo(2L));
        Assert.That(flight.MockServer.Tables, Is.EqualTo(new[] { Table }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_MultipleBatches_FlushConfirmsOrderAndRows(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new BatchAck(2, 6));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        var offsets = new List<long>();
        for (int rows = 1; rows <= 4; rows++)
        {
            using var batch = MakeBatch(rows, rows);
            offsets.Add(useAsync
                ? await stream.IngestCDataBatchAsync(batch)
                : stream.IngestCDataBatch(batch));
        }
        if (useAsync) await stream.FlushAsync(); else stream.Flush();

        Assert.That(offsets, Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(offsets));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[]
        {
            new long[] { 100 },
            new long[] { 200, 201 },
            new long[] { 300, 301, 302 },
            new long[] { 400, 401, 402, 403 },
        }));
        Assert.That(flight.MockServer.Batches[2].Names, Is.EqualTo(new[] { "n300", null, "n302" }));
        Assert.That(flight.MockServer.Tables, Is.EqualTo(new[] { Table }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_ServerRejectsBatch_FlushSurfacesNonRetryableError(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new FlightError(StatusCode.InvalidArgument));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var stream = CreateStream(sdk);
        try
        {
            using var batch = MakeBatch(1, 1);
            if (useAsync) await stream.IngestCDataBatchAsync(batch); else stream.IngestCDataBatch(batch);
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync())
                : Assert.Throws<ZerobusException>(() => stream.Flush());

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
            Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[] { new long[] { 100 } }));

            var unacked = useAsync ? await stream.GetUnackedIpcBatchesAsync() : stream.GetUnackedIpcBatches();
            Assert.That(unacked, Has.Length.EqualTo(1));
            using var reader = new ArrowStreamReader(unacked[0].AsMemory());
            using var recovered = reader.ReadNextRecordBatch();
            Assert.That(recovered, Is.Not.Null);
            var values = (Int64Array)recovered!.Column(0);
            Assert.That(Enumerable.Range(0, values.Length).Select(values.GetValue), Is.EqualTo(new long?[] { 100 }));
        }
        finally
        {
            try { stream.Close(); } catch (ZerobusException) { }
            stream.Dispose();
        }
    }

    // The stream schema check runs before export, on a created and on a recreated stream, so the
    // batch stays usable and can go to the right stream. useAsync also creates and recreates the
    // stream with the async calls, so each path must pass the stream schema on.
    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task IngestCDataBatch_SchemaMismatch_RejectedBeforeExport(bool useAsync, bool recreated)
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        var stream = useAsync
            ? await sdk.CreateArrowStreamAsync(
                new ArrowTableProperties(Table, Schema), StreamAuth.Headers(new TestHeadersProvider()), Options)
            : CreateStream(sdk);
        if (recreated)
        {
            var source = stream;
            if (useAsync) await source.CloseAsync(); else source.Close();
            stream = useAsync ? await sdk.RecreateStreamAsync(source) : sdk.RecreateStream(source);
            source.Dispose();
        }
        using var _ = stream;
        var schema = new Schema.Builder()
            .Field(f => f.Name("other").DataType(Int64Type.Default).Nullable(false)).Build();
        var values = new Int64Array.Builder().Append(1).Build();
        using var batch = new RecordBatch(schema, [values], 1);

        var error = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
            : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

        Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(error.IsRetryable, Is.False);
        Assert.That(error.Message, Does.Contain("does not match the stream schema"));
        Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_EmptyBatch_RejectedBeforeExport(bool useAsync)
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        using var batch = MakeBatch(0, 1);

        var error = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
            : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

        Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(error.Message, Does.Contain("empty record batch"));
        Assert.That(flight.MockServer.Batches, Is.Empty);
    }

    // The acks for offset -1 confirm nothing, so every batch stays unacknowledged. The server fails
    // at the last batch, which it reads only after the last ingest has returned.
    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task RecreateStream_AfterCDataIngest_ReplaysEveryUnackedBatchOnce(bool useAsync, bool mixed)
    {
        var server = new MockFlightServer();
        server.Enqueue(new BatchAck(-1, 0), new BatchAck(-1, 0), new FlightError(StatusCode.InvalidArgument));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var stream = CreateStream(sdk);
        try
        {
            for (int rows = 1; rows <= 3; rows++)
            {
                using var batch = MakeBatch(rows, rows);
                if (mixed && rows == 2) stream.IngestIpcBatch(ToIpc(batch)); else stream.IngestCDataBatch(batch);
            }
            try { stream.Close(); } catch (ZerobusException) { }
            stream = useAsync ? await sdk.RecreateStreamAsync(stream) : sdk.RecreateStream(stream);
            if (useAsync) await stream.FlushAsync(); else stream.Flush();
        }
        finally
        {
            stream.Dispose();
        }

        var sent = new[] { new long[] { 100 }, new long[] { 200, 201 }, new long[] { 300, 301, 302 } };
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(new long[] { 0, 1, 2, 0, 1, 2 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(sent.Concat(sent)));
        Assert.That(flight.MockServer.Tables, Is.EqualTo(new[] { Table, Table }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecreateStream_AfterCDataIngest_ServerRejectsSetup_KeepsSourceForRetry(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new BatchAck(-1, 0), new FlightError(StatusCode.InvalidArgument),
            new FailSetup(StatusCode.InvalidArgument));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var stream = CreateStream(sdk);
        try
        {
            for (int rows = 1; rows <= 2; rows++)
            {
                using var batch = MakeBatch(rows, rows);
                stream.IngestCDataBatch(batch);
            }
            try { stream.Close(); } catch (ZerobusException) { }

            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(async () => await sdk.RecreateStreamAsync(stream))
                : Assert.Throws<ZerobusException>(() => sdk.RecreateStream(stream));
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
            Assert.That(error.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(stream.GetUnackedIpcBatches(), Has.Length.EqualTo(2));

            stream = useAsync ? await sdk.RecreateStreamAsync(stream) : sdk.RecreateStream(stream);
            if (useAsync) await stream.FlushAsync(); else stream.Flush();
        }
        finally
        {
            stream.Dispose();
        }

        // The failed recreate sent nothing, so the retry replays each batch once.
        var sent = new[] { new long[] { 100 }, new long[] { 200, 201 } };
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(sent.Concat(sent)));
        Assert.That(flight.MockServer.Tables, Is.EqualTo(new[] { Table, Table, Table }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestIpcBatch_ValidIpc_FlushConfirmsReceipt(bool useAsync)
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        using var batch = MakeBatch(2, 1);
        byte[] ipc = ToIpc(batch);
        long offset = useAsync ? await stream.IngestIpcBatchAsync(ipc) : stream.IngestIpcBatch(ipc);
        if (useAsync) await stream.FlushAsync(); else stream.Flush();

        Assert.That(offset, Is.Zero);
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(new long[] { 0 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[] { new long[] { 100, 101 } }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Close_AfterIngest_DrainsAndLeavesNoUnackedBatches(bool useAsync)
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        for (int i = 0; i < 3; i++)
        {
            using var batch = MakeBatch(i + 1, i + 1);
            if (useAsync) await stream.IngestBatchAsync(batch); else stream.IngestBatch(batch);
        }
        if (useAsync) await stream.CloseAsync(); else stream.Close();

        // Close can return at its drain deadline before the server sees end-of-stream.
        // The wait is a hang guard only; the mock signals the half-close when it sees it.
        await flight.MockServer.HalfClosed.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That(flight.MockServer.Batches.Select(b => b.Rows), Is.EqualTo(new[] { 1, 2, 3 }));
        Assert.That(flight.MockServer.HalfCloses, Is.EqualTo(1));
        Assert.That(useAsync ? await stream.GetUnackedIpcBatchesAsync() : stream.GetUnackedIpcBatches(), Is.Empty);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Flush_ServerRejectsBatch_SurfacesNonRetryableError(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new FlightError(StatusCode.InvalidArgument));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var stream = CreateStream(sdk);
        try
        {
            using var batch = MakeBatch(1, 1);
            if (useAsync) await stream.IngestBatchAsync(batch); else stream.IngestBatch(batch);
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync())
                : Assert.Throws<ZerobusException>(() => stream.Flush());

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
            Assert.That(error.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(new long[] { 0 }));
        }
        finally
        {
            // Close reports a background error again until the close failure is observed.
            try { stream.Close(); } catch (ZerobusException) { }
            stream.Dispose();
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CreateStream_ServerRejectsSetup_ThrowsNonRetryableException(bool useAsync)
    {
        var server = new MockFlightServer();
        server.Enqueue(new FailSetup(StatusCode.InvalidArgument));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var table = new ArrowTableProperties(Table, Schema);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        ZerobusException? error;
        if (useAsync)
            error = Assert.ThrowsAsync<ZerobusException>(async () => { _ = await sdk.CreateArrowStreamAsync(table, auth, Options); });
        else
            error = Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(table, auth, Options));

        Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        Assert.That(error.GrpcCode, Is.EqualTo((int)StatusCode.InvalidArgument));
        Assert.That(error.IsRetryable, Is.False);
        Assert.That(flight.MockServer.Tables, Is.EqualTo(new[] { Table }));
    }

    private static ZerobusArrowStream CreateRecoveringStream(ZerobusSdk sdk) => sdk.CreateArrowStream(
        new ArrowTableProperties(Table, Schema), StreamAuth.Headers(new TestHeadersProvider()), new ArrowStreamConfigurationOptions
        {
            Recovery = true,
            RecoveryBackoff = TimeSpan.Zero,
            RecoveryRetries = 3,
            IpcCompression = ArrowIpcCompression.None,
            FlushTimeout = TimeSpan.FromSeconds(5),
        });

    [Test]
    public async Task IngestBatch_ServerDropsStream_ReconnectsAndFlushDeliversRows()
    {
        var server = new MockFlightServer();
        server.Enqueue(new CloseStream());
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var stream = CreateRecoveringStream(sdk);
        for (int rows = 1; rows <= 2; rows++)
        {
            using var batch = MakeBatch(rows, rows);
            stream.IngestBatch(batch);
        }
        stream.Flush();

        Assert.That(stream.GetStats().Reconnects, Is.EqualTo(1));
        Assert.That(flight.MockServer.Tables, Has.Length.EqualTo(2));
        // Connection 1 reads batch 0 and then drops, so it records only batch 0. Connection 2
        // replays unacked batch 0, then batch 1. The mock records only batches it reads, so the
        // order is exact: a lost replay or a duplicate of batch 1 would change it.
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(new long[] { 0, 0, 1 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[]
        {
            new long[] { 100 },
            new long[] { 100 },
            new long[] { 200, 201 },
        }));
    }

    [Test]
    public async Task IngestBatch_GracefulCloseSignal_RotatesConnectionAndFlushDeliversRows()
    {
        var server = new MockFlightServer();
        server.Enqueue(new GracefulClose(DurationMs: 0));
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var stream = CreateRecoveringStream(sdk);
        using var batch = MakeBatch(1, 1);
        stream.IngestBatch(batch);
        stream.Flush();

        Assert.That(stream.GetStats().Reconnects, Is.EqualTo(1));
        Assert.That(stream.GetStats().LastError, Is.Null);
        Assert.That(flight.MockServer.Tables, Has.Length.EqualTo(2));
        Assert.That(flight.MockServer.Batches.Select(b => b.Offset), Is.EqualTo(new long[] { 0, 0 }));
        Assert.That(flight.MockServer.Batches.Select(b => b.Values), Is.EqualTo(new[] { new long[] { 100 }, new long[] { 100 } }));
    }
}
