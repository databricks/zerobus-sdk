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
    private static readonly Schema Schema = new Schema.Builder()
        .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
    private static readonly ArrowStreamConfigurationOptions Options = new()
    {
        Recovery = false,
        CreateRetries = 0,
        // The Flight 18 server reader has no compression codec factory configured.
        IpcCompression = ArrowIpcCompression.None,
        FlushTimeout = TimeSpan.FromSeconds(5),
    };

    private static RecordBatch MakeBatch(int rows)
    {
        var values = new Int64Array.Builder();
        for (int i = 0; i < rows; i++) values.Append(i);
        return new RecordBatch(Schema, [values.Build()], rows);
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
        for (int rows = 1; rows <= 4; rows++)
        {
            using var batch = MakeBatch(rows);
            offsets.Add(useAsync ? await stream.IngestBatchAsync(batch) : stream.IngestBatch(batch));
        }
        if (useAsync) await stream.FlushAsync(); else stream.Flush();

        Assert.That(offsets, Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(flight.Server.Batches.Select(b => b.Offset), Is.EqualTo(offsets));
        Assert.That(flight.Server.Batches.Select(b => b.Rows), Is.EqualTo(new[] { 1, 2, 3, 4 }));
        Assert.That(flight.Server.Tables, Is.EqualTo(new[] { Table }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestIpcBatch_ValidIpc_FlushConfirmsReceipt(bool useAsync)
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var stream = CreateStream(sdk);
        using var batch = MakeBatch(2);
        byte[] ipc = ToIpc(batch);
        long offset = useAsync ? await stream.IngestIpcBatchAsync(ipc) : stream.IngestIpcBatch(ipc);
        if (useAsync) await stream.FlushAsync(); else stream.Flush();

        Assert.That(offset, Is.Zero);
        Assert.That(flight.Server.Batches, Is.EqualTo(new[] { new ReceivedBatch(0, 2) }));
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
            using var batch = MakeBatch(i + 1);
            if (useAsync) await stream.IngestBatchAsync(batch); else stream.IngestBatch(batch);
        }
        if (useAsync) await stream.CloseAsync(); else stream.Close();

        Assert.That(flight.Server.Batches.Select(b => b.Rows), Is.EqualTo(new[] { 1, 2, 3 }));
        Assert.That(flight.Server.HalfCloses, Is.EqualTo(1));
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
            using var batch = MakeBatch(1);
            if (useAsync) await stream.IngestBatchAsync(batch); else stream.IngestBatch(batch);
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync())
                : Assert.Throws<ZerobusException>(() => stream.Flush());

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(flight.Server.Batches, Is.EqualTo(new[] { new ReceivedBatch(0, 1) }));
        }
        finally
        {
            // Close reports a background error again until the close failure is observed.
            try { stream.Close(); } catch (ZerobusException) { }
            stream.Dispose();
        }
    }
}
