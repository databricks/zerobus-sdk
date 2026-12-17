using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Types;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ArrowRecordBatchTests
{
    private static readonly ArrowStreamConfigurationOptions Options = new()
    {
        Recovery = false,
        IpcCompression = ArrowIpcCompression.None,
        FlushTimeout = TimeSpan.FromMilliseconds(5000),
    };

    private static RecordBatch MakeBatch()
    {
        var decimalType = new Decimal128Type(12, 2);
        var decimals = new Decimal128Array.Builder(decimalType).Append(1234.56m).Build();
        var dates = new Date32Array.Builder().Append(new DateOnly(2025, 3, 9)).Build();
        var timestampType = new TimestampType(TimeUnit.Microsecond, "America/Los_Angeles");
        var timestamps = new TimestampArray.Builder(timestampType)
            .Append(new DateTimeOffset(2025, 3, 9, 9, 30, 0, TimeSpan.Zero)).Build();
        var text = new StringArray.Builder().Append("snowman ☃").Build();
        var binary = new BinaryArray.Builder().Append(new byte[] { 0, 127, 255 }).Build();
        var listBuilder = new ListArray.Builder(StringType.Default);
        listBuilder.Append();
        ((StringArray.Builder)listBuilder.ValueBuilder).Append("one").Append("two");
        var list = listBuilder.Build();
        var structType = new StructType([new Field("name", StringType.Default, true),
            new Field("count", Int64Type.Default, false)]);
        var structure = new StructArray(structType, 1,
            [new StringArray.Builder().Append("nested").Build(), new Int64Array.Builder().Append(42).Build()],
            ArrowBuffer.Empty);
        var schema = new Schema.Builder()
            .Field(f => f.Name("decimal").DataType(decimalType).Nullable(false))
            .Field(f => f.Name("date").DataType(Date32Type.Default).Nullable(false))
            .Field(f => f.Name("timestamp").DataType(timestampType).Nullable(false))
            .Field(f => f.Name("text").DataType(StringType.Default).Nullable(false))
            .Field(f => f.Name("binary").DataType(BinaryType.Default).Nullable(false))
            .Field(f => f.Name("list").DataType(list.Data.DataType).Nullable(false))
            .Field(f => f.Name("struct").DataType(structType).Nullable(false))
            .Build();
        return new RecordBatch(schema, [decimals, dates, timestamps, text, binary, list, structure], 1);
    }

    private sealed record Observed(decimal? Decimal, DateOnly? Date, DateTimeOffset? Timestamp,
        string Text, byte[] Binary, string First, string Second, string Nested, long? Count);

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecordBatchRoundTripsAllColumnTypes(bool useAsync)
    {
        var observed = new TaskCompletionSource<Observed>(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer
        {
            OnBatch = batch =>
            {
                var list = (ListArray)batch.Column(5);
                var structure = (StructArray)batch.Column(6);
                observed.TrySetResult(new Observed(
                    ((Decimal128Array)batch.Column(0)).GetValue(0),
                    ((Date32Array)batch.Column(1)).GetDateOnly(0),
                    ((TimestampArray)batch.Column(2)).GetTimestamp(0),
                    ((StringArray)batch.Column(3)).GetString(0),
                    ((BinaryArray)batch.Column(4)).GetBytes(0).ToArray(),
                    ((StringArray)list.Values).GetString(0), ((StringArray)list.Values).GetString(1),
                    ((StringArray)structure.Fields[0]).GetString(0),
                    ((Int64Array)structure.Fields[1]).GetValue(0)));
            },
        };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var batch = MakeBatch();
        Assert.That(ArrowCData.CanExport(batch), Is.True);
        using var stream = sdk.CreateArrowStream("catalog.schema.table", batch.Schema,
            StreamAuth.Headers(new TestHeadersProvider()), Options);
        if (useAsync) await stream.IngestBatchAsync(batch); else stream.IngestBatch(batch);
        if (useAsync) await stream.FlushAsync(); else stream.Flush();
        var result = await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(result.Decimal, Is.EqualTo(1234.56m));
        Assert.That(result.Date, Is.EqualTo(new DateOnly(2025, 3, 9)));
        Assert.That(result.Timestamp!.Value.ToUniversalTime(), Is.EqualTo(new DateTimeOffset(2025, 3, 9, 9, 30, 0, TimeSpan.Zero)));
        Assert.That(result.Text, Is.EqualTo("snowman ☃"));
        Assert.That(result.Binary, Is.EqualTo(new byte[] { 0, 127, 255 }));
        Assert.That((result.First, result.Second, result.Nested, result.Count), Is.EqualTo(("one", "two", "nested", 42L)));
        Assert.That(((Decimal128Array)batch.Column(0)).GetValue(0), Is.EqualTo(1234.56m), "ingestion retains caller ownership");
    }

    [Test]
    public async Task BatchSchemaMismatchIsReported()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var batch = MakeBatch();
        var otherSchema = new Schema.Builder().Field(f => f.Name("other").DataType(Int64Type.Default).Nullable(false)).Build();
        using var stream = sdk.CreateArrowStream("catalog.schema.table", otherSchema,
            StreamAuth.Headers(new TestHeadersProvider()), Options);
        var error = Assert.Throws<ZerobusException>(() => stream.IngestBatch(batch));
        Assert.That(error!.RawMessage, Does.Contain("schema does not match"));
        var asyncError = Assert.ThrowsAsync<ZerobusException>(async () => await stream.IngestBatchAsync(batch));
        Assert.That(asyncError!.RawMessage, Does.Contain("schema does not match"));
    }

    [Test]
    public async Task DisposeWaitsForPendingIngest()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer { BatchGate = gate };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var batch = MakeBatch();
        var stream = sdk.CreateArrowStream("catalog.schema.table", batch.Schema,
            StreamAuth.Headers(new TestHeadersProvider()), Options with { MaxInflightBatches = 1 });
        await stream.IngestBatchAsync(batch);
        var pending = stream.IngestBatchAsync(batch);
        var disposing = stream.DisposeAsync().AsTask();
        Assert.That(disposing.IsCompleted, Is.False);
        gate.TrySetResult();
        try { await pending.WaitAsync(TimeSpan.FromSeconds(5)); } catch (ZerobusException) { }
        await disposing.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Throws<ObjectDisposedException>(() => stream.IngestBatch(batch));
    }

    private sealed class UnpinnableMemory : MemoryManager<byte>
    {
        private readonly byte[] _bytes = BitConverter.GetBytes(42L);
        public override Span<byte> GetSpan() => _bytes;
        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }

    [Test]
    public async Task CustomMemoryUsesIpcWithoutPinning()
    {
        var values = new System.Collections.Concurrent.ConcurrentQueue<long?>();
        var server = new MockFlightServer { OnBatch = batch => values.Enqueue(((Int64Array)batch.Column(0)).GetValue(0)) };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var schema = new Schema.Builder().Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
        using var memory = new UnpinnableMemory();
        var data = new ArrayData(Int64Type.Default, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(memory.Memory)]);
        using var batch = new RecordBatch(schema, [new Int64Array(data)], 1);
        Assert.That(ArrowCData.CanExport(batch), Is.False);
        using var stream = sdk.CreateArrowStream("catalog.schema.table", schema,
            StreamAuth.Headers(new TestHeadersProvider()), Options);
        stream.IngestBatch(batch);
        await stream.IngestBatchAsync(batch);
        await stream.FlushAsync();
        Assert.That(values, Is.EqualTo(new long[] { 42, 42 }));
    }
}
