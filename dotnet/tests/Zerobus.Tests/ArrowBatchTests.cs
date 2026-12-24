using Apache.Arrow;
using Apache.Arrow.Types;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ArrowBatchTests
{
    private static readonly Schema TestSchema = new Schema.Builder()
        .Field(new Field("id", Int64Type.Default, nullable: false))
        .Field(new Field("name", StringType.Default, nullable: true))
        .Field(new Field("ts", new TimestampType(TimeUnit.Microsecond, "America/New_York"), nullable: true))
        .Field(new Field("ok", BooleanType.Default, nullable: true))
        .Field(new Field("amount", new Decimal128Type(10, 2), nullable: true))
        .Build();

    private static RecordBatch TestBatch() => new RecordBatch.Builder()
        .Append("id", false, c => c.Int64(b => b.AppendRange([1L, 2L])))
        .Append("name", true, c => c.String(b => b.Append("a").AppendNull()))
        .Append("ts", true, new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "America/New_York"))
            .Append(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Build())
        .Append("ok", true, c => c.Boolean(b => b.Append(true).Append(false)))
        .Append("amount", true, c => c.Decimal128(new Decimal128Type(10, 2), b => b.Append(12.34m).Append(-0.5m)))
        .Build();

    [Test]
    public void RecordBatch_RoundTripsThroughIpc()
    {
        using var batch = TestBatch();
        var ipc = ArrowIpc.SerializeBatch(batch);

        using var back = ArrowIpc.DeserializeBatch(ipc.ToArray());

        Assert.That(back, Is.Not.Null);
        Assert.That(back!.Length, Is.EqualTo(batch.Length));
        Assert.That(back.Schema.FieldsList.Select(f => (f.Name, f.DataType.TypeId, f.IsNullable)),
            Is.EqualTo(batch.Schema.FieldsList.Select(f => (f.Name, f.DataType.TypeId, f.IsNullable))));
        Assert.That(((TimestampType)back.Schema.GetFieldByName("ts").DataType).Timezone, Is.EqualTo("America/New_York"));
        Assert.That(((Int64Array)back.Column(0)).ToArray(), Is.EqualTo(new long[] { 1, 2 }));
        var names = (StringArray)back.Column(1);
        Assert.That(names.GetString(0), Is.EqualTo("a"));
        Assert.That(names.IsNull(1), Is.True);
        Assert.That(((TimestampArray)back.Column(2)).GetTimestamp(0), Is.EqualTo(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero)));
        Assert.That(((BooleanArray)back.Column(3)).GetValue(1), Is.False);
        Assert.That(((Decimal128Array)back.Column(4)).GetValue(0), Is.EqualTo(12.34m));
    }

    [Test]
    public void ToBatches_ReadsEachBatch_AndFailsOnABadEntry()
    {
        using var batch = TestBatch();
        var ipc = ArrowIpc.SerializeBatch(batch).ToArray();

        var batches = ZerobusArrowStream.ToBatches([ipc, ipc]);
        Assert.That(batches.Select(b => b.Length), Is.EqualTo(new[] { 2, 2 }));
        foreach (var b in batches) b.Dispose();

        foreach (var bad in new[] { ArrowIpc.SerializeSchema(TestSchema), new byte[] { 1, 2, 3 } })
        {
            var ex = Assert.Throws<ZerobusException>(() => ZerobusArrowStream.ToBatches([ipc, bad]));
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.Message, Does.Contain("An unacknowledged Arrow IPC stream"));
        }
    }

    [Test]
    public void TableProperties_FromSchema_WritesSchemaOnlyIpc()
    {
        var props = new ArrowTableProperties("c.s.t", TestSchema);

        Assert.That(props.TableName, Is.EqualTo("c.s.t"));
        var back = ArrowIpc.DeserializeSchema(props.SchemaIpc);
        Assert.That(back.FieldsList.Select(f => f.Name), Is.EqualTo(TestSchema.FieldsList.Select(f => f.Name)));
        Assert.That(back.FieldsList.Select(f => f.DataType.TypeId), Is.EqualTo(TestSchema.FieldsList.Select(f => f.DataType.TypeId)));
    }

    [Test]
    public void TableProperties_FromSchema_NullArguments_Throw()
    {
        Assert.Throws<ArgumentNullException>(() => _ = new ArrowTableProperties(null!, TestSchema));
        Assert.Throws<ArgumentNullException>(() => _ = new ArrowTableProperties("c.s.t", (Schema)null!));
    }

    [Test]
    public void IngestBatch_NullBatch_ThrowsAtCall()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);

        Assert.Throws<ArgumentNullException>(() => stream.IngestBatch(null!));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestBatchAsync(null!));
    }
}
