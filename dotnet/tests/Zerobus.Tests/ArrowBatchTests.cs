using System.Buffers;
using System.Reflection;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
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

    internal static RecordBatch TestBatch() => new RecordBatch.Builder()
        .Append("id", false, c => c.Int64(b => b.AppendRange([1L, 2L])))
        .Append("name", true, c => c.String(b => b.Append("a").AppendNull()))
        .Append("ts", true, new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "America/New_York"))
            .Append(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero)).AppendNull().Build())
        .Append("ok", true, c => c.Boolean(b => b.Append(true).Append(false)))
        .Append("amount", true, c => c.Decimal128(new Decimal128Type(10, 2), b => b.Append(12.34m).Append(-0.5m)))
        .Build();

    private static RecordBatch IdBatch(params long[] ids) => new RecordBatch.Builder()
        .Append("id", false, c => c.Int64(b => b.AppendRange(ids)))
        .Build();

    private static RecordBatch DecimalScaleMismatchBatch()
    {
        var columnType = new Decimal128Type(10, 0);
        var schema = new Schema.Builder().Field(new Field("amount", new Decimal128Type(10, 2), true)).Build();
        var amount = new Decimal128Array.Builder(columnType).Append(42m).Build();
        return new RecordBatch(schema, new IArrowArray[] { amount }, 1);
    }

    private static void AssertInvalidBatch(ZerobusException? exception)
    {
        Assert.That(exception, Is.Not.Null);
        Assert.That(exception!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(exception.IsRetryable, Is.False);
    }

    // A column type that the IPC writer cannot serialize.
    internal static RecordBatch UnwritableBatch()
    {
        var schema = new Schema.Builder().Field(new Field("x", new UnsupportedType(), true)).Build();
        return new RecordBatch(schema, new IArrowArray[] { new NullArray(1) }, 1);
    }

    [Test]
    public void PooledBufferStream_GrowsAndWritesTheSameBytesAsMemoryStream()
    {
        var pool = new CountingPool();
        using var stream = new PooledBufferStream(1, pool);
        using var expected = new MemoryStream();
        var bytes = Enumerable.Range(0, 256).Select(i => (byte)i).ToArray();

        foreach (var (offset, count) in new[] { (0, 1), (1, 3), (4, 12), (16, 48), (64, 192) })
        {
            stream.Write(bytes, offset, count);
            expected.Write(bytes, offset, count);
            Assert.That(stream.Length, Is.EqualTo(expected.Length));
            Assert.That(stream.Position, Is.EqualTo(expected.Position));
        }
        stream.WriteByte(42);
        expected.WriteByte(42);
        stream.Flush();

        Assert.That(stream.WrittenBytes.ToArray(), Is.EqualTo(expected.ToArray()));
        Assert.That(stream.Length, Is.EqualTo(expected.Length));
        Assert.That(stream.Position, Is.EqualTo(expected.Position));
        Assert.That(pool.Rented.Count, Is.GreaterThanOrEqualTo(4));
        Assert.That(pool.Returned.Count, Is.EqualTo(pool.Rented.Count - 1));
        stream.Dispose();
        Assert.That(pool.Returned, Is.EquivalentTo(pool.Rented));
    }

    [Test]
    public void RecordBatch_PooledSerialization_MatchesFreshBufferAndReturnsRental()
    {
        var pool = new CountingPool();
        using var batch = TestBatch();
        var expected = ArrowIpc.SerializeBatch(batch);

        using (var stream = ArrowIpc.SerializeBatchPooled(batch, pool))
        {
            Assert.That(stream.WrittenBytes.ToArray(), Is.EqualTo(expected.ToArray()));
            Assert.That(pool.Returned.Count, Is.EqualTo(pool.Rented.Count - 1));
        }
        Assert.That(pool.Returned, Is.EquivalentTo(pool.Rented));
    }

    [Test]
    public void RecordBatch_PooledSerialization_WriterFailureDropsRental()
    {
        var pool = new CountingPool();
        using var batch = UnwritableBatch();

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatchPooled(batch, pool));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.InnerException, Is.InstanceOf<NotSupportedException>());
        Assert.That(pool.Rented.Count, Is.EqualTo(1));
        Assert.That(pool.Returned, Is.Empty);
    }

    private sealed class CountingPool : ArrayPool<byte>
    {
        internal List<byte[]> Rented { get; } = new();
        internal List<byte[]> Returned { get; } = new();
        internal Action? OnRent { get; init; }

        public override byte[] Rent(int minimumLength)
        {
            var buffer = new byte[minimumLength];
            Rented.Add(buffer);
            OnRent?.Invoke();
            return buffer;
        }

        public override void Return(byte[] array, bool clearArray = false) => Returned.Add(array);
    }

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
    public void IngestBatch_DecimalScaleMismatch_IsNonRetryableInvalidArgument()
    {
        using var batch = DecimalScaleMismatchBatch();
        var table = $"metrics.unit.arrow_decimal.{Guid.NewGuid():N}";
        using var errors = new MetricListener(table, "zerobus.client.errors");

        // Direct serialization is safe to check without a native stream and protects the regression test.
        var serializationEx = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));
        AssertInvalidBatch(serializationEx);
        Assert.That(serializationEx!.Message, Does.Contain("Column 0 ('amount')"));
        Assert.That(serializationEx.Message, Does.Contain("Decimal128(10, 0)"));
        Assert.That(serializationEx.Message, Does.Contain("Decimal128(10, 2)"));

        using var syncStream = new ZerobusArrowStream(IntPtr.Zero);
        syncStream.RegisterMetrics(table);
        var syncEx = Assert.Throws<ZerobusException>(() => syncStream.IngestBatch(batch));
        AssertInvalidBatch(syncEx);
        Assert.That(syncEx!.Message, Is.EqualTo(serializationEx.Message));

        Assert.That(errors.Snapshot(), Has.Length.EqualTo(1));

        using var asyncStream = new ZerobusArrowStream(IntPtr.Zero);
        asyncStream.RegisterMetrics(table);
        var task = asyncStream.IngestBatchAsync(batch);
        Assert.That(task.IsFaulted, Is.True);
        var asyncEx = Assert.ThrowsAsync<ZerobusException>(async () => await task);
        AssertInvalidBatch(asyncEx);
        Assert.That(asyncEx!.Message, Is.EqualTo(serializationEx.Message));

        var counted = errors.Snapshot();
        Assert.That(counted, Has.Length.EqualTo(2));
        Assert.That(counted.Select(m => (m.Value, m.Tags["zerobus.stream.kind"], m.Tags["error.type"])),
            Is.All.EqualTo((1L, (object)"arrow", (object)"InvalidArgument")));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsColumnCountMismatch()
    {
        var schema = new Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("name", StringType.Default, true))
            .Build();
        var ids = new Int64Array.Builder().Append(1).Build();
        using var batch = new RecordBatch(schema, new IArrowArray[] { ids }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.Message, Does.Contain("1 columns"));
        Assert.That(ex.Message, Does.Contain("2 fields"));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsNestedListTypeMismatch()
    {
        var columnType = new ListType(Int32Type.Default);
        var schema = new Schema.Builder()
            .Field(new Field("items", new ListType(Int64Type.Default), false))
            .Build();
        var values = new Int32Array.Builder().Append(7).Build();
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1]).Build();
        var items = new ListArray(columnType, 1, offsets, values, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { items }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.Message, Does.Contain("Column 0 ('items')"));
        Assert.That(ex.Message, Does.Contain("List<int32>"));
        Assert.That(ex.Message, Does.Contain("List<int64>"));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsListChildDataTypeMismatch()
    {
        var listType = new ListType(new Decimal128Type(10, 2));
        var schema = new Schema.Builder().Field(new Field("items", listType, false)).Build();
        var values = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build();
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1]).Build();
        var items = new ListArray(listType, 1, offsets, values, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { items }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('items') has nested data of type Decimal128(10, 0), " +
            "but the schema expects Decimal128(10, 2)."));
        var pooledEx = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatchPooled(batch));
        AssertInvalidBatch(pooledEx);
        Assert.That(pooledEx!.Message, Is.EqualTo(ex.Message));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsStructChildDataTypeMismatch()
    {
        var type = new StructType(new[] { new Field("amount", new Decimal128Type(10, 2), false) });
        var schema = new Schema.Builder().Field(new Field("item", type, false)).Build();
        var values = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build();
        var item = new StructArray(type, 1, new IArrowArray[] { values }, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { item }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('item') has nested data of type Decimal128(10, 0), " +
            "but the schema expects Decimal128(10, 2)."));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsStructChildNameMismatch()
    {
        // Same child types, swapped names: without the name check the values would silently swap.
        var schemaType = new StructType(new[]
        {
            new Field("credit", new Decimal128Type(10, 2), false),
            new Field("debit", new Decimal128Type(10, 2), false),
        });
        var dataType = new StructType(new[]
        {
            new Field("debit", new Decimal128Type(10, 2), false),
            new Field("credit", new Decimal128Type(10, 2), false),
        });
        var schema = new Schema.Builder().Field(new Field("item", schemaType, false)).Build();
        var children = new IArrowArray[]
        {
            new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(1m).Build(),
            new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(2m).Build(),
        };
        var item = new StructArray(dataType, 1, children, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { item }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('item') has type " +
            "Struct<debit: Decimal128(10, 2), credit: Decimal128(10, 2)>, " +
            "but the schema field has Struct<credit: Decimal128(10, 2), debit: Decimal128(10, 2)>."));
    }

    [Test]
    public void RecordBatch_Serialize_AcceptsMapEntriesWithDifferentNames()
    {
        // Arrow gives map entry and entry-child names no meaning, so only the key and value types matter.
        var mapType = new MapType(StringType.Default, Int64Type.Default, false, false);
        var schema = new Schema.Builder().Field(new Field("items", mapType, false)).Build();
        var entryType = new StructType(new[]
        {
            new Field("k", StringType.Default, false),
            new Field("v", Int64Type.Default, false),
        });
        var entries = new StructArray(entryType, 1, new IArrowArray[]
        {
            new StringArray.Builder().Append("a").Build(),
            new Int64Array.Builder().Append(1L).Build(),
        }, ArrowBuffer.Empty, 0, 0);
        var map = new MapArray(mapType, 1,
            new ArrowBuffer.Builder<int>().AppendRange([0, 1]).Build(), entries, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { map }, 1);

        using var back = ArrowIpc.DeserializeBatch(ArrowIpc.SerializeBatch(batch).ToArray());

        var backMap = (MapArray)back!.Column(0);
        var first = (StructArray)backMap.GetSlicedValues(0);
        Assert.That(((StringArray)first.Fields[0]).GetString(0), Is.EqualTo("a"));
        Assert.That(((Int64Array)first.Fields[1]).GetValue(0), Is.EqualTo(1L));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsMapValueDataTypeMismatch()
    {
        var type = new MapType(StringType.Default, new Decimal128Type(10, 2), false, false);
        var schema = new Schema.Builder().Field(new Field("items", type, false)).Build();
        var keys = new StringArray.Builder().Append("a").Build();
        var values = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build();
        var entries = new StructArray(type.KeyValueType, 1, new IArrowArray[] { keys, values }, ArrowBuffer.Empty, 0, 0);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1]).Build();
        var items = new MapArray(type, 1, offsets, entries, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { items }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('items') has nested data of type Decimal128(10, 0), " +
            "but the schema expects Decimal128(10, 2)."));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsDictionaryValueDataTypeMismatch()
    {
        var type = new DictionaryType(Int32Type.Default, new Decimal128Type(10, 2), ordered: false);
        var schema = new Schema.Builder().Field(new Field("amount", type, false)).Build();
        var indices = new Int32Array.Builder().Append(0).Build();
        var values = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build();
        var amount = new DictionaryArray(type, indices, values);
        using var batch = new RecordBatch(schema, new IArrowArray[] { amount }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('amount') has nested data of type Decimal128(10, 0), " +
            "but the schema expects Decimal128(10, 2)."));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsMissingStructChild()
    {
        var type = new StructType(new[] { new Field("value", Int32Type.Default, false) });
        var schema = new Schema.Builder().Field(new Field("item", type, false)).Build();
        var item = new StructArray(type, 1, System.Array.Empty<IArrowArray>(), ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { item }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.RawMessage, Is.EqualTo("Column 0 ('item') has 0 nested children, but the schema expects 1."));
    }

    [Test]
    public void RecordBatch_NestedStructAndList_RoundTrip()
    {
        var listType = new ListType(new Decimal128Type(10, 2));
        var type = new StructType(new[] { new Field("amounts", listType, false) });
        var schema = new Schema.Builder().Field(new Field("item", type, false)).Build();
        var values = new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(42m).Build();
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1]).Build();
        var list = new ListArray(listType, 1, offsets, values, ArrowBuffer.Empty, 0, 0);
        var item = new StructArray(type, 1, new IArrowArray[] { list }, ArrowBuffer.Empty, 0, 0);
        using var batch = new RecordBatch(schema, new IArrowArray[] { item }, 1);

        using var back = ArrowIpc.DeserializeBatch(ArrowIpc.SerializeBatch(batch).ToArray());

        var amounts = (ListArray)((StructArray)back!.Column(0)).Fields[0];
        Assert.That(((Decimal128Array)amounts.GetSlicedValues(0)).GetValue(0), Is.EqualTo(42m));
    }

    [Test]
    public void RecordBatch_Serialize_RejectsTimestampUnitMismatch()
    {
        var columnType = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema.Builder()
            .Field(new Field("created", new TimestampType(TimeUnit.Nanosecond, "UTC"), true))
            .Build();
        var created = new TimestampArray.Builder(columnType)
            .Append(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero))
            .Build();
        using var batch = new RecordBatch(schema, new IArrowArray[] { created }, 1);

        var ex = Assert.Throws<ZerobusException>(() => ArrowIpc.SerializeBatch(batch));

        AssertInvalidBatch(ex);
        Assert.That(ex!.Message, Does.Contain("Column 0 ('created')"));
        Assert.That(ex.Message, Does.Contain("Timestamp(Microsecond, UTC)"));
        Assert.That(ex.Message, Does.Contain("Timestamp(Nanosecond, UTC)"));
    }

    [Test]
    public void RecordBatch_SlicedBatch_RoundTripsExactValuesAndNulls()
    {
        using var batch = new RecordBatch.Builder()
            .Append("id", false, c => c.Int64(b => b.AppendRange([1L, 2L, 3L])))
            .Append("name", true, c => c.String(b => b.Append("a").AppendNull().Append("c")))
            .Build();
        using var slice = batch.Slice(1, 1);

        using var back = ArrowIpc.DeserializeBatch(ArrowIpc.SerializeBatch(slice).ToArray());

        Assert.That(back, Is.Not.Null);
        Assert.That(back!.Length, Is.EqualTo(1));
        Assert.That(((Int64Array)back.Column(0)).ToArray(), Is.EqualTo(new long[] { 2 }));
        Assert.That(((StringArray)back.Column(1)).IsNull(0), Is.True);
    }

    [Test]
    public void RecordBatch_NestedSliceAtOffset_RoundTripsExactValuesAndNulls()
    {
        // Four rows; the slice keeps rows 2 and 3, so every column starts at offset 2.
        var listType = new ListType(Int64Type.Default);
        var list = new ListArray(listType, 4,
            new ArrowBuffer.Builder<int>().AppendRange([0, 2, 3, 3, 6]).Build(),
            new Int64Array.Builder().AppendRange([1L, 2L, 3L, 4L, 5L, 6L]).Build(),
            new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(false).Append(true).Build(),
            1, 0);

        var structType = new StructType(new List<Field> { new("x", Int64Type.Default, true) });
        var item = new StructArray(structType, 4,
            new IArrowArray[] { new Int64Array.Builder().Append(10).Append(20).AppendNull().Append(40).Build() },
            new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(true).Append(false).Build(),
            1, 0);

        var mapType = new MapType(StringType.Default, Int64Type.Default, false, false);
        var entries = new StructArray(mapType.KeyValueType, 4, new IArrowArray[]
        {
            new StringArray.Builder().Append("a").Append("b").Append("c").Append("d").Build(),
            new Int64Array.Builder().AppendRange([1L, 2L, 3L, 4L]).Build(),
        }, ArrowBuffer.Empty, 0, 0);
        var map = new MapArray(mapType, 4,
            new ArrowBuffer.Builder<int>().AppendRange([0, 1, 1, 3, 4]).Build(),
            entries, ArrowBuffer.Empty, 0, 0);

        var flag = new BooleanArray.Builder().Append(true).Append(false).AppendNull().Append(true).Build();

        var schema = new Schema.Builder()
            .Field(new Field("list", listType, true))
            .Field(new Field("item", structType, true))
            .Field(new Field("map", mapType, false))
            .Field(new Field("flag", BooleanType.Default, true))
            .Build();
        using var batch = new RecordBatch(schema, new IArrowArray[] { list, item, map, flag }, 4);
        using var slice = batch.Slice(2, 2);

        using var back = ArrowIpc.DeserializeBatch(ArrowIpc.SerializeBatch(slice).ToArray());

        Assert.That(back, Is.Not.Null);
        Assert.That(back!.Length, Is.EqualTo(2));

        var backList = (ListArray)back.Column(0);
        Assert.That(backList.IsNull(0), Is.True);
        Assert.That(backList.IsNull(1), Is.False);
        Assert.That(((Int64Array)backList.GetSlicedValues(1)).ToArray(), Is.EqualTo(new long[] { 4, 5, 6 }));

        var backItem = (StructArray)back.Column(1);
        var x = (Int64Array)backItem.Fields[0];
        Assert.That(backItem.IsNull(0), Is.False);
        Assert.That(x.IsNull(0), Is.True);
        Assert.That(backItem.IsNull(1), Is.True);

        var backMap = (MapArray)back.Column(2);
        var first = (StructArray)backMap.GetSlicedValues(0);
        Assert.That(((StringArray)first.Fields[0]).GetString(0), Is.EqualTo("b"));
        Assert.That(((StringArray)first.Fields[0]).GetString(1), Is.EqualTo("c"));
        Assert.That(((Int64Array)first.Fields[1]).ToArray(), Is.EqualTo(new long[] { 2, 3 }));
        var second = (StructArray)backMap.GetSlicedValues(1);
        Assert.That(((StringArray)second.Fields[0]).GetString(0), Is.EqualTo("d"));
        Assert.That(((Int64Array)second.Fields[1]).ToArray(), Is.EqualTo(new long[] { 4 }));

        var backFlag = (BooleanArray)back.Column(3);
        Assert.That(backFlag.GetValue(0), Is.Null);
        Assert.That(backFlag.GetValue(1), Is.True);
    }

    [Test]
    public void RecordBatch_Serialize_PreSizesUnslicedBatchAndNotSliceFromZero()
    {
        using var batch = IdBatch(Enumerable.Range(0, 100_000).Select(i => (long)i).ToArray());

        // Pre-sized: the buffer is close to the written size, not a doubled growth buffer.
        var whole = ArrowIpc.SerializeBatch(batch);
        Assert.That(whole.Array!.Length, Is.LessThan(whole.Count + 4096));

        // A slice from row 0 keeps its parent's buffers; it must not be sized from them.
        using var slice = batch.Slice(0, 1);
        var sliced = ArrowIpc.SerializeBatch(slice);
        Assert.That(sliced.Array!.Length, Is.LessThan(64 * 1024));
        using var back = ArrowIpc.DeserializeBatch(sliced.ToArray());
        Assert.That(((Int64Array)back!.Column(0)).ToArray(), Is.EqualTo(new long[] { 0 }));
    }

    [Test]
    public void RecordBatch_Serialize_ZeroStartStringSlice_DoesNotPreSizeFromParent()
    {
        var value = new string('a', 32 * 1024);
        using var batch = new RecordBatch.Builder()
            .Append("name", false, c => c.String(b => b.AppendRange(Enumerable.Repeat(value, 20))))
            .Build();

        var whole = ArrowIpc.SerializeBatch(batch);
        Assert.That(whole.Array!.Length, Is.LessThan(whole.Count + 4096));

        using var slice = batch.Slice(0, 1);
        var sliced = ArrowIpc.SerializeBatch(slice);
        Assert.That(sliced.Array!.Length, Is.LessThan(128 * 1024));
        using var back = ArrowIpc.DeserializeBatch(sliced.ToArray());
        Assert.That(((StringArray)back!.Column(0)).GetString(0), Is.EqualTo(value));
    }

    [Test]
    public void RecordBatch_Serialize_ZeroStartListSlice_DoesNotPreSizeFromParent()
    {
        var offsets = new ArrowBuffer.Builder<int>().AppendRange(Enumerable.Range(0, 20)).Append(100_000).Build();
        var values = new Int64Array.Builder().AppendRange(Enumerable.Range(0, 100_000).Select(i => (long)i)).Build();
        var type = new ListType(Int64Type.Default);
        var list = new ListArray(type, 20, offsets, values, ArrowBuffer.Empty, 0, 0);
        var schema = new Schema.Builder().Field(new Field("items", type, nullable: false)).Build();
        using var batch = new RecordBatch(schema, new IArrowArray[] { list }, 20);

        var whole = ArrowIpc.SerializeBatch(batch);
        Assert.That(whole.Array!.Length, Is.LessThan(whole.Count + 4096));

        using var slice = batch.Slice(0, 1);
        var sliced = ArrowIpc.SerializeBatch(slice);
        Assert.That(sliced.Array!.Length, Is.LessThan(64 * 1024));
        using var back = ArrowIpc.DeserializeBatch(sliced.ToArray());
        var items = (ListArray)back!.Column(0);
        Assert.That(((Int64Array)items.GetSlicedValues(0)).ToArray(), Is.EqualTo(new long[] { 0 }));
    }

    [Test]
    public void RecordBatch_DictionaryColumn_RoundTripsAfterReaderIsDisposed()
    {
        var dictionaryType = new DictionaryType(Int32Type.Default, StringType.Default, ordered: false);
        var values = new StringArray.Builder().Append("x").Append("y").Build();
        var indices = new Int32Array.Builder().Append(1).Append(0).Append(1).Build();
        var schema = new Schema.Builder().Field(new Field("color", dictionaryType, nullable: false)).Build();
        using var batch = new RecordBatch(schema, new IArrowArray[] { new DictionaryArray(dictionaryType, indices, values) }, 3);

        // DeserializeBatch disposes its reader before it returns, so the batch must not depend on it.
        using var back = ArrowIpc.DeserializeBatch(ArrowIpc.SerializeBatch(batch).ToArray());

        Assert.That(back, Is.Not.Null);
        var column = (DictionaryArray)back!.Column(0);
        var decoded = Enumerable.Range(0, column.Length)
            .Select(i => ((StringArray)column.Dictionary).GetString(((Int32Array)column.Indices).GetValue(i)!.Value))
            .ToArray();
        Assert.That(decoded, Is.EqualTo(new[] { "y", "x", "y" }));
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
            Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(ex.Message, Does.Contain("An unacknowledged Arrow IPC stream"));
        }
    }

    [Test]
    public void ToBatches_GarbageEntry_KeepsReaderExceptionAsCause()
    {
        using var batch = TestBatch();
        var ipc = ArrowIpc.SerializeBatch(batch).ToArray();

        // A truncated IPC stream fails inside the reader, so the entry keeps the reader's exception.
        var truncated = ipc[..(ipc.Length / 2)];

        var ex = Assert.Throws<ZerobusException>(() => ZerobusArrowStream.ToBatches([ipc, truncated]));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.InnerException, Is.Not.Null);
    }

    [Test]
    public void ToBatches_TwoDistinctBatches_ReturnsThemInOrder()
    {
        using var first = TestBatch();
        using var second = IdBatch(7, 8, 9);
        var ipc = new[] { ArrowIpc.SerializeBatch(first).ToArray(), ArrowIpc.SerializeBatch(second).ToArray() };

        var batches = ZerobusArrowStream.ToBatches(ipc);
        try
        {
            Assert.That(batches.Select(b => ((Int64Array)b.Column(0)).ToArray()),
                Is.EqualTo(new[] { new long[] { 1, 2 }, new long[] { 7, 8, 9 } }));
        }
        finally
        {
            foreach (var b in batches) b.Dispose();
        }
    }

    [Test]
    public void TableProperties_FromSchema_WritesSchemaOnlyIpc()
    {
        var props = new ArrowTableProperties("c.s.t", TestSchema);

        Assert.That(props.TableName, Is.EqualTo("c.s.t"));
        using var reader = new ArrowStreamReader(props.SchemaIpc);
        var back = reader.Schema;
        Assert.That(back.FieldsList.Select(f => f.Name), Is.EqualTo(TestSchema.FieldsList.Select(f => f.Name)));
        Assert.That(back.FieldsList.Select(f => f.DataType.TypeId), Is.EqualTo(TestSchema.FieldsList.Select(f => f.DataType.TypeId)));
    }

    [Test]
    public void TableProperties_FromSchema_NullSchema_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => _ = new ArrowTableProperties("c.s.t", (Schema)null!));
    }

    [Test]
    public void TableProperties_FromUnwritableSchema_ThrowsInvalidArgumentWithCause()
    {
        var schema = new Schema.Builder().Field(new Field("x", new UnsupportedType(), true)).Build();

        var ex = Assert.Throws<ZerobusException>(() => _ = new ArrowTableProperties("c.s.t", schema));

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.InnerException, Is.InstanceOf<NotSupportedException>());
    }

    [Test]
    public void IngestBatch_NullBatch_ThrowsAtCall()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);

        Assert.Throws<ArgumentNullException>(() => stream.IngestBatch(null!));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestBatchAsync(null!));
    }

    [Test]
    public async Task IngestBatchAsync_PendingClose_CancelsAndReturnsTheBuffer()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var pending = new TaskCompletionSource(new StrongBox<int>(), TaskCreationOptions.RunContinuationsAsynchronously);
        typeof(StreamLifetime).GetField("_pendingClose", flags)!.SetValue(ArrowRecreateTests.Lifetime(stream), pending.Task);
        var pool = new CountingPool();
        using var batch = TestBatch();
        using var cts = new CancellationTokenSource();
        try
        {
            // The ingest waits for the pending close instead of running the native ingest.
            var task = stream.IngestBatchAsync(batch, pool, cts.Token);
            Assert.That(task.IsCompleted, Is.False);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await task);
            // The canceled wait never reached the native call, so the rented buffer came back.
            Assert.That(pool.Rented, Is.Not.Empty);
            Assert.That(pool.Returned, Is.EqualTo(pool.Rented));
        }
        finally
        {
            ptr.SetValue(ArrowRecreateTests.Lifetime(stream), IntPtr.Zero);
            pending.TrySetResult();
            await stream.DisposeAsync();
        }
    }

    [Test]
    public void IngestBatchAsync_CanceledWhileSerializing_ReturnsTheBuffer()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        using var batch = TestBatch();
        using var cts = new CancellationTokenSource();
        // The cancel lands after IngestBatchAsync checked the token, while the batch is written.
        var pool = new CountingPool { OnRent = cts.Cancel };

        var task = stream.IngestBatchAsync(batch, pool, cts.Token);

        Assert.That(task.IsCanceled, Is.True);
        // No native call ran, so the rented buffer came back.
        Assert.That(pool.Rented, Is.Not.Empty);
        Assert.That(pool.Returned, Is.EquivalentTo(pool.Rented));
    }

    [Test]
    public void IngestBatch_UnwritableBatch_ReportsInvalidArgumentWithCause()
    {
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        var batch = UnwritableBatch();

        var ex = Assert.Throws<ZerobusException>(() => stream.IngestBatch(batch));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.InnerException, Is.InstanceOf<NotSupportedException>());

        // The async form reports the same failure through the task.
        var asyncEx = Assert.ThrowsAsync<ZerobusException>(async () => await stream.IngestBatchAsync(batch));
        Assert.That(asyncEx!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(asyncEx.InnerException, Is.InstanceOf<NotSupportedException>());
    }

    // An Arrow type the IPC writer cannot serialize.
    private sealed class UnsupportedType : IArrowType
    {
        public ArrowTypeId TypeId => ArrowTypeId.Null;
        public string Name => "unsupported";
        public bool IsFixedWidth => false;
        public void Accept(IArrowTypeVisitor visitor) => throw new NotSupportedException("The IPC writer cannot serialize this type.");
    }
}
