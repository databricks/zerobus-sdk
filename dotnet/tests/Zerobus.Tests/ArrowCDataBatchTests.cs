using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.C;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public sealed class ArrowCDataBatchTests
{
    private static readonly Schema Schema = new Schema.Builder()
        .Field(new Field("id", Int64Type.Default, nullable: false))
        .Build();

    private static RecordBatch MakeNativeBatch(long id = 17)
    {
        var values = new Int64Array.Builder().Append(id).Build();
        return new RecordBatch(Schema, [values], 1);
    }

    private static RecordBatch MakeManagedBatch(long id = 17)
    {
        var bytes = BitConverter.GetBytes(id);
        var data = new ArrayData(
            Int64Type.Default,
            1,
            0,
            0,
            [ArrowBuffer.Empty, new ArrowBuffer((ReadOnlyMemory<byte>)bytes)],
            []);
        return new RecordBatch(Schema, [new Int64Array(data)], 1);
    }

    private static object? BufferOwner(ArrowBuffer buffer) =>
        typeof(ArrowBuffer).GetField("_memoryOwner", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buffer);

    private static NativeMemoryManager GetManager(RecordBatch batch) => (NativeMemoryManager)BufferOwner(batch.Column(0).Data.Buffers[1])!;

    private static IntPtr GetManagerPointer(NativeMemoryManager manager) =>
        (IntPtr)typeof(NativeMemoryManager).GetField("_ptr", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;

    private static IntPtr GetManagerPointer(RecordBatch batch) => GetManagerPointer(GetManager(batch));

    private static ZerobusArrowStream FakeStream() => new(new IntPtr(1));

    private static ZerobusArrowStream FakeStream(Schema streamSchema) =>
        new(new IntPtr(1), schema: new ArrowStreamSchema(ArrowIpc.SerializeSchema(streamSchema)));

    private static void DisposeFakeStream(ZerobusArrowStream stream)
    {
        var lifetime = typeof(ZerobusArrowStream).GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
        typeof(StreamLifetime).GetField("_ptr", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(lifetime, IntPtr.Zero);
        stream.Dispose();
    }

#if DEBUG
    [Test]
    public unsafe void IngestCDataBatch_NativeSuccess_ReleasesCStructsAndConsumesBatch()
    {
        var batch = MakeNativeBatch();
        var manager = GetManager(batch);
        var stream = FakeStream();
        ReleaseTracker.Reset();
        NativeArrowInterop.IngestCDataForTest = (IntPtr _, CArrowArray* array, CArrowSchema* schema, ref CResult result) =>
        {
            ReleaseTracker.Attach(array, schema);
            result.Success = true;
            return 42;
        };

        try
        {
            Assert.That(stream.IngestCDataBatch(batch), Is.EqualTo(42));
            Assert.That(GetManagerPointer(manager), Is.EqualTo(IntPtr.Zero));
            Assert.That(ReleaseTracker.ArrayCount, Is.EqualTo(1));
            Assert.That(ReleaseTracker.SchemaCount, Is.EqualTo(1));
        }
        finally
        {
            NativeArrowInterop.IngestCDataForTest = null;
            DisposeFakeStream(stream);
        }
    }

    [Test]
    public unsafe void IngestCDataBatch_NativeRejects_ReleasesCStructsAndCountsError()
    {
        var batch = MakeNativeBatch();
        var manager = GetManager(batch);
        var stream = FakeStream();
        var table = $"metrics.unit.c_data.{Guid.NewGuid():N}";
        using var errors = new MetricListener(table, "zerobus.client.errors");
        stream.RegisterMetrics(table);
        ReleaseTracker.Reset();
        NativeArrowInterop.IngestCDataForTest = (IntPtr _, CArrowArray* array, CArrowSchema* schema, ref CResult result) =>
        {
            ReleaseTracker.Attach(array, schema);
            result.Success = false;
            result.IsRetryable = false;
            result.ErrorCode = (int)ZerobusErrorCode.InvalidSchema;
            return -1;
        };

        try
        {
            var error = Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));
            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidSchema));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data.Contains(ZerobusArrowStream.CDataBatchUsableKey), Is.False);
            Assert.That(GetManagerPointer(manager), Is.EqualTo(IntPtr.Zero));
            Assert.That(ReleaseTracker.ArrayCount, Is.EqualTo(1));
            Assert.That(ReleaseTracker.SchemaCount, Is.EqualTo(1));
            Assert.That(errors.Snapshot(), Has.Length.EqualTo(1));
            Assert.That(errors.Snapshot()[0].Tags["error.type"], Is.EqualTo(nameof(ZerobusErrorCode.InvalidSchema)));
        }
        finally
        {
            NativeArrowInterop.IngestCDataForTest = null;
            DisposeFakeStream(stream);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatchAsync_ScheduleThrows_ReleasesCStructsOnce(bool zerobusError)
    {
        var batch = MakeNativeBatch();
        var manager = GetManager(batch);
        var stream = FakeStream();
        ReleaseTracker.Reset();
        NativeArrowInterop.BeforeCDataAsyncScheduleForTest = ReleaseTracker.Attach;
        Exception failure = zerobusError
            ? new ZerobusException("schedule failed", isRetryable: false)
            : new InvalidOperationException("schedule failed");
        NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw failure;

        try
        {
            var error = Assert.CatchAsync<Exception>(
                async () => await stream.IngestCDataBatchAsync(batch).WaitAsync(TimeSpan.FromSeconds(10)));

            Assert.That(error, Is.SameAs(failure));
            Assert.That(error!.Data.Contains(ZerobusArrowStream.CDataBatchUsableKey), Is.False);
            Assert.That(GetManagerPointer(manager), Is.EqualTo(IntPtr.Zero));
            Assert.That(ReleaseTracker.ArrayCount, Is.EqualTo(1));
            Assert.That(ReleaseTracker.SchemaCount, Is.EqualTo(1));
            Assert.DoesNotThrow(batch.Dispose);
        }
        finally
        {
            NativeArrowInterop.BeforeCDataAsyncScheduleForTest = null;
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
            DisposeFakeStream(stream);
        }
    }
#endif

    private static RecordBatch Batch(IArrowArray array, int? length = null) =>
        new(SchemaOf(new Field("c", array.Data.DataType, true)), [array], length ?? array.Length);

    private static ArrowBuffer Int32Offsets(params int[] offsets) =>
        new Int32Array.Builder().AppendRange(offsets).Build().Data.Buffers[1];

    private static ArrayData Strings(int length, int offset, ArrowBuffer offsets, ArrowBuffer values, IArrowType? type = null) =>
        new(type ?? StringType.Default, length, 0, offset, [ArrowBuffer.Empty, offsets, values], []);

    private static IArrowArray Int64s(int length, int nullCount, int offset, params ArrowBuffer[] buffers) =>
        new Int64Array(new ArrayData(Int64Type.Default, length, nullCount, offset, buffers, []));

    private static ArrowBuffer[] Int64Buffers(params long[] values) => new Int64Array.Builder().AppendRange(values).Build().Data.Buffers;

    private static Schema TwoColumns(IArrowType second) => new Schema.Builder()
        .Field(new Field("first", Int64Type.Default, nullable: false))
        .Field(new Field("second", second, nullable: false))
        .Build();

    // String row 1 has offsets 5 and 3, while the first and last offsets (0 and 5) are valid.
    private static ArrayData DecreasingAtRowOne() => Strings(3, 0, Int32Offsets(0, 5, 3, 5), NativeBytes("abcde"u8.ToArray()));

    private static RecordBatch DictionaryBatch(
        IArrowType valueType, ArrayData values, Schema? schema = null, IArrowArray? first = null, int key = 0)
    {
        var type = new DictionaryType(Int32Type.Default, valueType, false);
        var indices = new Int32Array.Builder().Append(key).Build();
        var encoded = new DictionaryArray(new ArrayData(type, 1, 0, 0, indices.Data.Buffers, [], dictionary: values));
        return first is null ? Batch(encoded) : new RecordBatch(schema, [first, encoded], 1);
    }

    private static DictionaryArray Dictionary(IArrowArray keys, IArrowArray values) =>
        new(new DictionaryType(keys.Data.DataType, values.Data.DataType, false), keys, values);

    private static Int64Array Int64Range(int count) =>
        new Int64Array.Builder().AppendRange(Enumerable.Range(0, count).Select(i => (long)i)).Build();

    // Each batch fails one pre-export check, named by the message part.
    private static IEnumerable<TestCaseData> Rejections() =>
        new (string Name, string Message, Func<RecordBatch> Build, Schema? StreamSchema)[]
    {
        ("ManagedBuffer", "default native allocator", () => MakeManagedBatch(), null),
        ("SharedNativeBuffer", "column 1 buffer 1", () =>
        {
            var buffers = Int64Buffers(17);
            return new RecordBatch(TwoColumns(Int64Type.Default), [Int64s(1, 0, 0, buffers), Int64s(1, 0, 0, buffers)], 1);
        }, null),
        // decimal(10, 0) under a decimal(10, 2) field: exporting it would read 42 as 0.42.
        ("DecimalScaleMismatch", "Column 0 ('amount')", () => new RecordBatch(
            SchemaOf(new Field("amount", new Decimal128Type(10, 2), true)),
            [new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build()], 1), null),
        // The walk reaches the managed child after the list's native offsets, which must stay unmoved.
        ("ManagedChildBuffer", "column 0 child 0 buffer 1", () => Batch(new ListArray(new ArrayData(
            new ListType(Int64Type.Default), 1, 0, 0, [ArrowBuffer.Empty, Int32Offsets(0, 1)],
            [MakeManagedBatch().Column(0).Data]))), null),
        ("ManagedValidityBuffer", "column 0 buffer 0", () =>
            Batch(Int64s(1, 0, 0, new ArrowBuffer((ReadOnlyMemory<byte>)new byte[] { 0x01 }), Int64Buffers(17)[1])), null),
        // Column 0 claims the buffer first; column 1's dictionary then reuses it.
        ("SharedDictionaryBuffer", "column 1 dictionary buffer 1", () =>
        {
            var values = new Int64Array.Builder().Append(17).Build();
            var type = new DictionaryType(Int32Type.Default, Int64Type.Default, false);
            return DictionaryBatch(Int64Type.Default, values.Data, TwoColumns(type), Int64s(1, 0, 0, values.Data.Buffers));
        }, null),
        // The batch is valid on its own, so only the stream schema check can reject it.
        ("StreamSchemaMismatch", "does not match the stream schema", () => new RecordBatch(
            new Schema.Builder().Field(new Field("other", Int64Type.Default, nullable: false)).Build(),
            [new Int64Array.Builder().Append(17).Build()], 1), Schema),
        // A zero-row column still allocates a native buffer, so a move would show in its pointer.
        ("EmptyBatch", "empty record batch", () => new RecordBatch(Schema, [new Int64Array.Builder().Reserve(4).Build()], 0), Schema),
        ("ColumnLengthMismatch", "column 0", () => Batch(new Int64Array.Builder().Append(17).Build(), length: 2), null),
        ("ShortValidityBitmap", "column 0 buffer 0", () =>
        {
            var bitmap = new ArrowBuffer.Builder<byte>().Append(0xff).Build();
            var length = bitmap.Length * 8; // Builders pad native buffers to 64 bytes.
            return Batch(Int64s(length, 0, 1, bitmap, Int64Buffers(new long[length + 1])[1]));
        }, null),
        ("MissingValidityBitmap", "column 0 buffer 0", () => Batch(Int64s(1, 1, 0, Int64Buffers(17))), null),
        ("ShortFixedWidthValues", "column 0 buffer 1", () => Batch(Int64s(100, 0, 0, Int64Buffers(17))), null),
        ("ShortOffsets", "column 0 buffer 1", () =>
        {
            var text = new StringArray.Builder().Append("a").Build();
            var offset = text.Data.Buffers[1].Length / sizeof(int) - 1;
            return Batch(new StringArray(new ArrayData(StringType.Default, 1, 0, offset, text.Data.Buffers, [])));
        }, null),
        ("LastOffsetBeyondValues", "column 0 buffer 2", () =>
        {
            var values = NativeBytes((byte)'a');
            var offsets = new Int64Array.Builder().Append(0).Append(values.Length + 1).Build().Data.Buffers[1];
            return Batch(new LargeStringArray(Strings(1, 0, offsets, values, LargeStringType.Default)));
        }, null),
        // The array starts at row 1, so its first offset is offsets[1] and its last is offsets[2].
        ("SlicedFirstOffsetAboveLast", "column 0 buffer 1", () =>
            Batch(new StringArray(Strings(1, 1, Int32Offsets(0, 5, 2), NativeBytes((byte)'a', (byte)'b')))), null),
        ("SlicedFirstOffsetNegative", "column 0 buffer 1", () =>
            Batch(new StringArray(Strings(1, 1, Int32Offsets(0, -1, 2), NativeBytes((byte)'a', (byte)'b')))), null),
        // The first and last offsets (0 and 3) are valid; key 1 would read values from 3 to 1.
        ("DecreasingDictionaryOffset", "column 0 dictionary buffer 1", () =>
            DictionaryBatch(StringType.Default, Strings(3, 0, Int32Offsets(0, 3, 1, 3), NativeBytes("abc"u8.ToArray()))), null),
        ("DictionaryKeyOutOfRange", "column 0 buffer 1", () =>
            DictionaryBatch(Int64Type.Default, new Int64Array.Builder().Append(17).Build().Data, key: 5), null),
        // Read as unsigned, key -1 would be 255, inside the 256-value dictionary.
        ("DictionaryInt8NegativeKey", "dictionary key -1", () =>
            Batch(Dictionary(new Int8Array.Builder().Append(-1).Build(), Int64Range(256))), null),
        ("DecreasingStringOffsets", "column 0 buffer 1", () => Batch(new StringArray(DecreasingAtRowOne())), null),
        // "é" is 0xC3 0xA9, so offset 1 starts row 1 at a continuation byte.
        ("OffsetInsideUtf8Character", "offset 1 points inside a UTF-8 character", () =>
            Batch(new StringArray(Strings(2, 0, Int32Offsets(0, 1, 2), NativeBytes("é"u8.ToArray())))), null),
        ("InvalidUtf8Values", "column 0 buffer 2", () => Batch(new LargeStringArray(Strings(1, 0,
            new Int64Array.Builder().Append(0).Append(1).Build().Data.Buffers[1], NativeBytes(0xFF), LargeStringType.Default))), null),
        ("DecreasingOffsetsAtListRows", "column 0 child 0 buffer 1", () => Batch(new ListArray(new ArrayData(
            new ListType(StringType.Default), 1, 0, 0, [ArrowBuffer.Empty, Int32Offsets(1, 2)], [DecreasingAtRowOne()]))), null),
        ("DecreasingOffsetsAtFixedSizeListRows", "column 0 child 0 buffer 1", () => Batch(new FixedSizeListArray(new ArrayData(
            new FixedSizeListType(StringType.Default, 1), 1, 0, 1, [ArrowBuffer.Empty], [DecreasingAtRowOne()]))), null),
        ("DecreasingOffsetsAtStructRows", "column 0 child 0 buffer 1", () => Batch(new StructArray(new ArrayData(
            new StructType([new Field("s", StringType.Default, true)]), 1, 0, 1, [ArrowBuffer.Empty], [DecreasingAtRowOne()]))), null),
        ("ListChildShorterThanLastOffset", "column 0 child 0", () => Batch(new ListArray(new ArrayData(
            new ListType(Int64Type.Default), 1, 0, 0, [ArrowBuffer.Empty, Int32Offsets(0, 2)],
            [new Int64Array.Builder().Append(17).Build().Data]))), null),
        ("NullInNonNullableColumn", "column 0: non-nullable field 'c'", () => new RecordBatch(
            SchemaOf(new Field("c", Int64Type.Default, false)), [new Int64Array.Builder().Append(1).AppendNull().Build()], 2), null),
        ("NullInNonNullableStructChild", "column 0 child 0: non-nullable field 'a'", () => Batch(new StructArray(
            new StructType([new Field("a", Int32Type.Default, false)]), 2,
            [new Int32Array.Builder().Append(1).AppendNull().Build()], ArrowBuffer.Empty)), null),
        ("NullInNonNullableListItem", "column 0 child 0: non-nullable field 'item'", () => Batch(new ListArray(new ArrayData(
            new ListType(new Field("item", Int32Type.Default, false)), 1, 0, 0, [ArrowBuffer.Empty, Int32Offsets(0, 2)],
            [new Int32Array.Builder().Append(1).AppendNull().Build().Data]))), null),
        // The array type allows nulls in 'a'; the schema the export sends does not.
        ("NullInSchemaNonNullableStructChild", "column 0 child 0: non-nullable field 'a'", () => new RecordBatch(
            SchemaOf(new Field("c", new StructType([new Field("a", Int32Type.Default, false)]), true)),
            [new StructArray(new StructType([new Field("a", Int32Type.Default, true)]), 2,
                [new Int32Array.Builder().Append(1).AppendNull().Build()], ArrowBuffer.Empty)], 2), null),
        ("NullInNonNullableFixedSizeListItem", "column 0 child 0: non-nullable field 'item'", () => Batch(new FixedSizeListArray(
            new ArrayData(new FixedSizeListType(new Field("item", Int32Type.Default, false), 2), 1, 0, 0, [ArrowBuffer.Empty],
                [new Int32Array.Builder().Append(1).AppendNull().Build().Data]))), null),
        // Row 1 of [[1], [null]], so the item offsets must be read at the slice's row.
        ("NullItemInSlicedList", "column 0 child 0: non-nullable field 'item'", () => Batch(new ListArray(new ArrayData(
            new ListType(new Field("item", Int32Type.Default, false)), 1, 0, 1, [ArrowBuffer.Empty, Int32Offsets(0, 1, 2)],
            [new Int32Array.Builder().Append(1).AppendNull().Build().Data]))), null),
        // Rows 1 and 2 of [1, 2, null] with an unknown null count; the null is in the slice's last row.
        ("NullInSlicedColumnUnknownNullCount", "column 0: non-nullable field 'c'", () => new RecordBatch(
            SchemaOf(new Field("c", Int64Type.Default, false)), [Int64s(2, -1, 1, NativeBytes(0x03), Int64Buffers(1, 2, 3)[1])], 2), null),
        // The native import does not check dictionary values; the IPC reader of IngestBatch does.
        ("NullInNestedDictionaryValues", "column 0 dictionary child 0: non-nullable field 'a'", () => DictionaryBatch(
            new StructType([new Field("a", Int32Type.Default, false)]), new StructArray(
                new StructType([new Field("a", Int32Type.Default, false)]), 1,
                [new Int32Array.Builder().AppendNull().Build()], ArrowBuffer.Empty).Data), null),
        ("OffsetPlusLengthBeyondInt32", "column 0 buffer 1", () => Batch(Int64s(2, 0, int.MaxValue, Int64Buffers(17))), null),
        ("NegativeOffset", "column 0", () => Batch(Int64s(1, 0, -1, Int64Buffers(17))), null),
        ("UnsupportedSizeCheck", "column 0", () => Batch(new ListViewArray(new ArrayData(
            new ListViewType(Int64Type.Default), 1, 0, 0, [ArrowBuffer.Empty, Int32Offsets(0), Int32Offsets(1)],
            [new Int64Array.Builder().Append(17).Build().Data]))), null),
    }.SelectMany(c => new[] { false, true }.Select(useAsync => new TestCaseData(c.Build, c.Message, c.StreamSchema, useAsync)
        .SetName($"IngestCDataBatch_{c.Name}_RejectedBeforeExport({(useAsync ? "async" : "sync")})")));

    // A rejected batch stays usable: InvalidArgument with the usable key, no native call, and no
    // native buffer moved.
    [TestCaseSource(nameof(Rejections))]
    public unsafe void IngestCDataBatch_InvalidBatch_RejectedBeforeExport(
        Func<RecordBatch> build, string message, Schema? streamSchema, bool useAsync)
    {
        using var batch = build();
        var managers = batch.Arrays.SelectMany(array => NativeManagers(array.Data)).Distinct().ToArray();
        var pointers = managers.Select(GetManagerPointer).ToArray();
        var stream = streamSchema is null ? FakeStream() : FakeStream(streamSchema);
#if DEBUG
        // A missed guard must fail the test, not send the fake stream pointer to native code.
        NativeArrowInterop.IngestCDataForTest = (IntPtr _, CArrowArray* array, CArrowSchema* schema, ref CResult result) =>
            throw new AssertionException("Invalid batch reached native ingest.");
        NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw new AssertionException("Invalid batch reached native ingest.");
#endif
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.GrpcCode, Is.Null);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain(message));
            Assert.That(pointers, Has.None.EqualTo(IntPtr.Zero));
            Assert.That(managers.Select(GetManagerPointer), Is.EqualTo(pointers));
        }
        finally
        {
#if DEBUG
            NativeArrowInterop.IngestCDataForTest = null;
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
#endif
            DisposeFakeStream(stream);
        }
    }

    private static IEnumerable<NativeMemoryManager> NativeManagers(ArrayData data) =>
        data.Buffers.Where(buffer => !buffer.IsEmpty).Select(BufferOwner).OfType<NativeMemoryManager>()
            .Concat((data.Children ?? []).SelectMany(NativeManagers))
            .Concat(data.Dictionary is null ? Enumerable.Empty<NativeMemoryManager>() : NativeManagers(data.Dictionary));

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ClaimedStream_RejectedBeforeExport(bool useAsync)
    {
        using var batch = MakeNativeBatch();
        var stream = FakeStream();
        var pointer = GetManagerPointer(batch);
        stream.ClaimRecreate();
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(GetManagerPointer(batch), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally
        {
            stream.ReleaseRecreate();
            DisposeFakeStream(stream);
        }
    }

    private static ArrowBuffer NativeBytes(params byte[] bytes) => new ArrowBuffer.Builder<byte>().AppendRange(bytes).Build();

    // Every supported shape, built with Apache.Arrow builders, must pass the pre-export checks.
    private static IEnumerable<TestCaseData> ValidShapes()
    {
        TestCaseData Shape(string name, Func<IArrowArray> build) =>
            new TestCaseData(build).SetName($"ValidateExportable_{name}_Passes");

        yield return Shape("Bool", () => new BooleanArray.Builder().Append(true).AppendNull().Append(false).Build());
        yield return Shape("Int8", () => new Int8Array.Builder().Append(1).AppendNull().Build());
        yield return Shape("Int16", () => new Int16Array.Builder().Append(1).Append(2).Build());
        yield return Shape("Int32", () => new Int32Array.Builder().Append(1).AppendNull().Build());
        yield return Shape("Int64", () => new Int64Array.Builder().Append(1).Append(2).Build());
        yield return Shape("Float", () => new FloatArray.Builder().Append(1.5f).AppendNull().Build());
        yield return Shape("Double", () => new DoubleArray.Builder().Append(1.5).Append(2.5).Build());
        yield return Shape("Decimal128", () => new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(1.23m).AppendNull().Build());
        yield return Shape("Timestamp", () =>
            new TimestampArray.Builder(TimeUnit.Microsecond, "UTC").Append(DateTimeOffset.UnixEpoch).AppendNull().Build());
        yield return Shape("FixedSizeBinary", () => new FixedSizeBinaryArray(
            new ArrayData(new FixedSizeBinaryType(2), 2, 0, 0, [ArrowBuffer.Empty, NativeBytes(1, 2, 3, 4)], [])));
        yield return Shape("Binary", () => new BinaryArray.Builder().Append(new byte[] { 1, 2 }).AppendNull().Build());
        yield return Shape("String", () => new StringArray.Builder().Append("a").AppendNull().Append("bc").Build());
        yield return Shape("LargeString", () => new LargeStringArray(new ArrayData(LargeStringType.Default, 2, 0, 0,
            [ArrowBuffer.Empty, new Int64Array.Builder().Append(0).Append(1).Append(3).Build().Data.Buffers[1],
                NativeBytes((byte)'a', (byte)'b', (byte)'c')], [])));
        yield return Shape("List", () =>
        {
            var builder = new ListArray.Builder(Int32Type.Default);
            var values = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            values.Append(1).Append(2);
            builder.AppendNull();
            builder.Append();
            values.Append(3);
            return builder.Build();
        });
        yield return Shape("Struct", () =>
        {
            var type = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
            IArrowArray[] children =
            [
                new Int32Array.Builder().Append(1).AppendNull().Build(),
                new StringArray.Builder().Append("x").Append("y").Build(),
            ];
            return new StructArray(type, 2, children, ArrowBuffer.Empty);
        });
        // Row 1 of the struct is null, so its non-nullable child may be null there.
        yield return Shape("NullChildUnderNullStruct", () => new StructArray(
            new StructType([new Field("a", Int32Type.Default, false)]), 2,
            [new Int32Array.Builder().Append(1).AppendNull().Build()], NativeBytes(0x01), nullCount: 1));
        // Row 0 of the list is null, so its non-nullable items 0 and 1 may be null. Item 1 read as
        // row 1 would be under a valid row.
        yield return Shape("NullItemsUnderNullFixedSizeList", () => new FixedSizeListArray(new ArrayData(
            new FixedSizeListType(new Field("item", Int32Type.Default, false), 2), 2, 1, 0, [NativeBytes(0x02)],
            [new Int32Array.Builder().AppendNull().AppendNull().Append(1).Append(2).Build().Data])));
        // Struct rows 1 and 2, where row 1 is null; 'a' is also null under the valid row 0, outside the slice.
        yield return Shape("SlicedStructNullChildUnderNullRow", () => new StructArray(
            new StructType([new Field("a", Int32Type.Default, false)]), 3,
            [new Int32Array.Builder().AppendNull().AppendNull().Append(3).Build()], NativeBytes(0x05), nullCount: 1).Slice(1, 2));
        yield return Shape("FixedSizeList", () =>
        {
            var builder = new FixedSizeListArray.Builder(Int32Type.Default, 2);
            var values = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            values.Append(1).Append(2);
            builder.Append();
            values.Append(3).Append(4);
            return builder.Build();
        });
        yield return Shape("Map", () =>
        {
            var builder = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default));
            var keys = (StringArray.Builder)builder.KeyBuilder;
            var values = (Int32Array.Builder)builder.ValueBuilder;
            builder.Append();
            keys.Append("a");
            values.Append(1);
            builder.Append();
            return builder.Build();
        });
        // 40 Int32 indices need 160 bytes, more than the 64-byte padding, so the check must size
        // the indices by the index width.
        yield return Shape("DictionaryInt32Indices", () => new DictionaryArray(
            new DictionaryType(Int32Type.Default, StringType.Default, false),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 40).Select(i => i % 3)).Build(),
            new StringArray.Builder().Append("a").Append("b").Append("c").Build()));
        // The null key 5 is outside the one-value dictionary, but a null key is never read.
        yield return Shape("DictionaryNullKeyOutOfRange", () => new DictionaryArray(new ArrayData(
            new DictionaryType(Int32Type.Default, StringType.Default, false), 2, 1, 0,
            [new ArrowBuffer.Builder<byte>().Append(0x01).Build(), new Int32Array.Builder().Append(0).Append(5).Build().Data.Buffers[1]],
            [], dictionary: new StringArray.Builder().Append("a").Build().Data)));
        // Keys 0 and 2 over three values, for every index type; the check reads each width and sign.
        foreach (var (name, keys) in new (string, Func<IArrowArray>)[]
        {
            ("Int8", () => new Int8Array.Builder().Append(0).Append(2).Build()),
            ("Int16", () => new Int16Array.Builder().Append(0).Append(2).Build()),
            ("Int32", () => new Int32Array.Builder().Append(0).Append(2).Build()),
            ("Int64", () => new Int64Array.Builder().Append(0).Append(2).Build()),
            ("UInt8", () => new UInt8Array.Builder().Append(0).Append(2).Build()),
            ("UInt16", () => new UInt16Array.Builder().Append(0).Append(2).Build()),
            ("UInt32", () => new UInt32Array.Builder().Append(0).Append(2).Build()),
            ("UInt64", () => new UInt64Array.Builder().Append(0).Append(2).Build()),
        })
        {
            yield return Shape($"Dictionary{name}Keys", () =>
                Dictionary(keys(), new StringArray.Builder().Append("a").Append("b").Append("c").Build()));
        }
        // Read as signed, key 200 would be -56 and fail.
        yield return Shape("DictionaryUInt8KeyAbove127", () =>
            Dictionary(new UInt8Array.Builder().Append(200).Build(), Int64Range(256)));
        // Dictionary values: struct row 1 is null, so its non-nullable child 'a' may be null there.
        yield return Shape("DictionaryOfStructNullChildUnderNullRow", () => Dictionary(
            new Int32Array.Builder().Append(0).Append(1).Build(),
            new StructArray(new StructType([new Field("a", Int32Type.Default, false)]), 2,
                [new Int32Array.Builder().Append(1).AppendNull().Build()], NativeBytes(0x01), nullCount: 1)));
        // Rows 1 and 2 of keys [5, 0, 5, 2]: key 0, then a null key 5. Row 0 is outside the slice.
        yield return Shape("SlicedDictionaryNullKey", () => new DictionaryArray(new ArrayData(
            new DictionaryType(Int32Type.Default, StringType.Default, false), 2, 1, 1,
            [NativeBytes(0x0A), new Int32Array.Builder().Append(5).Append(0).Append(5).Append(2).Build().Data.Buffers[1]],
            [], dictionary: new StringArray.Builder().Append("a").Append("b").Append("c").Build().Data)));
        yield return Shape("SlicedString", () =>
            new StringArray.Builder().Append("a").Append("bc").Append("def").Append("g").Build().Slice(1, 2));
        // Rows 1 to 3 start with a 2-byte, a 3-byte and a 1-byte character, at a nonzero first offset.
        yield return Shape("SlicedMultiByteString", () =>
            new StringArray.Builder().Append("a").Append("é").Append("日本").Append("x€").Build().Slice(1, 3));
        // Sliced parents read their children at rows other than the child's own first and last.
        yield return Shape("SlicedListOfStrings", () =>
        {
            var builder = new ListArray.Builder(StringType.Default);
            var values = (StringArray.Builder)builder.ValueBuilder;
            builder.Append();
            values.Append("a").Append("bc");
            builder.Append();
            values.Append("def");
            builder.Append();
            values.Append("g");
            return builder.Build().Slice(1, 1);
        });
        yield return Shape("SlicedFixedSizeListOfStrings", () =>
        {
            var builder = new FixedSizeListArray.Builder(StringType.Default, 1);
            var values = (StringArray.Builder)builder.ValueBuilder;
            builder.Append();
            values.Append("a");
            builder.Append();
            values.Append("bc");
            builder.Append();
            values.Append("def");
            return builder.Build().Slice(1, 1);
        });
        yield return Shape("SlicedStruct", () =>
        {
            var type = new StructType([new Field("s", StringType.Default, true)]);
            IArrowArray[] children = [new StringArray.Builder().Append("a").Append("bc").Append("def").Build()];
            return new StructArray(type, 3, children, ArrowBuffer.Empty).Slice(1, 1);
        });
    }

    [TestCaseSource(nameof(ValidShapes))]
    public void ValidateExportable_ValidShape_Passes(Func<IArrowArray> build)
    {
        var array = build();
        using var batch = new RecordBatch(SchemaOf(new Field("c", array.Data.DataType, true)), [array], array.Length);

        Assert.DoesNotThrow(() => ArrowCDataExport.ValidateExportable(batch, streamSchema: null));
    }

    [Test]
    public void ArrowStreamSchema_EqualSchemaFromOtherObject_Passes()
    {
        var copy = new Schema.Builder().Field(new Field("id", Int64Type.Default, nullable: false)).Build();
        using var batch = new RecordBatch(copy, [new Int64Array.Builder().Append(1).Build()], 1);

        Assert.DoesNotThrow(() => new ArrowStreamSchema(ArrowIpc.SerializeSchema(Schema)).Validate(batch));
    }

    private static Field ListField(string child, bool childNullable = true) =>
        new("tags", new ListType(new Field(child, Int32Type.Default, childNullable)), nullable: true);

    private static Field DictionaryField(bool ordered) =>
        new("code", new DictionaryType(Int32Type.Default, StringType.Default, ordered), nullable: true);

    private static Schema SchemaOf(Field field, Dictionary<string, string>? metadata = null)
    {
        var builder = new Schema.Builder().Field(field);
        if (metadata is not null)
        {
            foreach (var (key, value) in metadata) builder.Metadata(key, value);
        }
        return builder.Build();
    }

    // The check must agree with the core's schema equality: reject what it rejects, never more.
    private static IEnumerable<TestCaseData> SchemaComparisons()
    {
        yield return new TestCaseData(SchemaOf(ListField("item")), SchemaOf(ListField("element")), false)
            .SetName("FindMismatch_ListChildName_Rejected");
        yield return new TestCaseData(SchemaOf(ListField("item")), SchemaOf(ListField("item", childNullable: false)), false)
            .SetName("FindMismatch_ListChildNullability_Rejected");
        yield return new TestCaseData(
                SchemaOf(new Field("id", Int64Type.Default, true)),
                SchemaOf(new Field("id", Int64Type.Default, false)), false)
            .SetName("FindMismatch_Nullability_Rejected");
        yield return new TestCaseData(
                SchemaOf(new Field("id", Int64Type.Default, true, [new("k", "v")])),
                SchemaOf(new Field("id", Int64Type.Default, true, [new("k", "w")])), false)
            .SetName("FindMismatch_FieldMetadata_Rejected");
        yield return new TestCaseData(
                SchemaOf(new Field("id", Int64Type.Default, true), new() { ["k"] = "v" }),
                SchemaOf(new Field("id", Int64Type.Default, true)), false)
            .SetName("FindMismatch_SchemaMetadata_Rejected");
        yield return new TestCaseData(
                SchemaOf(new Field("ts", new TimestampType(TimeUnit.Microsecond, "UTC"), true)),
                SchemaOf(new Field("ts", new TimestampType(TimeUnit.Microsecond, "+00:00"), true)), false)
            .SetName("FindMismatch_TimestampZone_Rejected");
        yield return new TestCaseData(SchemaOf(DictionaryField(false)), SchemaOf(DictionaryField(true)), true)
            .SetName("FindMismatch_DictionaryOrdered_Ignored");
        yield return new TestCaseData(
                SchemaOf(new Field("id", Int64Type.Default, true, [])),
                SchemaOf(new Field("id", Int64Type.Default, true)), true)
            .SetName("FindMismatch_EmptyAndMissingMetadata_Equal");
    }

    [TestCaseSource(nameof(SchemaComparisons))]
    public void FindMismatch_FollowsCoreSchemaEquality(Schema expected, Schema actual, bool equal)
    {
        Assert.That(ArrowStreamSchema.FindMismatch(expected, actual) is null, Is.EqualTo(equal));
    }

    [Test]
    public void ArrowStreamSchema_UndecodableIpc_LeavesCheckToNativeIngest()
    {
        var otherSchema = new Schema.Builder().Field(new Field("other", Int64Type.Default, nullable: false)).Build();
        using var batch = new RecordBatch(otherSchema, [new Int64Array.Builder().Append(1).Build()], 1);

        Assert.DoesNotThrow(() => new ArrowStreamSchema(new byte[] { 1, 2, 3 }).Validate(batch));
    }

    [Test]
    public void IngestCDataBatchAsync_AlreadyCanceled_LeavesBatchUsable()
    {
        using var batch = MakeNativeBatch();
        var stream = FakeStream();
        var pointer = GetManagerPointer(batch);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        try
        {
            var task = stream.IngestCDataBatchAsync(batch, cancellation.Token);

            Assert.That(task.IsCanceled, Is.True);
            Assert.That(GetManagerPointer(batch), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [Test]
    public void ArrowCDataExport_ReleaseFromAnotherThread_FreesBuffers()
    {
        var batch = MakeNativeBatch();
        var manager = GetManager(batch);
        ReleaseTracker.Reset();
        using var export = ArrowCDataExport.Create(batch, streamSchema: null, out _);
        ReleaseTracker.Attach(export);
        var callerThread = Environment.CurrentManagedThreadId;

        Assert.DoesNotThrow(batch.Dispose);
        Assert.That(ReleaseTracker.ArrayCount, Is.Zero);

        Task.Factory.StartNew(export.Dispose, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)
            .GetAwaiter().GetResult();

        Assert.That(ReleaseTracker.ArrayCount, Is.EqualTo(1));
        Assert.That(ReleaseTracker.SchemaCount, Is.EqualTo(1));
        Assert.That(ReleaseTracker.ArrayThreadId, Is.Not.EqualTo(callerThread));
        Assert.That(ReleaseTracker.SchemaThreadId, Is.Not.EqualTo(callerThread));
        Assert.That(GetManagerPointer(manager), Is.EqualTo(IntPtr.Zero));
    }

    private static unsafe class ReleaseTracker
    {
        private static readonly int ArrayReleaseOffset = Marshal.OffsetOf<CArrowArray>("release").ToInt32();
        private static readonly int SchemaReleaseOffset = Marshal.OffsetOf<CArrowSchema>("release").ToInt32();
        private static delegate* unmanaged[Cdecl]<CArrowArray*, void> _arrayRelease;
        private static delegate* unmanaged[Cdecl]<CArrowSchema*, void> _schemaRelease;

        internal static int ArrayCount;
        internal static int SchemaCount;
        internal static int ArrayThreadId;
        internal static int SchemaThreadId;

        internal static void Reset()
        {
            _arrayRelease = null;
            _schemaRelease = null;
            ArrayCount = 0;
            SchemaCount = 0;
            ArrayThreadId = 0;
            SchemaThreadId = 0;
        }

        internal static void Attach(ArrowCDataExport export) => Attach(export.Array, export.Schema);

        internal static void Attach(CArrowArray* array, CArrowSchema* schema)
        {
            var arraySlot = (IntPtr*)((byte*)array + ArrayReleaseOffset);
            var schemaSlot = (IntPtr*)((byte*)schema + SchemaReleaseOffset);
            _arrayRelease = (delegate* unmanaged[Cdecl]<CArrowArray*, void>)(void*)*arraySlot;
            _schemaRelease = (delegate* unmanaged[Cdecl]<CArrowSchema*, void>)(void*)*schemaSlot;
            *arraySlot = (IntPtr)(delegate* unmanaged[Cdecl]<CArrowArray*, void>)&CountArrayRelease;
            *schemaSlot = (IntPtr)(delegate* unmanaged[Cdecl]<CArrowSchema*, void>)&CountSchemaRelease;
        }

        [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
        private static void CountArrayRelease(CArrowArray* array)
        {
            Interlocked.Increment(ref ArrayCount);
            Interlocked.Exchange(ref ArrayThreadId, Environment.CurrentManagedThreadId);
            _arrayRelease(array);
        }

        [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
        private static void CountSchemaRelease(CArrowSchema* schema)
        {
            Interlocked.Increment(ref SchemaCount);
            Interlocked.Exchange(ref SchemaThreadId, Environment.CurrentManagedThreadId);
            _schemaRelease(schema);
        }
    }
}
