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

    private static object? GetBufferOwner(RecordBatch batch) =>
        typeof(ArrowBuffer).GetField("_memoryOwner", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(batch.Column(0).Data.Buffers[1]);

    private static NativeMemoryManager GetManager(RecordBatch batch) => (NativeMemoryManager)GetBufferOwner(batch)!;

    private static IntPtr GetManagerPointer(NativeMemoryManager manager) =>
        (IntPtr)typeof(NativeMemoryManager).GetField("_ptr", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;

    private static IntPtr GetManagerPointer(RecordBatch batch) => GetManagerPointer(GetManager(batch));

    private static NativeMemoryManager ManagerOf(ArrowBuffer buffer) =>
        (NativeMemoryManager)typeof(ArrowBuffer).GetField("_memoryOwner", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(buffer)!;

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

    [Test]
    public void IngestCDataBatch_ManagedBufferRejectedBeforeExport_BatchRemainsUsable()
    {
        using var batch = MakeManagedBatch();
        var stream = FakeStream();
        var owner = GetBufferOwner(batch);
        try
        {
            var error = Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("default native allocator"));
            Assert.That(GetBufferOwner(batch), Is.SameAs(owner));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_SharedNativeBufferRejectedBeforeExport_BatchRemainsUsable(bool useAsync)
    {
        var schema = new Schema.Builder()
            .Field(new Field("first", Int64Type.Default, nullable: false))
            .Field(new Field("second", Int64Type.Default, nullable: false))
            .Build();
        var first = new Int64Array.Builder().Append(17).Build();
        var second = new Int64Array(new ArrayData(Int64Type.Default, 1, 0, 0, first.Data.Buffers, []));
        using var batch = new RecordBatch(schema, [first, second], 1);
        var stream = FakeStream();
        var owner = GetManager(batch);
        var pointer = GetManagerPointer(owner);
        try
        {
            Assert.That(pointer, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(typeof(ArrowBuffer).GetField("_memoryOwner", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(batch.Column(1).Data.Buffers[1]), Is.SameAs(owner));
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("column 1 buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
            Assert.That(((Int64Array)batch.Column(1)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_DecimalScaleMismatch_RejectedBeforeExport(bool useAsync)
    {
        // The column is decimal(10, 0) under a decimal(10, 2) field: exporting it would read 42 as 0.42.
        var schema = new Schema.Builder().Field(new Field("amount", new Decimal128Type(10, 2), true)).Build();
        var amount = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(42m).Build();
        using var batch = new RecordBatch(schema, [amount], 1);
        var owner = ManagerOf(batch.Column(0).Data.Buffers[1]);
        var pointer = GetManagerPointer(owner);
        var stream = FakeStream();
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("Column 0 ('amount')"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Decimal128Array)batch.Column(0)).GetValue(0), Is.EqualTo(42m));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ManagedChildBuffer_RejectedBeforeExport(bool useAsync)
    {
        // The list's own offsets are native and the value child is managed. The walk reaches the
        // child after the parent buffers, so the parent offsets must stay unmoved.
        var listType = new ListType(Int64Type.Default);
        var schema = new Schema.Builder().Field(new Field("items", listType, true)).Build();
        var offsets = new Int32Array.Builder().Append(0).Append(1).Build();
        var managedChild = MakeManagedBatch().Column(0).Data;
        var listData = new ArrayData(listType, 1, 0, 0, [ArrowBuffer.Empty, offsets.Data.Buffers[1]], [managedChild]);
        using var batch = new RecordBatch(schema, [new ListArray(listData)], 1);
        var owner = ManagerOf(batch.Column(0).Data.Buffers[1]);
        var pointer = GetManagerPointer(owner);
        var stream = FakeStream();
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("column 0 child 0 buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((ListArray)batch.Column(0)).Values, Is.InstanceOf<Int64Array>());
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ManagedValidityBuffer_RejectedBeforeExport(bool useAsync)
    {
        // The values are native and the null bitmap is managed.
        var schema = new Schema.Builder().Field(new Field("id", Int64Type.Default, nullable: true)).Build();
        var values = new Int64Array.Builder().Append(17).Build();
        var validity = new ArrowBuffer((ReadOnlyMemory<byte>)new byte[] { 0x01 });
        var data = new ArrayData(Int64Type.Default, 1, 0, 0, [validity, values.Data.Buffers[1]], []);
        using var batch = new RecordBatch(schema, [new Int64Array(data)], 1);
        var owner = ManagerOf(batch.Column(0).Data.Buffers[1]);
        var pointer = GetManagerPointer(owner);
        var stream = FakeStream();
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("column 0 buffer 0"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_SharedDictionaryBuffer_RejectedBeforeExport(bool useAsync)
    {
        // Column 0 claims the buffer first; column 1's dictionary then reuses it.
        var dictionary = new Int64Array.Builder().Append(17).Build();
        var plain = new Int64Array(new ArrayData(Int64Type.Default, 1, 0, 0, dictionary.Data.Buffers, []));
        var dictionaryType = new DictionaryType(Int32Type.Default, Int64Type.Default, false);
        var indices = new Int32Array.Builder().Append(0).Build();
        var encoded = new ArrayData(dictionaryType, 1, 0, 0, indices.Data.Buffers, [], dictionary: dictionary.Data);
        var schema = new Schema.Builder()
            .Field(new Field("plain", Int64Type.Default, nullable: false))
            .Field(new Field("code", dictionaryType, nullable: false))
            .Build();
        using var batch = new RecordBatch(schema, [plain, new DictionaryArray(encoded)], 1);
        var owner = ManagerOf(dictionary.Data.Buffers[1]);
        var pointer = GetManagerPointer(owner);
        var stream = FakeStream();
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("column 1 dictionary buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(plain.GetValue(0), Is.EqualTo(17L));
            Assert.That(dictionary.GetValue(0), Is.EqualTo(17L));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_StreamSchemaMismatch_RejectedBeforeExport(bool useAsync)
    {
        // The batch is valid on its own, so only the stream schema check can reject it before export.
        var batchSchema = new Schema.Builder().Field(new Field("other", Int64Type.Default, nullable: false)).Build();
        using var batch = new RecordBatch(batchSchema, [new Int64Array.Builder().Append(17).Build()], 1);
        var pointer = GetManagerPointer(batch);
        var stream = FakeStream(Schema);
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("does not match the stream schema"));
            Assert.That(GetManagerPointer(batch), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_EmptyBatch_RejectedBeforeExport(bool useAsync)
    {
        // A zero-row column still allocates a native buffer, so a move would show in its pointer.
        var values = new Int64Array.Builder().Reserve(4).Build();
        using var batch = new RecordBatch(Schema, [values], 0);
        var buffers = batch.Column(0).Data.Buffers.Where(buffer => !buffer.IsEmpty).ToArray();
        var pointers = buffers.Select(buffer => GetManagerPointer(ManagerOf(buffer))).ToArray();
        var stream = FakeStream(Schema);
        try
        {
            var error = useAsync
                ? Assert.ThrowsAsync<ZerobusException>(() => stream.IngestCDataBatchAsync(batch))
                : Assert.Throws<ZerobusException>(() => stream.IngestCDataBatch(batch));

            Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.IsRetryable, Is.False);
            Assert.That(error.Data[ZerobusArrowStream.CDataBatchUsableKey], Is.True);
            Assert.That(error.Message, Does.Contain("empty record batch"));
            Assert.That(buffers.Select(buffer => GetManagerPointer(ManagerOf(buffer))), Is.EqualTo(pointers));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ColumnLengthMismatch_RejectedBeforeExport(bool useAsync)
    {
        using var batch = new RecordBatch(Schema, [new Int64Array.Builder().Append(17).Build()], 2);

        AssertSizeRejected(batch, "column 0", useAsync);
        Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ShortValidityBitmap_RejectedBeforeExport(bool useAsync)
    {
        var bitmap = new ArrowBuffer.Builder<byte>().Append(0xff).Build();
        var length = bitmap.Length * 8; // Builders pad native buffers to 64 bytes.
        var values = new Int64Array.Builder().AppendRange(Enumerable.Repeat(17L, length + 1)).Build();
        var data = new ArrayData(Int64Type.Default, length, 0, 1, [bitmap, values.Data.Buffers[1]], []);
        using var batch = new RecordBatch(Schema, [new Int64Array(data)], length);

        AssertSizeRejected(batch, "column 0 buffer 0", useAsync);
        Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_MissingValidityBitmap_RejectedBeforeExport(bool useAsync)
    {
        var values = new Int64Array.Builder().Append(17).Build();
        var data = new ArrayData(Int64Type.Default, 1, 1, 0, values.Data.Buffers, []);
        using var batch = new RecordBatch(Schema, [new Int64Array(data)], 1);

        AssertSizeRejected(batch, "column 0 buffer 0", useAsync);
        Assert.That(((Int64Array)batch.Column(0)).Values[0], Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ShortFixedWidthValues_RejectedBeforeExport(bool useAsync)
    {
        var one = new Int64Array.Builder().Append(17).Build();
        var data = new ArrayData(Int64Type.Default, 100, 0, 0, one.Data.Buffers, []);
        using var batch = new RecordBatch(Schema, [new Int64Array(data)], 100);

        AssertSizeRejected(batch, "column 0 buffer 1", useAsync);
        Assert.That(MemoryMarshal.Read<long>(batch.Column(0).Data.Buffers[1].Span), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ShortOffsets_RejectedBeforeExport(bool useAsync)
    {
        var text = new StringArray.Builder().Append("a").Build();
        var offset = text.Data.Buffers[1].Length / sizeof(int) - 1;
        var data = new ArrayData(StringType.Default, 1, 0, offset, text.Data.Buffers, []);
        var schema = SchemaOf(new Field("text", StringType.Default, true));
        using var batch = new RecordBatch(schema, [new StringArray(data)], 1);

        AssertSizeRejected(batch, "column 0 buffer 1", useAsync);
        Assert.That(batch.Column(0).Data.Buffers[2].Span[0], Is.EqualTo((byte)'a'));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_LastOffsetBeyondValues_RejectedBeforeExport(bool useAsync)
    {
        var text = new StringArray.Builder().Append("a").Build();
        var offsets = new Int64Array.Builder().Append(0).Append(text.Data.Buffers[2].Length + 1).Build();
        var data = new ArrayData(LargeStringType.Default, 1, 0, 0,
            [ArrowBuffer.Empty, offsets.Data.Buffers[1], text.Data.Buffers[2]], []);
        var schema = SchemaOf(new Field("text", LargeStringType.Default, true));
        using var batch = new RecordBatch(schema, [new LargeStringArray(data)], 1);

        AssertSizeRejected(batch, "column 0 buffer 2", useAsync);
        Assert.That(batch.Column(0).Data.Buffers[2].Span[0], Is.EqualTo((byte)'a'));
    }

    [TestCase(false, 5)]
    [TestCase(true, 5)]
    [TestCase(false, -1)]
    [TestCase(true, -1)]
    public void IngestCDataBatch_SlicedFirstOffsetOutOfRange_RejectedBeforeExport(bool useAsync, int first)
    {
        // The array starts at row 1, so its first offset is offsets[1] and its last is offsets[2].
        var text = new StringArray.Builder().Append("ab").Build();
        var offsets = new Int32Array.Builder().Append(0).Append(first).Append(2).Build();
        var data = new ArrayData(StringType.Default, 1, 0, 1,
            [ArrowBuffer.Empty, offsets.Data.Buffers[1], text.Data.Buffers[2]], []);
        var schema = SchemaOf(new Field("text", StringType.Default, true));
        using var batch = new RecordBatch(schema, [new StringArray(data)], 1);

        AssertSizeRejected(batch, "column 0 buffer 1", useAsync);
        Assert.That(batch.Column(0).Data.Buffers[2].Span[0], Is.EqualTo((byte)'a'));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_DecreasingDictionaryOffset_RejectedBeforeExport(bool useAsync)
    {
        // The first and last offsets (0 and 3) are valid; key 1 would read values from 3 to 1.
        var text = new StringArray.Builder().Append("abc").Build();
        var offsets = new Int32Array.Builder().Append(0).Append(3).Append(1).Append(3).Build();
        var values = new ArrayData(StringType.Default, 3, 0, 0,
            [ArrowBuffer.Empty, offsets.Data.Buffers[1], text.Data.Buffers[2]], []);
        var dictionaryType = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var indices = new Int32Array.Builder().Append(1).Build();
        var encoded = new ArrayData(dictionaryType, 1, 0, 0, indices.Data.Buffers, [], dictionary: values);
        using var batch = new RecordBatch(SchemaOf(new Field("code", dictionaryType, true)), [new DictionaryArray(encoded)], 1);

        AssertSizeRejected(batch, "column 0 dictionary buffer 1", useAsync);
        Assert.That(text.Data.Buffers[2].Span[0], Is.EqualTo((byte)'a'));
    }

    [TestCase(false, "List")]
    [TestCase(true, "List")]
    [TestCase(false, "FixedSizeList")]
    [TestCase(true, "FixedSizeList")]
    [TestCase(false, "Struct")]
    [TestCase(true, "Struct")]
    public void IngestCDataBatch_DecreasingOffsetsAtParentRows_RejectedBeforeExport(bool useAsync, string parent)
    {
        // The child's own first and last offsets (0 and 5) are valid, but the parent reads child
        // row 1 only, whose offsets are 5 and 3.
        var text = new StringArray.Builder().Append("abcde").Build();
        var childOffsets = new Int32Array.Builder().Append(0).Append(5).Append(3).Append(5).Build();
        var child = new ArrayData(StringType.Default, 3, 0, 0,
            [ArrowBuffer.Empty, childOffsets.Data.Buffers[1], text.Data.Buffers[2]], []);
        var validity = new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Build();
        IArrowType type;
        ArrayData data;
        switch (parent)
        {
            case "List":
                type = new ListType(StringType.Default);
                var offsets = new Int32Array.Builder().Append(1).Append(2).Build();
                data = new ArrayData(type, 1, 0, 0, [ArrowBuffer.Empty, offsets.Data.Buffers[1]], [child]);
                break;
            case "FixedSizeList":
                type = new FixedSizeListType(StringType.Default, 1);
                data = new ArrayData(type, 1, 0, 1, [validity], [child]);
                break;
            default:
                type = new StructType([new Field("s", StringType.Default, true)]);
                data = new ArrayData(type, 1, 0, 1, [validity], [child]);
                break;
        }
        using var batch = new RecordBatch(SchemaOf(new Field("c", type, true)), [ArrowArrayFactory.BuildArray(data)], 1);

        AssertSizeRejected(batch, "column 0 child 0 buffer 1", useAsync, ManagerOf(childOffsets.Data.Buffers[1]));
        Assert.That(text.Data.Buffers[2].Span[0], Is.EqualTo((byte)'a'));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_ListChildShorterThanLastOffset_RejectedBeforeExport(bool useAsync)
    {
        var listType = new ListType(Int64Type.Default);
        var child = new Int64Array.Builder().Append(17).Build();
        var offsets = new Int32Array.Builder().Append(0).Append(2).Build();
        var data = new ArrayData(listType, 1, 0, 0,
            [ArrowBuffer.Empty, offsets.Data.Buffers[1]], [child.Data]);
        var schema = SchemaOf(new Field("items", listType, true));
        using var batch = new RecordBatch(schema, [new ListArray(data)], 1);

        AssertSizeRejected(batch, "column 0 child 0", useAsync);
        Assert.That(((Int64Array)((ListArray)batch.Column(0)).Values).GetValue(0), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_OffsetPlusLengthBeyondInt32_RejectedBeforeExport(bool useAsync)
    {
        var one = new Int64Array.Builder().Append(17).Build();
        var data = new ArrayData(Int64Type.Default, 2, 0, int.MaxValue, one.Data.Buffers, []);
        using var batch = new RecordBatch(Schema, [new Int64Array(data)], 2);

        AssertSizeRejected(batch, "column 0 buffer 1", useAsync);
        Assert.That(MemoryMarshal.Read<long>(batch.Column(0).Data.Buffers[1].Span), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_NegativeOffset_RejectedBeforeExport(bool useAsync)
    {
        var one = new Int64Array.Builder().Append(17).Build();
        var data = new ArrayData(Int64Type.Default, 1, 0, -1, one.Data.Buffers, []);
        using var batch = new RecordBatch(Schema, [new Int64Array(data)], 1);

        AssertSizeRejected(batch, "column 0", useAsync);
        Assert.That(MemoryMarshal.Read<long>(batch.Column(0).Data.Buffers[1].Span), Is.EqualTo(17));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void IngestCDataBatch_UnsupportedSizeCheck_RejectedBeforeExport(bool useAsync)
    {
        var listType = new ListViewType(Int64Type.Default);
        var child = new Int64Array.Builder().Append(17).Build();
        var offsets = new Int32Array.Builder().Append(0).Build();
        var sizes = new Int32Array.Builder().Append(1).Build();
        var data = new ArrayData(listType, 1, 0, 0,
            [ArrowBuffer.Empty, offsets.Data.Buffers[1], sizes.Data.Buffers[1]], [child.Data]);
        using var batch = new RecordBatch(SchemaOf(new Field("items", listType, true)), [new ListViewArray(data)], 1);

        AssertSizeRejected(batch, "column 0", useAsync);
        Assert.That(((Int64Array)((ListViewArray)batch.Column(0)).Values).GetValue(0), Is.EqualTo(17));
    }

    private static unsafe void AssertSizeRejected(
        RecordBatch batch, string path, bool useAsync, NativeMemoryManager? manager = null)
    {
        var stream = FakeStream();
        manager ??= GetManager(batch);
        var pointer = GetManagerPointer(manager);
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
            Assert.That(error.Message, Does.Contain(path));
            Assert.That(GetManagerPointer(manager), Is.EqualTo(pointer));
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
        yield return Shape("SlicedString", () =>
            new StringArray.Builder().Append("a").Append("bc").Append("def").Append("g").Build().Slice(1, 2));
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
