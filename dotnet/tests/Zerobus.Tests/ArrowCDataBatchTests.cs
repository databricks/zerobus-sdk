using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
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

    [Test]
    public void IngestCDataBatchAsync_ScheduleThrows_ReleasesCStructsOnce()
    {
        var batch = MakeNativeBatch();
        var manager = GetManager(batch);
        var stream = FakeStream();
        ReleaseTracker.Reset();
        NativeArrowInterop.BeforeCDataAsyncScheduleForTest = ReleaseTracker.Attach;
        NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw new InvalidOperationException("schedule failed");

        try
        {
            var error = Assert.ThrowsAsync<InvalidOperationException>(
                async () => await stream.IngestCDataBatchAsync(batch).WaitAsync(TimeSpan.FromSeconds(10)));

            Assert.That(error!.Message, Is.EqualTo("schedule failed"));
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
            Assert.That(error.Message, Does.Contain("default native allocator"));
            Assert.That(GetBufferOwner(batch), Is.SameAs(owner));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_SharedNativeBufferRejectedBeforeExport_BatchRemainsUsable(bool useAsync)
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
            Assert.That(error.Message, Does.Contain("column 1 buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
            Assert.That(((Int64Array)batch.Column(1)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_DecimalScaleMismatch_RejectedBeforeExport(bool useAsync)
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
            Assert.That(error.Message, Does.Contain("Column 0 ('amount')"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Decimal128Array)batch.Column(0)).GetValue(0), Is.EqualTo(42m));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_ManagedChildBuffer_RejectedBeforeExport(bool useAsync)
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
            Assert.That(error.Message, Does.Contain("column 0 child 0 buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((ListArray)batch.Column(0)).Values, Is.InstanceOf<Int64Array>());
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_ManagedValidityBuffer_RejectedBeforeExport(bool useAsync)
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
            Assert.That(error.Message, Does.Contain("column 0 buffer 0"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(((Int64Array)batch.Column(0)).GetValue(0), Is.EqualTo(17));
        }
        finally { DisposeFakeStream(stream); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCDataBatch_SharedDictionaryBuffer_RejectedBeforeExport(bool useAsync)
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
            Assert.That(error.Message, Does.Contain("column 1 dictionary buffer 1"));
            Assert.That(GetManagerPointer(owner), Is.EqualTo(pointer));
            Assert.That(plain.GetValue(0), Is.EqualTo(17L));
            Assert.That(dictionary.GetValue(0), Is.EqualTo(17L));
        }
        finally { DisposeFakeStream(stream); }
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
        using var export = ArrowCDataExport.Create(batch);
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
