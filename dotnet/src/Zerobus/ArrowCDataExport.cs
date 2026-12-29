using System.Buffers.Binary;
using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace Databricks.Zerobus;

/// <summary>
/// Owns C Data structs until the FFI consumes them or the call fails.
/// </summary>
internal sealed unsafe class ArrowCDataExport : IDisposable
{
    private static readonly Lazy<OwnershipFields> Fields = new(() => new OwnershipFields());

    private sealed class OwnershipFields
    {
        internal readonly FieldInfo BufferOwner = RequiredField(typeof(ArrowBuffer), "_memoryOwner");
        internal readonly FieldInfo ManagerOwner = RequiredField(typeof(NativeMemoryManager), "_owner");
        internal readonly FieldInfo ManagerPointer = RequiredField(typeof(NativeMemoryManager), "_ptr");
        internal readonly object ExclusiveOwner = RequiredField(typeof(NativeMemoryAllocator), "ExclusiveOwner").GetValue(null)!;
    }

    private CArrowArray* _array;
    private CArrowSchema* _schema;
    private int _disposed;

    private ArrowCDataExport(CArrowArray* array, CArrowSchema* schema)
    {
        _array = array;
        _schema = schema;
    }

    internal CArrowArray* Array => _array;
    internal CArrowSchema* Schema => _schema;

    /// <summary>
    /// Checks the batch before the exporter can move any allocation. First the checks the native
    /// ingest makes after it has taken the buffers: a batch with rows, and the stream schema. Then
    /// the column types (the native import reads each array with the exported schema's type, so a
    /// mismatch would be read wrong), then every data buffer's ownership and size. Arrow 18's
    /// TryAcquire rule is an exclusive NativeMemoryManager with a live pointer.
    /// </summary>
    /// <exception cref="ZerobusException">The batch has no rows, its schema differs from the stream schema, a column type or length differs from its schema or batch, or a buffer is not exclusively owned or is too short (InvalidArgument, non-retryable).</exception>
    internal static void ValidateExportable(RecordBatch batch, ArrowStreamSchema? streamSchema)
    {
        if (batch.Length == 0)
        {
            throw new ZerobusException("Cannot ingest an empty record batch (zero rows).",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);
        }
        if (batch.Length < 0)
            throw InvalidLayout("record batch", "length must be non-negative");
        streamSchema?.Validate(batch);
        ArrowIpc.ValidateBatchSchema(batch);
        var fields = Fields.Value;
        var owners = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var column = 0;
        foreach (var array in batch.Arrays)
        {
            if (array.Length != batch.Length)
                throw InvalidLayout($"column {column}", $"length {array.Length} differs from batch length {batch.Length}");
            ValidateArray(array.Data, $"column {column}", owners, fields, 0, array.Length);
            column++;
        }
    }

    internal static ArrowCDataExport Create(RecordBatch batch, ArrowStreamSchema? streamSchema, out bool exportStarted)
    {
        exportStarted = false;
        ValidateExportable(batch, streamSchema);
        CArrowArray* array = null;
        CArrowSchema* schema = null;
        try
        {
            schema = CArrowSchema.Create();
            array = CArrowArray.Create();
            CArrowSchemaExporter.ExportSchema(batch.Schema, schema);
            exportStarted = true;
            CArrowArrayExporter.ExportRecordBatch(batch, array);
            return new ArrowCDataExport(array, schema);
        }
        catch
        {
            try
            {
                if (array != null) CArrowArray.Free(array);
            }
            finally
            {
                if (schema != null) CArrowSchema.Free(schema);
            }
            throw;
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        var array = _array;
        _array = null;
        var schema = _schema;
        _schema = null;
        try
        {
            if (array != null) CArrowArray.Free(array);
        }
        finally
        {
            if (schema != null) CArrowSchema.Free(schema);
        }
    }

    // The parent reads this array at rows [rowStart, rowEnd), relative to data.Offset. A column reads
    // all its rows; a list reads its child at its own first..last offsets, so the child's offsets at
    // those rows must be valid even if the child's own first and last offsets are.
    private static void ValidateArray(
        ArrayData data, string path, HashSet<object> owners, OwnershipFields fields,
        long rowStart, long rowEnd, bool inDictionary = false)
    {
        for (var i = 0; i < data.Buffers.Length; i++)
        {
            var buffer = data.Buffers[i];
            if (buffer.IsEmpty)
                continue;

            var owner = fields.BufferOwner.GetValue(buffer);
            if (owner is not NativeMemoryManager manager ||
                !ReferenceEquals(fields.ManagerOwner.GetValue(manager), fields.ExclusiveOwner) ||
                (IntPtr)fields.ManagerPointer.GetValue(manager)! == IntPtr.Zero ||
                !owners.Add(manager))
            {
                throw new ZerobusException(
                    $"Arrow C Data export rejected {path} buffer {i}: it is not an exclusively owned, live native Arrow buffer. Build the batch with Apache.Arrow's default native allocator and do not share or reuse its buffers.",
                    isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);
            }
        }

        var (childStart, childEnd) = ValidateLayout(data, path, inDictionary, rowStart, rowEnd);

        if (data.Children is { } children)
        {
            for (var i = 0; i < children.Length; i++)
                ValidateArray(children[i], $"{path} child {i}", owners, fields, childStart, childEnd, inDictionary);
        }

        if (data.Dictionary is { } dictionary)
            ValidateArray(dictionary, $"{path} dictionary", owners, fields, 0, dictionary.Length, inDictionary: true);
    }

    // C Data carries no buffer sizes. Check each layout before the native importer derives sizes
    // from length and offset. Outside a dictionary, read only the offsets at the array's own first
    // and last rows and at the rows the parent reads, never scan rows on the ingest path. Dictionary
    // values are read by key at any row, so check every offset there. Returns the child rows that
    // this array reads, relative to the child's offset.
    private static (long Start, long End) ValidateLayout(
        ArrayData data, string path, bool inDictionary, long rowStart, long rowEnd)
    {
        if (data.Length < 0 || data.Offset < 0 || data.NullCount < -1 || data.NullCount > data.Length)
            throw InvalidLayout(path, "length, offset or null count is invalid");
        var end = (long)data.Offset + data.Length;
        if (data.DataType is NullType)
            return (0, 0);
        var offsetSize = data.DataType.TypeId switch
        {
            ArrowTypeId.LargeBinary or ArrowTypeId.LargeString or ArrowTypeId.LargeList => 8,
            ArrowTypeId.Binary or ArrowTypeId.String or ArrowTypeId.List or ArrowTypeId.Map => 4,
            _ => 0,
        };
        if (offsetSize == 0 && data.DataType is not (FixedWidthType or StructType or FixedSizeListType))
            throw InvalidLayout(path, $"type {data.DataType.Name} has no supported C Data size check; use IngestBatch instead");

        RequireBuffer(data, 0, 0, path, "validity bitmap");
        if (!data.Buffers[0].IsEmpty || data.NullCount > 0)
            RequireBuffer(data, 0, (end + 7) / 8, path, "validity bitmap");

        try
        {
            checked
            {
                switch (data.DataType)
                {
                    case FixedSizeBinaryType binary:
                        RequireBuffer(data, 1, end * binary.ByteWidth, path, "fixed-size binary values");
                        return (0, 0);
                    case FixedWidthType fixedWidth:
                        if (fixedWidth.BitWidth <= 0)
                            throw InvalidLayout(path, "value bit width must be positive");
                        RequireBuffer(data, 1, (end * fixedWidth.BitWidth + 7) / 8, path, "fixed-width values");
                        return (0, 0);
                    case StructType:
                        for (var i = 0; i < data.Children.Length; i++)
                            RequireChildLength(data, i, end, path);
                        return (data.Offset + rowStart, data.Offset + rowEnd);
                    case FixedSizeListType list:
                        if (list.ListSize < 0)
                            throw InvalidLayout(path, "fixed-size list size must be non-negative");
                        RequireChildLength(data, 0, end * list.ListSize, path);
                        return ((data.Offset + rowStart) * list.ListSize, (data.Offset + rowEnd) * list.ListSize);
                    default:
                        RequireBuffer(data, 1, (end + 1) * offsetSize, path, "offsets");
                        var offsets = data.Buffers[1].Span;
                        long first = ReadOffset(offsets, data.Offset, offsetSize);
                        long last = ReadOffset(offsets, end, offsetSize);
                        if (last < 0)
                            throw InvalidLayout($"{path} buffer 1", "last offset must be non-negative");
                        // The IPC encoder slices values from the first to the last offset.
                        if (first < 0 || first > last)
                            throw InvalidLayout($"{path} buffer 1", "first offset must be non-negative and not greater than the last offset");
                        if (inDictionary)
                            RequireNonDecreasingOffsets(offsets, data.Offset, end, offsetSize, path);
                        RequireValues(data, last, path);
                        if (rowStart == 0 && rowEnd == data.Length)
                            return (first, last);
                        // The parent reads only some rows, and the IPC encoder slices values at their offsets.
                        long readFirst = ReadOffset(offsets, data.Offset + rowStart, offsetSize);
                        long readLast = ReadOffset(offsets, data.Offset + rowEnd, offsetSize);
                        if (readFirst < 0 || readFirst > readLast)
                            throw InvalidLayout($"{path} buffer 1", $"offsets at rows {rowStart} and {rowEnd}, which the parent reads, must be non-negative and must not decrease");
                        RequireValues(data, readLast, path);
                        return (readFirst, readLast);
                }
            }
        }
        catch (OverflowException)
        {
            throw InvalidLayout(path, "required buffer size overflows a 64-bit length");
        }
    }

    private static void RequireValues(ArrayData data, long last, string path)
    {
        if (data.DataType.TypeId is ArrowTypeId.List or ArrowTypeId.LargeList or ArrowTypeId.Map)
            RequireChildLength(data, 0, last, path);
        else
            RequireBuffer(data, 2, last, path, "values for the last offset");
    }

    private static long ReadOffset(ReadOnlySpan<byte> offsets, long index, int offsetSize)
    {
        var bytes = offsets.Slice((int)(index * offsetSize));
        return offsetSize == 4
            ? BinaryPrimitives.ReadInt32LittleEndian(bytes)
            : BinaryPrimitives.ReadInt64LittleEndian(bytes);
    }

    // With the first and last offset checks, non-decreasing offsets keep every row inside the values.
    private static void RequireNonDecreasingOffsets(
        ReadOnlySpan<byte> offsets, long start, long end, int offsetSize, string path)
    {
        var previous = ReadOffset(offsets, start, offsetSize);
        for (var i = start + 1; i <= end; i++)
        {
            var current = ReadOffset(offsets, i, offsetSize);
            if (current < previous)
                throw InvalidLayout($"{path} buffer 1", $"dictionary offsets must not decrease; offset {i} is less than offset {i - 1}");
            previous = current;
        }
    }

    private static void RequireBuffer(ArrayData data, int index, long bytes, string path, string kind)
    {
        if (bytes < 0 || index >= data.Buffers.Length || data.Buffers[index].Length < bytes)
            throw InvalidLayout($"{path} buffer {index}", $"{kind} is missing or too short; requires at least {bytes} bytes");
    }

    private static void RequireChildLength(ArrayData data, int index, long length, string path)
    {
        if (length < 0 || data.Children[index].Length < length)
            throw InvalidLayout($"{path} child {index}", $"length is too short; requires at least {length} elements");
    }

    private static ZerobusException InvalidLayout(string path, string reason) =>
        new($"Arrow C Data export rejected {path}: {reason}.",
            isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);

    private static FieldInfo RequiredField(Type type, string name) =>
        type.GetField(name, BindingFlags.Instance | BindingFlags.Static | BindingFlags.NonPublic)
        ?? throw new NotSupportedException($"Apache.Arrow {typeof(ArrowBuffer).Assembly.GetName().Version} does not expose the buffer ownership state required for safe C Data export.");
}
