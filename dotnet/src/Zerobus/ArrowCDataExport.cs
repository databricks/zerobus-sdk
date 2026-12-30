using System.Buffers.Binary;
using System.Reflection;
using System.Text.Unicode;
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
    /// mismatch would be read wrong), then every data buffer's ownership and size, then nulls in
    /// non-nullable fields. Arrow 18's TryAcquire rule is an exclusive NativeMemoryManager with a
    /// live pointer.
    /// </summary>
    /// <exception cref="ZerobusException">The batch has no rows, its schema differs from the stream schema, a column type or length differs from its schema or batch, a buffer is not exclusively owned or is too short, or a non-nullable field has a null (InvalidArgument, non-retryable).</exception>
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
            ValidateArray(array.Data, $"column {column}", owners, fields);
            RequireNonNullable(array.Data, batch.Schema.FieldsList[column], 0, array.Length, null, 1, $"column {column}");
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

    private static void ValidateArray(ArrayData data, string path, HashSet<object> owners, OwnershipFields fields)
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

        ValidateLayout(data, path);

        if (data.Children is { } children)
        {
            for (var i = 0; i < children.Length; i++)
                ValidateArray(children[i], $"{path} child {i}", owners, fields);
        }

        if (data.Dictionary is { } dictionary)
            ValidateArray(dictionary, $"{path} dictionary", owners, fields);
    }

    // C Data carries no buffer sizes. Check each layout before the native importer derives sizes
    // from length and offset. The IPC encoder can split a batch at any row and a dictionary key can
    // read any value, so check every offset, every valid key and the UTF-8 of string values: one
    // pass per buffer, which costs less than the encoder's own copy of the values.
    private static void ValidateLayout(ArrayData data, string path)
    {
        if (data.Length < 0 || data.Offset < 0 || data.NullCount < -1 || data.NullCount > data.Length)
            throw InvalidLayout(path, "length, offset or null count is invalid");
        var end = (long)data.Offset + data.Length;
        if (data.DataType is NullType)
            return;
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
                        return;
                    case DictionaryType dictionaryType:
                        RequireDictionaryKeys(data, dictionaryType, end, path);
                        return;
                    case FixedWidthType fixedWidth:
                        if (fixedWidth.BitWidth <= 0)
                            throw InvalidLayout(path, "value bit width must be positive");
                        RequireBuffer(data, 1, (end * fixedWidth.BitWidth + 7) / 8, path, "fixed-width values");
                        return;
                    case StructType:
                        for (var i = 0; i < data.Children.Length; i++)
                            RequireChildLength(data, i, end, path);
                        return;
                    case FixedSizeListType list:
                        if (list.ListSize < 0)
                            throw InvalidLayout(path, "fixed-size list size must be non-negative");
                        RequireChildLength(data, 0, end * list.ListSize, path);
                        return;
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
                        RequireValues(data, last, path);
                        var text = data.DataType.TypeId is ArrowTypeId.String or ArrowTypeId.LargeString
                            ? data.Buffers[2].Span.Slice(0, (int)last)
                            : default;
                        RequireNonDecreasingOffsets(offsets, data.Offset, end, offsetSize, text, path);
                        if (!text.IsEmpty && !Utf8.IsValid(text.Slice((int)first)))
                            throw InvalidLayout($"{path} buffer 2", "string values are not valid UTF-8");
                        return;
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
    // For a string, text holds the values up to the last offset, and no offset may point at a UTF-8
    // continuation byte (0b10xxxxxx), or a row would start inside a character.
    private static void RequireNonDecreasingOffsets(
        ReadOnlySpan<byte> offsets, long start, long end, int offsetSize, ReadOnlySpan<byte> text, string path)
    {
        var previous = ReadOffset(offsets, start, offsetSize);
        RequireCharacterStart(text, previous, start, path);
        for (var i = start + 1; i <= end; i++)
        {
            var current = ReadOffset(offsets, i, offsetSize);
            if (current < previous)
                throw InvalidLayout($"{path} buffer 1", $"offsets must not decrease; offset {i} is less than offset {i - 1}");
            RequireCharacterStart(text, current, i, path);
            previous = current;
        }
    }

    private static void RequireCharacterStart(ReadOnlySpan<byte> text, long offset, long index, string path)
    {
        if (offset < text.Length && (text[(int)offset] & 0xC0) == 0x80)
            throw InvalidLayout($"{path} buffer 1", $"offset {index} points inside a UTF-8 character");
    }

    // Each valid key must index the dictionary; a null key is never read.
    private static void RequireDictionaryKeys(ArrayData data, DictionaryType type, long end, string path)
    {
        if (type.IndexType is not IntegerType index || index.BitWidth is not (8 or 16 or 32 or 64))
            throw InvalidLayout(path, $"dictionary index type {type.IndexType.Name} is not supported");
        var width = index.BitWidth / 8;
        RequireBuffer(data, 1, end * width, path, "dictionary indices");
        if (data.Dictionary is null)
            throw InvalidLayout(path, "dictionary values are missing");
        long count = data.Dictionary.Length;
        var keys = data.Buffers[1].Span;
        var signed = index.IsSigned;
        var validity = Validity(data);
        for (var i = (long)data.Offset; i < end; i++)
        {
            if (!validity.IsEmpty && !IsSet(validity, i))
                continue;
            var bytes = keys.Slice((int)(i * width), width);
            var key = (width, signed) switch
            {
                (1, true) => (sbyte)bytes[0],
                (1, false) => bytes[0],
                (2, true) => BinaryPrimitives.ReadInt16LittleEndian(bytes),
                (2, false) => BinaryPrimitives.ReadUInt16LittleEndian(bytes),
                (4, true) => BinaryPrimitives.ReadInt32LittleEndian(bytes),
                (4, false) => BinaryPrimitives.ReadUInt32LittleEndian(bytes),
                (8, true) => BinaryPrimitives.ReadInt64LittleEndian(bytes),
                // A key above long.MaxValue reads as negative and fails the range check.
                _ => (long)BinaryPrimitives.ReadUInt64LittleEndian(bytes),
            };
            if (key < 0 || key >= count)
                throw InvalidLayout($"{path} buffer 1", $"dictionary key {key} at row {i - data.Offset} is outside the dictionary of {count} values");
        }
    }

    // The native import rejects a null in a non-nullable column only after export, and does not
    // check children. As the IPC reader of IngestBatch does, a struct or fixed-size list child may
    // be null only under a null parent row; list and map items are checked over the rows the
    // offsets select. The values of a nested dictionary are checked in full, as the IPC reader
    // does. Rows [start, end) exclude data.Offset; row / rowsPerParent is the parent's physical row.
    private static void RequireNonNullable(
        ArrayData data, Field field, long start, long end, ArrayData? parent, long rowsPerParent, string path)
    {
        if (!field.IsNullable && data.NullCount != 0 && !data.Buffers[0].IsEmpty)
        {
            var validity = data.Buffers[0].Span;
            var parentValidity = parent is null ? default : Validity(parent);
            for (var row = start; row < end; row++)
            {
                if (!IsSet(validity, data.Offset + row) && (parentValidity.IsEmpty || IsSet(parentValidity, row / rowsPerParent)))
                    throw InvalidLayout(path, $"non-nullable field '{field.Name}' has a null at index {row}");
            }
        }
        if (field.DataType is DictionaryType { ValueType: NestedType } dictionary)
        {
            RequireNonNullable(data.Dictionary!, new Field(field.Name, dictionary.ValueType, nullable: true),
                0, data.Dictionary!.Length, null, 1, $"{path} dictionary");
            return;
        }
        // Child nullability comes from the schema the export sends; the array's own type may differ.
        if (field.DataType is not NestedType nested)
            return;
        long first = data.Offset + start, last = data.Offset + end;
        switch (nested)
        {
            case StructType:
                for (var i = 0; i < data.Children.Length; i++)
                    RequireNonNullable(data.Children[i], nested.Fields[i], first, last, data, 1, $"{path} child {i}");
                return;
            case FixedSizeListType list:
                RequireNonNullable(data.Children[0], nested.Fields[0], first * list.ListSize, last * list.ListSize,
                    data, list.ListSize, $"{path} child 0");
                return;
            default:
                var size = nested.TypeId == ArrowTypeId.LargeList ? 8 : 4;
                var offsets = data.Buffers[1].Span;
                RequireNonNullable(data.Children[0], nested.Fields[0], ReadOffset(offsets, first, size),
                    ReadOffset(offsets, last, size), null, 1, $"{path} child 0");
                return;
        }
    }

    // Empty when every row is valid.
    private static ReadOnlySpan<byte> Validity(ArrayData data) =>
        data.NullCount == 0 || data.Buffers[0].IsEmpty ? default : data.Buffers[0].Span;

    private static bool IsSet(ReadOnlySpan<byte> bitmap, long index) =>
        (bitmap[(int)(index >> 3)] & (1 << (int)(index & 7))) != 0;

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
