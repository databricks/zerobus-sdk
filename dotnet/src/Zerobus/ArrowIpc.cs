using System.Buffers;
using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;

namespace Databricks.Zerobus;

/// <summary>
/// Converts Apache.Arrow schemas and record batches to and from Arrow IPC streams.
/// </summary>
internal static class ArrowIpc
{
    /// <summary>Writes an IPC stream that holds only the schema.</summary>
    internal static byte[] SerializeSchema(Schema schema)
    {
        using var stream = new MemoryStream();
        try
        {
            // The writer emits the schema message with the end marker even when no batch is written.
            using var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true);
            writer.WriteStart();
            writer.WriteEnd();
        }
        catch (Exception e) when (IsWriterFailure(e))
        {
            throw WriterFailure("schema", e);
        }
        return stream.ToArray();
    }

    /// <summary>
    /// Writes an IPC stream with the schema and one batch into a fresh buffer that the caller owns.
    /// Only tests use it; the ingest paths use <see cref="SerializeBatchPooled"/>. Reads the bytes in
    /// place: <c>[0, Count)</c> of the returned segment.
    /// </summary>
    internal static ArraySegment<byte> SerializeBatch(RecordBatch batch)
    {
        ValidateBatchSchema(batch);
        using var stream = new MemoryStream(EstimateBatchBytes(batch));
        WriteBatch(stream, batch);
        // Reuse the internal buffer; ToArray() would copy the payload a second time.
        return new ArraySegment<byte>(stream.GetBuffer(), 0, (int)stream.Length);
    }

    // The caller returns the buffer once the native ingest call, sync or async, has decoded the bytes.
    internal static PooledBufferStream SerializeBatchPooled(RecordBatch batch, ArrayPool<byte>? pool = null)
    {
        ValidateBatchSchema(batch);
        var estimate = EstimateBatchBytes(batch);
        var stream = new PooledBufferStream(estimate == 0 ? 4096 : estimate, pool ?? ArrayPool<byte>.Shared);
        try
        {
            WriteBatch(stream, batch);
            return stream;
        }
        catch
        {
            // Do not reuse a buffer after a writer failure.
            stream.Abandon();
            stream.Dispose();
            throw;
        }
    }

    internal static void ValidateBatchSchema(RecordBatch batch)
    {
        var fields = batch.Schema.FieldsList;
        if (batch.ColumnCount != fields.Count)
        {
            throw InvalidBatch(
                $"Record batch has {batch.ColumnCount} columns, but its schema has {fields.Count} fields.");
        }

        for (var i = 0; i < fields.Count; i++)
        {
            var data = batch.Column(i).Data;
            var field = fields[i];
            if (!ArrowTypesEqual(data.DataType, field.DataType))
            {
                throw InvalidBatch(
                    $"Column {i} ('{field.Name}') has type {FormatDataType(data.DataType)}, " +
                    $"but the schema field has {FormatDataType(field.DataType)}.");
            }
            ValidateArrayChildren(data, field.DataType, i, field.Name);
        }
    }

    private static void ValidateArrayData(ArrayData? data, IArrowType expected, int column, string name)
    {
        if (data is null)
        {
            throw InvalidBatch($"Column {column} ('{name}') is missing nested data of type {FormatDataType(expected)}.");
        }
        if (!ArrowTypesEqual(data.DataType, expected))
        {
            throw InvalidBatch(
                $"Column {column} ('{name}') has nested data of type {FormatDataType(data.DataType)}, " +
                $"but the schema expects {FormatDataType(expected)}.");
        }
        ValidateArrayChildren(data, expected, column, name);
    }

    private static void ValidateArrayChildren(ArrayData data, IArrowType expected, int column, string name)
    {
        switch (expected)
        {
            case ListType list:
                ValidateSingleChild(data, list.ValueDataType, column, name);
                break;
            case LargeListType list:
                ValidateSingleChild(data, list.ValueDataType, column, name);
                break;
            case FixedSizeListType list:
                ValidateSingleChild(data, list.ValueDataType, column, name);
                break;
            case ListViewType list:
                ValidateSingleChild(data, list.ValueDataType, column, name);
                break;
            case MapType map:
                ValidateMapEntry(data, map, column, name);
                break;
            case StructType structure:
                ValidateChildFields(data, structure.Fields, column, name);
                break;
            case UnionType union:
                ValidateChildFields(data, union.Fields, column, name);
                break;
            case DictionaryType dictionary:
                if (data.Dictionary is null)
                {
                    throw InvalidBatch($"Column {column} ('{name}') is missing its dictionary data.");
                }
                ValidateArrayData(data.Dictionary, dictionary.ValueType, column, name);
                break;
        }
    }

    private static void ValidateSingleChild(ArrayData data, IArrowType expected, int column, string name)
    {
        ValidateChildCount(data, 1, column, name);
        ValidateArrayData(data.Children[0], expected, column, name);
    }

    // Map entry and entry-child names carry no meaning in Arrow, so compare the entry's key and
    // value types by role, not by name.
    private static void ValidateMapEntry(ArrayData data, MapType map, int column, string name)
    {
        ValidateChildCount(data, 1, column, name);
        var entries = data.Children[0];
        if (entries.DataType is not StructType entryType ||
            entryType.Fields.Count != 2 ||
            !ArrowTypesEqual(entryType.Fields[0].DataType, map.KeyField.DataType) ||
            !ArrowTypesEqual(entryType.Fields[1].DataType, map.ValueField.DataType))
        {
            throw InvalidBatch(
                $"Column {column} ('{name}') has nested data of type {FormatDataType(entries.DataType)}, " +
                $"but the schema expects {FormatDataType(map.KeyValueType)}.");
        }
        ValidateArrayChildren(entries, map.KeyValueType, column, name);
    }

    private static void ValidateChildFields(ArrayData data, IReadOnlyList<Field> fields, int column, string name)
    {
        ValidateChildCount(data, fields.Count, column, name);
        for (var i = 0; i < fields.Count; i++)
        {
            ValidateArrayData(data.Children[i], fields[i].DataType, column, name);
        }
    }

    private static void ValidateChildCount(ArrayData data, int expected, int column, string name)
    {
        var actual = data.Children?.Length ?? 0;
        if (actual != expected)
        {
            throw InvalidBatch(
                $"Column {column} ('{name}') has {actual} nested children, but the schema expects {expected}.");
        }
    }

    // Apache.Arrow 18 data types use reference equality. Compare every type parameter that affects
    // the IPC schema, including nested child types, before the writer pairs buffers with that schema.
    private static bool ArrowTypesEqual(IArrowType left, IArrowType right)
    {
        if (ReferenceEquals(left, right)) return true;
        if (left.TypeId != right.TypeId) return false;
        if (TryCompareScalarTypeParameters(left, right, out var equal)) return equal;
        return (left, right) switch
        {
            (TimestampType a, TimestampType b) => a.Unit == b.Unit &&
                string.Equals(a.Timezone, b.Timezone, StringComparison.Ordinal),
            (FixedSizeListType a, FixedSizeListType b) => a.ListSize == b.ListSize &&
                ArrowTypesEqual(a.ValueDataType, b.ValueDataType),
            (ListType a, ListType b) => ArrowTypesEqual(a.ValueDataType, b.ValueDataType),
            (LargeListType a, LargeListType b) => ArrowTypesEqual(a.ValueDataType, b.ValueDataType),
            (ListViewType a, ListViewType b) => ArrowTypesEqual(a.ValueDataType, b.ValueDataType),
            (MapType a, MapType b) => a.KeySorted == b.KeySorted &&
                ArrowTypesEqual(a.KeyField.DataType, b.KeyField.DataType) &&
                ArrowTypesEqual(a.ValueField.DataType, b.ValueField.DataType),
            (StructType a, StructType b) => FieldsMatch(a.Fields, b.Fields),
            (UnionType a, UnionType b) => a.Mode == b.Mode && a.TypeIds.AsSpan().SequenceEqual(b.TypeIds) &&
                FieldsMatch(a.Fields, b.Fields),
            (DictionaryType a, DictionaryType b) => a.Ordered == b.Ordered &&
                ArrowTypesEqual(a.IndexType, b.IndexType) && ArrowTypesEqual(a.ValueType, b.ValueType),
            _ => true,
        };
    }

    // Compares the type parameters that ArrowTypesEqual and ArrowStreamSchema share. Returns false
    // for any other type, which each caller compares in its own switch. Both types have the same TypeId.
    internal static bool TryCompareScalarTypeParameters(IArrowType left, IArrowType right, out bool equal)
    {
        bool? result = (left, right) switch
        {
            (Decimal32Type a, Decimal32Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal64Type a, Decimal64Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal128Type a, Decimal128Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal256Type a, Decimal256Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Time32Type a, Time32Type b) => a.Unit == b.Unit,
            (Time64Type a, Time64Type b) => a.Unit == b.Unit,
            (DurationType a, DurationType b) => a.Unit == b.Unit,
            (Date32Type a, Date32Type b) => a.Unit == b.Unit,
            (Date64Type a, Date64Type b) => a.Unit == b.Unit,
            (IntervalType a, IntervalType b) => a.Unit == b.Unit,
            (FixedSizeBinaryType a, FixedSizeBinaryType b) => a.ByteWidth == b.ByteWidth,
            _ => null,
        };
        equal = result ?? false;
        return result.HasValue;
    }

    private static bool FieldsMatch(IReadOnlyList<Field> left, IReadOnlyList<Field> right)
    {
        if (left.Count != right.Count) return false;
        for (var i = 0; i < left.Count; i++)
        {
            // A name-only mismatch would silently swap the children's values.
            if (!string.Equals(left[i].Name, right[i].Name, StringComparison.Ordinal)) return false;
            if (!ArrowTypesEqual(left[i].DataType, right[i].DataType)) return false;
        }
        return true;
    }

    private static string FormatDataType(IArrowType type) => type switch
    {
        Decimal32Type value => $"Decimal32({value.Precision}, {value.Scale})",
        Decimal64Type value => $"Decimal64({value.Precision}, {value.Scale})",
        Decimal128Type value => $"Decimal128({value.Precision}, {value.Scale})",
        Decimal256Type value => $"Decimal256({value.Precision}, {value.Scale})",
        TimestampType value => $"Timestamp({value.Unit}, {value.Timezone ?? "null"})",
        Time32Type value => $"Time32({value.Unit})",
        Time64Type value => $"Time64({value.Unit})",
        DurationType value => $"Duration({value.Unit})",
        Date32Type value => $"Date32({value.Unit})",
        Date64Type value => $"Date64({value.Unit})",
        IntervalType value => $"Interval({value.Unit})",
        FixedSizeBinaryType value => $"FixedSizeBinary({value.ByteWidth})",
        FixedSizeListType value => $"FixedSizeList({value.ListSize}, {FormatDataType(value.ValueDataType)})",
        ListType value => $"List<{FormatDataType(value.ValueDataType)}>",
        LargeListType value => $"LargeList<{FormatDataType(value.ValueDataType)}>",
        ListViewType value => $"ListView<{FormatDataType(value.ValueDataType)}>",
        MapType value => $"Map<{FormatDataType(value.KeyField.DataType)}, {FormatDataType(value.ValueField.DataType)}, keysSorted: {value.KeySorted}>",
        StructType value => $"Struct<{FormatFields(value.Fields)}>",
        UnionType value => $"Union({value.Mode}, [{string.Join(", ", value.TypeIds)}], {FormatFields(value.Fields)})",
        DictionaryType value => $"Dictionary<{FormatDataType(value.IndexType)}, {FormatDataType(value.ValueType)}, ordered: {value.Ordered}>",
        _ => type.Name,
    };

    private static string FormatFields(IReadOnlyList<Field> fields) =>
        string.Join(", ", fields.Select(field => $"{field.Name}: {FormatDataType(field.DataType)}"));

    private static ZerobusException InvalidBatch(string message) =>
        new ZerobusException(message, isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);

    private static void WriteBatch(Stream stream, RecordBatch batch)
    {
        try
        {
            using var writer = new ArrowStreamWriter(stream, batch.Schema, leaveOpen: true);
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        catch (Exception e) when (IsWriterFailure(e))
        {
            throw WriterFailure("record batch", e);
        }
    }

    // Pre-sizes the stream to the buffers' total size, so the writer does not regrow and copy the
    // payload. A slice shares its parent's buffers, so the sum can far exceed what the writer
    // writes. If any array may be a slice, or has a type not checked here, return 0 so the stream
    // grows instead.
    private static int EstimateBatchBytes(RecordBatch batch)
    {
        long total = HeaderSlackBytes;
        for (var i = 0; i < batch.ColumnCount; i++)
        {
            if (!TryAddBufferBytes(batch.Column(i).Data, ref total)) return 0;
        }
        return total > System.Array.MaxLength ? 0 : (int)total;
    }

    private const int HeaderSlackBytes = 1024;
    private const int PerNodeSlackBytes = 128;
    private const int BufferPaddingBytes = 8;

    private static bool TryAddBufferBytes(ArrayData data, ref long total)
    {
        if (data.Offset != 0 || !BuffersFitLength(data)) return false;
        total += PerNodeSlackBytes;
        foreach (var buffer in data.Buffers) total += buffer.Length + BufferPaddingBytes;
        if (data.Dictionary is not null && !TryAddBufferBytes(data.Dictionary, ref total)) return false;
        // Leaf arrays have no children, so Children can be null.
        if (data.Children is not null)
        {
            foreach (var child in data.Children)
            {
                if (!TryAddBufferBytes(child, ref total)) return false;
            }
        }
        return true;
    }

    // A slice from row 0 has offset 0 but keeps its parent's buffers. Its validity, value, offset
    // or child sizes are then larger than its row count needs.
    private static bool BuffersFitLength(ArrayData data)
    {
        var buffers = data.Buffers;
        var rows = (long)data.Length;
        if (buffers.Length > 0 && buffers[0].Length > Padded((rows + 7) / 8)) return false;
        var typeId = data.DataType.TypeId;
        var isBinary = typeId is ArrowTypeId.Binary or ArrowTypeId.String or ArrowTypeId.LargeBinary or ArrowTypeId.LargeString;
        var isList = typeId is ArrowTypeId.List or ArrowTypeId.Map or ArrowTypeId.LargeList;
        // 0 = the type has no offsets buffer.
        var offsetSize = typeId switch
        {
            ArrowTypeId.LargeBinary or ArrowTypeId.LargeString or ArrowTypeId.LargeList => 8,
            ArrowTypeId.Binary or ArrowTypeId.String or ArrowTypeId.List or ArrowTypeId.Map => 4,
            _ => 0,
        };
        long? sizedBuffer = data.DataType switch
        {
            FixedWidthType fixedWidth => (rows * fixedWidth.BitWidth + 7) / 8,
            StructType => null,
            FixedSizeListType => null,
            _ => typeId switch
            {
                ArrowTypeId.Null => null,
                _ when offsetSize > 0 => (rows + 1) * offsetSize,
                _ => -1,
            },
        };
        if (sizedBuffer == -1) return false;
        if (sizedBuffer is { } bytes && buffers.Length > 1 && buffers[1].Length > Padded(bytes)) return false;
        long childRows = -1;
        if (isBinary || isList)
        {
            if (buffers.Length < 2 || buffers[1].Length < (rows + 1) * offsetSize) return false;
            var offsets = buffers[1].Span;
            var lastOffset = (int)(rows * offsetSize);
            long first;
            long last;
            if (offsetSize == 4)
            {
                first = BinaryPrimitives.ReadInt32LittleEndian(offsets);
                last = BinaryPrimitives.ReadInt32LittleEndian(offsets.Slice(lastOffset));
            }
            else
            {
                first = BinaryPrimitives.ReadInt64LittleEndian(offsets);
                last = BinaryPrimitives.ReadInt64LittleEndian(offsets.Slice(lastOffset));
            }
            if (first != 0 || last < 0 || last > int.MaxValue) return false;
            if (isBinary && (buffers.Length < 3 || buffers[2].Length > Padded(last))) return false;
            if (isList)
            {
                if (data.Children is null || data.Children.Length != 1) return false;
                childRows = last;
            }
        }
        else
        {
            childRows = data.DataType switch
            {
                StructType => rows,
                FixedSizeListType list => rows * list.ListSize,
                _ => -1L,
            };
        }
        if (childRows < 0 || data.Children is null) return true;
        foreach (var child in data.Children)
        {
            if (child.Length != childRows) return false;
        }
        return true;
    }

    // Arrow pads buffers to 64 bytes; allow one more block.
    private static long Padded(long bytes) => (bytes + 63) / 64 * 64 + 64;

    // Writer failures become a non-retryable InvalidArgument. Null-argument, disposal, cancellation
    // and out-of-memory errors pass through unchanged.
    private static bool IsWriterFailure(Exception e) =>
        e is not (ArgumentNullException or ObjectDisposedException or OperationCanceledException or OutOfMemoryException);

    private static ZerobusException WriterFailure(string what, Exception e) =>
        new ZerobusException(
            $"The Arrow {what} could not be written as Arrow IPC: {e.Message}",
            isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null, e);

    /// <summary>Reads the first batch from an IPC stream. Returns null when it has none.</summary>
    internal static RecordBatch? DeserializeBatch(byte[] ipc)
    {
        using var reader = new ArrowStreamReader(ipc.AsMemory());
        return reader.ReadNextRecordBatch();
    }
}
