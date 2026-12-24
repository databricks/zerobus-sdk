using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Types;

namespace Databricks.Zerobus;

// Arrow 23 retains native allocation owners on export. Buffers supplied by the
// application can instead be backed by arbitrary MemoryManager implementations.
// In particular a throwing Pin() leaves a partially exported array that cannot
// safely be released. Use IPC for those buffers and for unfamiliar layouts.
internal static class ArrowCData
{
    // Apache Arrow's RecordBatch constructor permits column types to differ from
    // its declared schema. Both C Data and IPC describe the buffers with that schema.
    private static readonly ConditionalWeakTable<IArrowType, byte[]> EncodedTypes = new();

    internal static bool CanExport(RecordBatch batch)
    {
        if (batch.Schema.FieldsList.Count != batch.ColumnCount || batch.Length < 0)
            throw new ArgumentException("Record batch does not match its schema.", nameof(batch));

        bool canExport = true;
        for (int i = 0; i < batch.ColumnCount; ++i)
        {
            var data = batch.Column(i).Data;
            if (data.Length != batch.Length)
                throw new ArgumentException("Record batch columns must have the same length.", nameof(batch));
            var field = batch.Schema[i];
            ValidateType(data, field.DataType, field.Name);
            if (canExport) canExport = CanExport(data, field);
        }
        return canExport;
    }

    private static void ValidateType(ArrayData data, IArrowType expected, string fieldName)
    {
        if (!SameType(expected, data.DataType))
            throw new ArgumentException($"Column '{fieldName}' does not match its declared Arrow type.", "batch");

        if (expected is ExtensionType extension) expected = extension.StorageType;
        if (expected is NestedType nested)
        {
            if ((data.Children?.Length ?? 0) != nested.Fields.Count)
                throw new ArgumentException($"Column '{fieldName}' does not match its declared child fields.", "batch");
            for (int i = 0; i < nested.Fields.Count; i++)
            {
                var child = nested.Fields[i];
                ValidateType(data.Children![i], child.DataType, child.Name);
            }
        }
        if (expected is DictionaryType dictionary && data.Dictionary is not null)
            ValidateType(data.Dictionary, dictionary.ValueType, fieldName);
    }

    private static bool SameType(IArrowType expected, IArrowType actual)
    {
        if (ReferenceEquals(expected, actual)) return true;
        if (expected.TypeId != actual.TypeId) return false;
        return (expected, actual) switch
        {
            (Decimal32Type x, Decimal32Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal64Type x, Decimal64Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal128Type x, Decimal128Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal256Type x, Decimal256Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (TimestampType x, TimestampType y) => x.Unit == y.Unit && (x.Timezone ?? "") == (y.Timezone ?? ""),
            (TimeBasedType x, TimeBasedType y) => x.Unit == y.Unit,
            (IntervalType x, IntervalType y) => x.Unit == y.Unit,
            (DictionaryType x, DictionaryType y) => x.Ordered == y.Ordered &&
                SameType(x.IndexType, y.IndexType) && SameType(x.ValueType, y.ValueType),
            (NestedType x, NestedType y) => SameNestedType(x, y),
            (ExtensionType x, ExtensionType y) => x.Name == y.Name &&
                x.ExtensionMetadata == y.ExtensionMetadata && SameType(x.StorageType, y.StorageType),
            (FixedSizeBinaryType x, FixedSizeBinaryType y) => x.ByteWidth == y.ByteWidth,
            _ => EncodedTypes.GetValue(expected, EncodeType).AsSpan().SequenceEqual(EncodedTypes.GetValue(actual, EncodeType)),
        };
    }

    private static bool SameNestedType(NestedType x, NestedType y)
    {
        if (x.Fields.Count != y.Fields.Count ||
            (x is FixedSizeListType leftList && y is FixedSizeListType rightList && leftList.ListSize != rightList.ListSize) ||
            (x is MapType leftMap && y is MapType rightMap && leftMap.KeySorted != rightMap.KeySorted) ||
            (x is UnionType leftUnion && y is UnionType rightUnion &&
                (leftUnion.Mode != rightUnion.Mode || !leftUnion.TypeIds.AsSpan().SequenceEqual(rightUnion.TypeIds))))
            return false;

        for (int i = 0; i < x.Fields.Count; i++)
        {
            var left = x.Fields[i];
            var right = y.Fields[i];
            if (ReferenceEquals(left, right)) continue;
            if (left.Name != right.Name || left.IsNullable != right.IsNullable ||
                !SameType(left.DataType, right.DataType) || (left.Metadata?.Count ?? 0) != (right.Metadata?.Count ?? 0))
                return false;
            if (left.Metadata is not { Count: > 0 } metadata) continue;
            if (right.Metadata is not { } otherMetadata) return false;
            foreach (var pair in metadata)
                if (!otherMetadata.TryGetValue(pair.Key, out var value) || value != pair.Value) return false;
        }

        return true;
    }

    // Compare other distinct type objects by their public IPC representation.
    private static byte[] EncodeType(IArrowType type) =>
        ArrowIpc.SerializeSchema(new Schema([new Field("value", type, true)], null));

    private static bool CanExport(ArrayData data, Field field)
    {
        if (field.Name.Contains('\0') || data.Dictionary is not null ||
            data.Offset < 0 || data.Length < 0)
            return false;

        // The C Data interface carries pointers without buffer lengths. Check
        // the physical layout before passing them to the native importer.
        var buffers = data.Buffers;
        if (buffers is not { Length: > 0 }) return false;
        foreach (var buffer in buffers)
        {
            if (!buffer.IsEmpty &&
                (!MemoryMarshal.TryGetMemoryManager<byte, MemoryManager<byte>>(buffer.Memory, out var owner)
                    || owner.GetType().Assembly != typeof(ArrowBuffer).Assembly))
                return false;
        }

        int end = checked(data.Offset + data.Length);
        if ((!buffers[0].IsEmpty || data.NullCount > 0) && buffers[0].Length * 8L < end)
            return false;

        switch (field.DataType)
        {
            case FixedWidthType fixedWidth when data.DataType is FixedWidthType actual:
                return buffers.Length == 2 && fixedWidth.BitWidth == actual.BitWidth &&
                    fixedWidth.BitWidth > 0 && buffers[1].Length * 8L >= (long)end * fixedWidth.BitWidth;
            case StringType or BinaryType:
                return buffers.Length == 3 && ValidOffsets(data, end, buffers[2].Length);
            case ListType list when data.Children is [var child]:
                return buffers.Length == 2 && ValidOffsets(data, end, child.Length) &&
                    CanExport(child, list.ValueField);
            case StructType structure when data.Children?.Length == structure.Fields.Count:
                if (buffers.Length != 1) return false;
                for (int i = 0; i < data.Children.Length; i++)
                {
                    if (data.Children[i].Length < end || !CanExport(data.Children[i], structure.Fields[i]))
                        return false;
                }
                return true;
            default:
                return false;
        }
    }

    private static bool ValidOffsets(ArrayData data, int end, int limit)
    {
        var offsets = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
        if (end >= offsets.Length) return false;
        int previous = 0;
        for (int i = data.Offset; i <= end; i++)
        {
            if (offsets[i] < previous || offsets[i] > limit) return false;
            previous = offsets[i];
        }
        return true;
    }

    // Both sync and async FFI functions consume the array and schema contents
    // before returning, clearing their release callbacks even on native errors.
    internal static unsafe T Export<T>(IntPtr stream, RecordBatch batch, Func<IntPtr, IntPtr, IntPtr, T> ingest)
    {
        var schema = CArrowSchema.Create();
        try
        {
            CArrowSchemaExporter.ExportSchema(batch.Schema, schema);
            CArrowArray array = default;
            CArrowArrayExporter.ExportRecordBatch(batch, &array);
            try { return ingest(stream, (IntPtr)(&array), (IntPtr)schema); }
            finally { CArrowArray.CallReleaseFunc(&array); }
        }
        finally { CArrowSchema.Free(schema); }
    }
}
