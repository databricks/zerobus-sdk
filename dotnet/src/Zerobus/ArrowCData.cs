using System.Buffers;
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
    internal static bool CanExport(RecordBatch batch)
    {
        if (batch.Schema.FieldsList.Count != batch.ColumnCount || batch.Length < 0)
            throw new ArgumentException("Record batch does not match its schema.", nameof(batch));

        for (int i = 0; i < batch.ColumnCount; ++i)
        {
            var data = batch.Column(i).Data;
            if (data.Length != batch.Length)
                throw new ArgumentException("Record batch columns must have the same length.", nameof(batch));
            if (!CanExport(data, batch.Schema[i])) return false;
        }
        return true;
    }

    private static bool CanExport(ArrayData data, Field field)
    {
        if (field.Name.Contains('\0') || data.Dictionary is not null ||
            field.DataType.TypeId != data.DataType.TypeId || data.Offset < 0 || data.Length < 0)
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
