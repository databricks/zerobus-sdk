using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;

namespace Databricks.Zerobus;

/// <summary>
/// The schema an Arrow stream was created with, for the C Data pre-export check. The native ingest
/// rejects a batch whose schema differs from the stream schema only after it has taken the buffers,
/// so the C Data path checks it first and leaves a rejected batch usable.
/// </summary>
/// <remarks>
/// The comparison follows the core's: field names, types (including nested child fields), nullability,
/// and field and schema metadata. Like the core, it ignores the dictionary ordered flag. It must not
/// reject a batch the core accepts, so when it cannot decode the schema IPC it checks nothing and the
/// native ingest decides.
/// </remarks>
internal sealed class ArrowStreamSchema
{
    private readonly byte[] _ipc;
    private readonly Lazy<Schema?> _schema;
    // The last batch schema that matched, so batches that share one Schema object compare once.
    private Schema? _lastMatched;

    // Copies the bytes, so a caller that reuses its buffer after create cannot change the check.
    internal ArrowStreamSchema(ReadOnlyMemory<byte> ipc)
    {
        _ipc = ipc.ToArray();
        _schema = new Lazy<Schema?>(Decode);
    }

    /// <exception cref="ZerobusException">The batch schema differs from the stream schema (InvalidArgument, non-retryable).</exception>
    internal void Validate(RecordBatch batch)
    {
        var batchSchema = batch.Schema;
        if (ReferenceEquals(batchSchema, Volatile.Read(ref _lastMatched)))
            return;
        if (_schema.Value is not { } expected)
            return;
        if (FindMismatch(expected, batchSchema) is { } mismatch)
        {
            throw new ZerobusException(
                $"Record batch schema does not match the stream schema: {mismatch}.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);
        }
        Volatile.Write(ref _lastMatched, batchSchema);
    }

    private Schema? Decode()
    {
        try
        {
            using var reader = new ArrowStreamReader(_ipc.AsMemory());
            return reader.Schema;
        }
        catch (Exception)
        {
            return null;
        }
    }

    internal static string? FindMismatch(Schema expected, Schema actual)
    {
        var expectedFields = expected.FieldsList;
        var actualFields = actual.FieldsList;
        if (expectedFields.Count != actualFields.Count)
            return $"the batch has {actualFields.Count} fields, the stream schema has {expectedFields.Count}";
        for (var i = 0; i < expectedFields.Count; i++)
        {
            if (!FieldsEqual(expectedFields[i], actualFields[i]))
                return $"field {i} ('{actualFields[i].Name}') differs from stream field '{expectedFields[i].Name}' in name, type, nullability or metadata";
        }
        if (!MetadataEqual(expected.Metadata, actual.Metadata))
            return "the schema metadata differs";
        return null;
    }

    private static bool FieldsEqual(Field left, Field right) =>
        string.Equals(left.Name, right.Name, StringComparison.Ordinal) &&
        left.IsNullable == right.IsNullable &&
        MetadataEqual(left.Metadata, right.Metadata) &&
        TypesEqual(left.DataType, right.DataType);

    private static bool FieldListsEqual(IReadOnlyList<Field> left, IReadOnlyList<Field> right)
    {
        if (left.Count != right.Count) return false;
        for (var i = 0; i < left.Count; i++)
        {
            if (!FieldsEqual(left[i], right[i])) return false;
        }
        return true;
    }

    // A null and an empty map are the same: the core reads both as empty.
    private static bool MetadataEqual(IReadOnlyDictionary<string, string>? left, IReadOnlyDictionary<string, string>? right)
    {
        var leftCount = left?.Count ?? 0;
        var rightCount = right?.Count ?? 0;
        if (leftCount != rightCount) return false;
        if (leftCount == 0) return true;
        foreach (var (key, value) in left!)
        {
            if (!right!.TryGetValue(key, out var other) || !string.Equals(value, other, StringComparison.Ordinal))
                return false;
        }
        return true;
    }

    private static bool TypesEqual(IArrowType left, IArrowType right)
    {
        if (ReferenceEquals(left, right)) return true;
        if (left.TypeId != right.TypeId) return false;
        return (left, right) switch
        {
            (Decimal32Type a, Decimal32Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal64Type a, Decimal64Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal128Type a, Decimal128Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            (Decimal256Type a, Decimal256Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
            // A null and an empty time zone are the same, so this check never rejects what the core accepts.
            (TimestampType a, TimestampType b) => a.Unit == b.Unit &&
                string.Equals(a.Timezone ?? "", b.Timezone ?? "", StringComparison.Ordinal),
            (Time32Type a, Time32Type b) => a.Unit == b.Unit,
            (Time64Type a, Time64Type b) => a.Unit == b.Unit,
            (DurationType a, DurationType b) => a.Unit == b.Unit,
            (Date32Type a, Date32Type b) => a.Unit == b.Unit,
            (Date64Type a, Date64Type b) => a.Unit == b.Unit,
            (IntervalType a, IntervalType b) => a.Unit == b.Unit,
            (FixedSizeBinaryType a, FixedSizeBinaryType b) => a.ByteWidth == b.ByteWidth,
            (FixedSizeListType a, FixedSizeListType b) => a.ListSize == b.ListSize && FieldsEqual(a.ValueField, b.ValueField),
            (ListType a, ListType b) => FieldsEqual(a.ValueField, b.ValueField),
            (LargeListType a, LargeListType b) => FieldsEqual(a.ValueField, b.ValueField),
            (ListViewType a, ListViewType b) => FieldsEqual(a.ValueField, b.ValueField),
            (MapType a, MapType b) => a.KeySorted == b.KeySorted && FieldListsEqual(a.Fields, b.Fields),
            (StructType a, StructType b) => FieldListsEqual(a.Fields, b.Fields),
            (UnionType a, UnionType b) => a.Mode == b.Mode && a.TypeIds.AsSpan().SequenceEqual(b.TypeIds) &&
                FieldListsEqual(a.Fields, b.Fields),
            (DictionaryType a, DictionaryType b) => TypesEqual(a.IndexType, b.IndexType) && TypesEqual(a.ValueType, b.ValueType),
            _ => true,
        };
    }
}
