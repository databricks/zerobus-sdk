using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Memory;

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
    /// mismatch would be read wrong), then every data buffer. Arrow 18's TryAcquire rule is an
    /// exclusive NativeMemoryManager with a live pointer.
    /// </summary>
    /// <exception cref="ZerobusException">The batch has no rows, its schema differs from the stream schema, a column type differs from its schema field, or a buffer is not exclusively owned (InvalidArgument, non-retryable).</exception>
    internal static void ValidateExportable(RecordBatch batch, ArrowStreamSchema? streamSchema)
    {
        if (batch.Length == 0)
        {
            throw new ZerobusException("Cannot ingest an empty record batch (zero rows).",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);
        }
        streamSchema?.Validate(batch);
        ArrowIpc.ValidateBatchSchema(batch);
        var fields = Fields.Value;
        var owners = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var column = 0;
        foreach (var array in batch.Arrays)
        {
            ValidateArray(array.Data, $"column {column}", owners, fields);
            column++;
        }
    }

    internal static ArrowCDataExport Create(RecordBatch batch, ArrowStreamSchema? streamSchema)
    {
        ValidateExportable(batch, streamSchema);
        CArrowArray* array = null;
        CArrowSchema* schema = null;
        try
        {
            schema = CArrowSchema.Create();
            array = CArrowArray.Create();
            CArrowSchemaExporter.ExportSchema(batch.Schema, schema);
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

        if (data.Children is { } children)
        {
            for (var i = 0; i < children.Length; i++)
                ValidateArray(children[i], $"{path} child {i}", owners, fields);
        }

        if (data.Dictionary is not null)
            ValidateArray(data.Dictionary, $"{path} dictionary", owners, fields);
    }

    private static FieldInfo RequiredField(Type type, string name) =>
        type.GetField(name, BindingFlags.Instance | BindingFlags.Static | BindingFlags.NonPublic)
        ?? throw new NotSupportedException($"Apache.Arrow {typeof(ArrowBuffer).Assembly.GetName().Version} does not expose the buffer ownership state required for safe C Data export.");
}
