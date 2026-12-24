using Apache.Arrow;
using Apache.Arrow.Ipc;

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
        // The writer emits the schema message with the end marker even when no batch is written.
        using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true))
        {
            writer.WriteStart();
            writer.WriteEnd();
        }
        return stream.ToArray();
    }

    /// <summary>
    /// Writes an IPC stream with the schema and one batch. The result is a fresh buffer that the
    /// caller owns, so it is safe to hand to an async native call. Reads the bytes in place:
    /// <c>[0, Count)</c> of the returned segment.
    /// </summary>
    internal static ArraySegment<byte> SerializeBatch(RecordBatch batch)
    {
        // Not pre-sized: a sliced array shares its parent's buffers, so their lengths can far
        // exceed what the writer writes for the slice.
        var stream = new MemoryStream();
        using (var writer = new ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        // Reuse the internal buffer; ToArray() would copy the payload a second time.
        return stream.TryGetBuffer(out var segment)
            ? new ArraySegment<byte>(segment.Array!, 0, (int)stream.Length)
            : new ArraySegment<byte>(stream.ToArray());
    }

    /// <summary>Reads the schema from an IPC stream.</summary>
    internal static Schema DeserializeSchema(ReadOnlyMemory<byte> ipc)
    {
        using var reader = new ArrowStreamReader(ipc);
        return reader.Schema;
    }

    /// <summary>Reads the first batch from an IPC stream. Returns null when it has none.</summary>
    internal static RecordBatch? DeserializeBatch(byte[] ipc)
    {
        using var reader = new ArrowStreamReader(ipc.AsMemory());
        return reader.ReadNextRecordBatch();
    }
}
