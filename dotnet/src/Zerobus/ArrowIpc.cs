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
        // Size the buffer up front so it does not grow by doubling and copy the payload again.
        var stream = new MemoryStream((int)Math.Min(System.Array.MaxLength, BufferBytes(batch) + 4096));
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

    // The bytes of the batch's buffers, a close lower bound of its IPC size.
    private static long BufferBytes(RecordBatch batch)
    {
        long total = 0;
        foreach (var array in batch.Arrays)
            total += BufferBytes(array.Data);
        return total;
    }

    private static long BufferBytes(ArrayData data)
    {
        long total = 0;
        foreach (var buffer in data.Buffers)
            total += buffer.Length;
        foreach (var child in data.Children ?? [])
            total += BufferBytes(child);
        if (data.Dictionary is { } dictionary)
            total += BufferBytes(dictionary);
        return total;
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
