using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace Databricks.Zerobus;

internal static class ArrowIpc
{
    internal static byte[] SerializeSchema(Schema schema)
    {
        using var buffer = new MemoryStream();
        using (var writer = new ArrowStreamWriter(buffer, schema, leaveOpen: true))
        {
            writer.WriteStart();
            writer.WriteEnd();
        }
        return buffer.ToArray();
    }

    internal static PooledBufferStream SerializeBatch(RecordBatch batch)
    {
        var buffer = new PooledBufferStream();
        try
        {
            using var writer = new ArrowStreamWriter(buffer, batch.Schema, leaveOpen: true);
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
            return buffer;
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
    }

    internal static RecordBatch[] DecodeBatches(byte[][] payloads)
    {
        var batches = new RecordBatch[payloads.Length];
        int i = 0;
        try
        {
            for (; i < payloads.Length; i++)
            {
                using var buffer = new MemoryStream(payloads[i], writable: false);
                using var reader = new ArrowStreamReader(buffer);
                batches[i] = reader.ReadNextRecordBatch()
                    ?? throw new InvalidDataException("Native Arrow snapshot contains no record batch.");
            }
            return batches;
        }
        catch
        {
            for (int j = 0; j < i; j++) batches[j].Dispose();
            throw;
        }
    }
}
