using Apache.Arrow;

namespace Databricks.Zerobus;

/// <summary>Adapters for Apache Arrow schemas and record batches.</summary>
public static class ArrowExtensions
{
    /// <summary>Opens a Flight stream for a table with the given Arrow schema.</summary>
    public static ZerobusArrowStream CreateArrowStream(this ZerobusSdk sdk, string tableName, Schema schema,
        StreamAuth auth, ArrowStreamConfigurationOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(sdk);
        ArgumentNullException.ThrowIfNull(schema);
        return sdk.CreateArrowStream(tableName, ArrowIpc.SerializeSchema(schema), auth, options);
    }

    /// <summary>Opens a Flight stream asynchronously. Cancellation is honored before submission.</summary>
    public static async Task<ZerobusArrowStream> CreateArrowStreamAsync(this ZerobusSdk sdk, string tableName,
        Schema schema, StreamAuth auth, ArrowStreamConfigurationOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(sdk);
        ArgumentNullException.ThrowIfNull(schema);
        return await sdk.CreateArrowStreamAsync(tableName, ArrowIpc.SerializeSchema(schema), auth,
            options, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Queues one batch and returns its logical offset. Ingest in a loop, then call <see cref="ZerobusArrowStream.Flush"/>.</summary>
    /// <remarks>Dispose the batch after submission. Keep its buffers immutable through acknowledgment.</remarks>
    public static long IngestBatch(this ZerobusArrowStream stream, RecordBatch batch)
    {
        ArgumentNullException.ThrowIfNull(stream);
        return stream.IngestBatchCore(batch);
    }

    /// <summary>Queues a batch asynchronously. Cancellation is honored before submission.</summary>
    /// <remarks>Dispose the batch after submission. Keep its buffers immutable through acknowledgment.</remarks>
    public static Task<long> IngestBatchAsync(this ZerobusArrowStream stream, RecordBatch batch,
        CancellationToken cancellationToken = default) =>
        stream is null ? Task.FromException<long>(new ArgumentNullException(nameof(stream))) :
            stream.IngestBatchCoreAsync(batch, cancellationToken);

    /// <summary>Reads unacknowledged batches from a failed or closed stream. Dispose each returned batch.</summary>
    public static RecordBatch[] GetUnackedBatches(this ZerobusArrowStream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);
        return ArrowIpc.DecodeBatches(stream.GetUnackedIpcBatches());
    }

    /// <inheritdoc cref="GetUnackedBatches"/>
    public static async Task<RecordBatch[]> GetUnackedBatchesAsync(this ZerobusArrowStream stream,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        return ArrowIpc.DecodeBatches(await stream.GetUnackedIpcBatchesAsync(cancellationToken).ConfigureAwait(false));
    }
}
