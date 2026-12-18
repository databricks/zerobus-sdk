namespace Databricks.Zerobus;

/// <summary>
/// A stream that accepts JSON payloads only.
/// </summary>
public sealed class JsonZerobusStream : TypedZerobusStream
{
    internal JsonZerobusStream(ZerobusStream innerStream)
        : base(innerStream)
    {
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecord(string)"/>
    public long IngestRecord(string payload)
    {
        return InnerStream.IngestRecord(payload);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecordAsync(string, CancellationToken)" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The record is not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long> IngestRecordAsync(string payload, CancellationToken cancellationToken = default)
    {
        return InnerStream.IngestRecordAsync(payload, cancellationToken);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecords(string[])"/>
    public long? IngestRecords(string[] records)
    {
        return InnerStream.IngestRecords(records);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecordsAsync(string[], CancellationToken)" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The records are not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long?> IngestRecordsAsync(string[] records, CancellationToken cancellationToken = default)
    {
        return InnerStream.IngestRecordsAsync(records, cancellationToken);
    }

    /// <summary>
    /// Retrieves all records that have not yet been acknowledged by the server.
    /// <para>
    /// <strong>Important:</strong> This should only be called after the stream has
    /// closed or failed. Calling it on an active stream will return an error.
    /// </para>
    /// </summary>
    /// <returns>
    /// An array of JSON record payloads as strings, decoded from UTF-8.
    /// </returns>
    /// <exception cref="ZerobusException">Thrown if retrieval fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public string[] GetUnackedRecords()
    {
        var records = InnerStream.GetUnackedRecords();
        return Array.ConvertAll(records, memory => System.Text.Encoding.UTF8.GetString(memory.Span));
    }

    /// <summary>
    /// Asynchronously retrieves all records that have not yet been acknowledged by the server.
    /// <para>
    /// <strong>Important:</strong> This should only be called after the stream has
    /// closed or failed. Calling it on an active stream will return an error.
    /// </para>
    /// </summary>
    /// <returns>
    /// A task that resolves to an array of JSON record payloads as strings, decoded from UTF-8.
    /// </returns>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">Thrown if retrieval fails. The returned task reports this error.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed. Thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<string[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default)
    {
        // The inner call validates state before the cancellation check; keeping
        // its canceled status here needs an explicit FromCanceled of this type.
        var inner = InnerStream.GetUnackedRecordsAsync(cancellationToken);
        if (inner.IsCanceled)
            return Task.FromCanceled<string[]>(cancellationToken);
        return DecodeRecordsAsync(inner);
    }

    private static async Task<string[]> DecodeRecordsAsync(Task<ReadOnlyMemory<byte>[]> task)
    {
        var records = await task.ConfigureAwait(false);
        return Array.ConvertAll(records, memory => System.Text.Encoding.UTF8.GetString(memory.Span));
    }
}