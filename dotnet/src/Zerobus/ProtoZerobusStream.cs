#pragma warning disable ZEROBUS0001 // Internal implementation uses the deprecated untyped stream.
namespace Databricks.Zerobus;

/// <summary>
/// A stream that accepts protobuf payloads only.
/// </summary>
public sealed class ProtoZerobusStream : TypedZerobusStream
{
    internal ProtoZerobusStream(ZerobusStream innerStream)
        : base(innerStream)
    {
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecord(byte[])"/>
    public long IngestRecord(byte[] payload)
    {
        return InnerStream.IngestRecord(payload);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecordAsync(byte[], CancellationToken)" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, or <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the record may still become durable, so a retry can write it twice.
    /// </exception>
    public Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken = default)
    {
        return InnerStream.IngestRecordAsync(payload, cancellationToken);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecord(ReadOnlySpan{byte})"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        return InnerStream.IngestRecord(payload);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecords(byte[][])"/>
    public long? IngestRecords(byte[][] records)
    {
        return InnerStream.IngestRecords(records);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecordsAsync(byte[][], CancellationToken)" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, or <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the records may still become durable, so a retry can write them twice.
    /// </exception>
    public Task<long?> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken = default)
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
    /// An array of raw protobuf record payloads as <see cref="ReadOnlyMemory{T}"/> of <see cref="byte"/>.
    /// </returns>
    /// <exception cref="ZerobusException">Thrown if retrieval fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public ReadOnlyMemory<byte>[] GetUnackedRecords()
    {
        return InnerStream.GetUnackedRecords();
    }

    /// <summary>
    /// Asynchronously retrieves all records that have not yet been acknowledged by the server.
    /// <para>
    /// <strong>Important:</strong> This should only be called after the stream has
    /// closed or failed. Calling it on an active stream will return an error.
    /// </para>
    /// </summary>
    /// <returns>
    /// A task that resolves to an array of raw protobuf record payloads as <see cref="ReadOnlyMemory{T}"/> of <see cref="byte"/>.
    /// </returns>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">Thrown if retrieval fails. The returned task reports this error.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default)
    {
        return InnerStream.GetUnackedRecordsAsync(cancellationToken);
    }
}
#pragma warning restore ZEROBUS0001
