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

    /// <inheritdoc cref="ZerobusStream.IngestRecordAsync(byte[])"/>
    public Task<long> IngestRecordAsync(byte[] payload)
    {
        return InnerStream.IngestRecordAsync(payload);
    }

    /// <summary>Cancel before dispatch. Once scheduled, the operation runs to completion.</summary>
    public Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken) =>
        InnerStream.IngestRecordAsync(payload, cancellationToken);

    /// <inheritdoc cref="ZerobusStream.IngestRecord(ReadOnlySpan{byte})"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        return InnerStream.IngestRecord(payload);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecords(byte[][])"/>
    public long IngestRecords(byte[][] records)
    {
        return InnerStream.IngestRecords(records);
    }

    /// <inheritdoc cref="ZerobusStream.IngestRecordsAsync(byte[][])"/>
    public Task<long> IngestRecordsAsync(byte[][] records)
    {
        return InnerStream.IngestRecordsAsync(records);
    }

    /// <summary>Cancel before dispatch. Once scheduled, the operation runs to completion.</summary>
    public Task<long> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken) =>
        InnerStream.IngestRecordsAsync(records, cancellationToken);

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
    /// <exception cref="ZerobusException">Thrown if retrieval fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync()
    {
        return InnerStream.GetUnackedRecordsAsync();
    }

    /// <summary>Cancel the managed wait. The native operation continues.</summary>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken) =>
        InnerStream.GetUnackedRecordsAsync(cancellationToken);
}