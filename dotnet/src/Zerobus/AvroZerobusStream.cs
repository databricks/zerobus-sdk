#pragma warning disable ZEROBUS0001 // Avro uses the internal untyped stream and tests its compatibility path.
namespace Databricks.Zerobus;

/// <summary>
/// A stream that accepts pre-encoded Avro binary datums only (Beta).
/// </summary>
/// <remarks>
/// <para>
/// <strong>Beta.</strong> Avro streams require a native library built with the FFI's
/// <c>avro</c> feature and are created with
/// <see cref="ZerobusSdk.CreateAvroStream(Databricks.Zerobus.TableProperties, Databricks.Zerobus.StreamAuth, StreamConfigurationOptions?)"/>,
/// which takes the writer schema from <see cref="TableProperties.AvroSchema"/>.
/// </para>
/// <para>
/// Datums are raw Avro binary records (no container or framing) that the caller encodes
/// against the stream's writer schema. The SDK does not validate them against the schema,
/// so a malformed datum is sent as-is and rejected by the server.
/// </para>
/// </remarks>
public sealed class AvroZerobusStream : TypedZerobusStream
{
    internal AvroZerobusStream(ZerobusStream innerStream)
        : base(innerStream)
    {
    }

    /// <summary>
    /// Ingests a single pre-encoded Avro datum and returns its offset (Beta).
    /// </summary>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="TypedZerobusStream.Flush"/>
    /// or <see cref="TypedZerobusStream.WaitForOffset"/> when acknowledgment is required.
    /// </remarks>
    /// <param name="payload">One Avro binary datum encoded against the writer schema.</param>
    /// <returns>The logical offset assigned to this datum.</returns>
    /// <exception cref="ZerobusException">Thrown if ingestion fails, or with <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="payload"/> is null.</exception>
    public long IngestRecord(byte[] payload)
    {
        return InnerStream.IngestAvroRecord(payload);
    }

    /// <inheritdoc cref="IngestRecord(byte[])" path="/*[not(self::exception or self::remarks)]"/>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="TypedZerobusStream.FlushAsync(CancellationToken)"/> or
    /// <see cref="TypedZerobusStream.WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, or <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    public Task<long> IngestRecordAsync(byte[] payload)
    {
        return InnerStream.IngestAvroRecordAsync(payload);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        return InnerStream.IngestAvroRecord(payload);
    }

    /// <summary>
    /// Ingests a batch of pre-encoded Avro datums and returns the batch's assigned offset (Beta).
    /// </summary>
    /// <remarks>
    /// The batch succeeds or fails as a unit, and the whole batch gets one offset.
    /// Prefer this API in hot paths to amortize the per-call interop overhead.
    /// </remarks>
    /// <param name="records">The Avro binary datums to ingest.</param>
    /// <returns>The offset representing the entire batch, or null if the batch is empty.</returns>
    /// <exception cref="ArgumentNullException">The batch or a datum is null.</exception>
    /// <exception cref="ZerobusException">Thrown if ingestion fails, or with <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public long? IngestRecords(byte[][] records)
    {
        return InnerStream.IngestAvroRecords(records);
    }

    /// <inheritdoc cref="IngestRecords(byte[][])" path="/*[not(self::exception or self::remarks)]"/>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="TypedZerobusStream.FlushAsync(CancellationToken)"/> or
    /// <see cref="TypedZerobusStream.WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, or <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    public Task<long?> IngestRecordsAsync(byte[][] records)
    {
        return InnerStream.IngestAvroRecordsAsync(records);
    }

    /// <summary>
    /// Retrieves all records that have not yet been acknowledged by the server (Beta).
    /// <para>
    /// <strong>Important:</strong> This should only be called after the stream has
    /// closed or failed. Calling it on an active stream will return an error.
    /// </para>
    /// </summary>
    /// <returns>
    /// An array of raw Avro binary datums as <see cref="ReadOnlyMemory{T}"/> of <see cref="byte"/>.
    /// </returns>
    /// <exception cref="ZerobusException">Thrown if retrieval fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public ReadOnlyMemory<byte>[] GetUnackedRecords()
    {
        return InnerStream.GetUnackedRecords();
    }

    /// <inheritdoc cref="GetUnackedRecords" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">Thrown if retrieval fails. The returned task reports this error.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync()
    {
        return InnerStream.GetUnackedRecordsAsync();
    }
}
