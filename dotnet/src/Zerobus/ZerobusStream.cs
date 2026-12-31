using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// Represents an active JSON or Protocol Buffer stream for ingesting records.
/// Records can be ingested concurrently and will be acknowledged asynchronously.
/// </summary>
/// <remarks>See <see cref="TypedZerobusStream"/> for stream lifecycle guidance.</remarks>
[Obsolete("Use JsonZerobusStream or ProtoZerobusStream. This type will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
public sealed class ZerobusStream : IDisposable, IAsyncDisposable
{
    private readonly StreamLifetime _lifetime;
    private int _recreateClaimed;
    private AckCallbackRegistration? _ack;

    internal ZerobusStream(IntPtr ptr, AckCallbackRegistration? ack)
    {
        _lifetime = new StreamLifetime(this, ptr, NativeInterop.StreamIsClosed, NativeInterop.StreamClose, NativeInterop.StreamCloseAsync, FreeNative, throwDisposeFailure: false);
        _ack = ack;
    }

    // The ack callback registration this stream holds one reference to, if any.
    internal AckCallbackRegistration? AckRegistration => _ack;

    internal bool IsRecreateClaimed => Volatile.Read(ref _recreateClaimed) != 0;

    internal void RegisterMetrics(string table, RecordType kind) =>
        RegisterMetrics(table, kind switch { RecordType.Json => "json", RecordType.Avro => "avro", _ => "proto" });

    private void RegisterMetrics(string table, string kind)
    {
        // The registry must not keep the stream or its lifetime alive through this check.
        var stream = new WeakReference<ZerobusStream>(this);
        _lifetime.RegisterMetrics(table, kind, NativeInterop.StreamGetStats,
            () => !stream.TryGetTarget(out var target) || target.IsRecreateClaimed);
    }

    // Frees the native stream and then drops this stream's reference to its ack callback,
    // so the managed callback outlives every native call that can reach it.
    private void FreeNative(IntPtr ptr)
    {
        try
        {
            NativeInterop.StreamFree(ptr);
        }
        finally
        {
            var ack = _ack;
            _ack = null;
            ack?.Release();
        }
    }

    /// <summary>
    /// Returns whether the stream has been closed
    /// </summary>
    /// <remarks>Waits while a close is pending.</remarks>
    /// <exception cref="ObjectDisposedException"></exception>
    public bool IsClosed()
    {
        return _lifetime.WithReadLock(NativeInterop.StreamIsClosed);
    }

    /// <summary>
    /// (Beta) Returns a snapshot of the stream's counters.
    /// </summary>
    /// <remarks>
    /// Each call takes a new snapshot and does not consume data. It does not wait
    /// for the server. It works after <see cref="Close()"/> until the stream is
    /// disposed, and waits while a close is pending. You can call it from any thread
    /// during ingest, but not from an ack callback. Close waits for a running callback, so a
    /// call from a callback waits for the whole close, including the full
    /// <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/> (forever with
    /// <see cref="Timeout.InfiniteTimeSpan"/>). A stream made by <c>RecreateStream</c> has its
    /// own counters, which start again; its <see cref="StreamStats.RecordsInFlight"/> includes the replayed
    /// records. This API is Beta and can change in a minor release.
    /// </remarks>
    /// <exception cref="ZerobusException">Thrown if the native library cannot read the counters.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public StreamStats GetStats()
    {
        return _lifetime.WithReadLock(NativeInterop.StreamGetStats);
    }

    // ── Single-record ingestion ──────────────────────────────────────────

    /// <summary>
    /// Ingests a single record and returns the offset.
    /// This is the primary API for record ingestion.
    /// </summary>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="Flush()"/> or
    /// <see cref="WaitForOffset(long)"/> when acknowledgment is required.
    /// </remarks>
    /// <param name="payload">
    /// The record payload. Pass a <see cref="string"/> for JSON records
    /// or a <c>byte[]</c> / <see cref="ReadOnlySpan{T}"/> of <see cref="byte"/>
    /// for Protocol Buffer records.
    /// </param>
    /// <returns>The logical offset assigned to this record.</returns>
    /// <exception cref="ZerobusException">Thrown if ingestion fails, or with <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <exception cref="ArgumentNullException">Thrown if <paramref name="payload"/> is null.</exception>
    /// <example>
    /// <code>
    /// // JSON stream
    /// for (int id = 1; id &lt;= 100; id++)
    /// {
    ///     jsonStream.IngestRecord($"{{\"id\": {id}, \"message\": \"Hello\"}}");
    /// }
    /// jsonStream.Flush();
    ///
    /// // Protobuf stream
    /// foreach (var message in messages)
    /// {
    ///     protoStream.IngestRecord(SerializeMyProto(message));
    /// }
    /// protoStream.Flush();
    /// </code>
    /// </example>
    public long IngestRecord(string payload)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(payload);
            return _lifetime.WithReadLock(ptr => NativeInterop.StreamIngestJsonRecord(ptr, payload), rejectDuringClose: true);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecord(string)" path="/*[not(self::exception or self::param or self::remarks)]"/>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="FlushAsync(CancellationToken)"/> or
    /// <see cref="WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <param name="payload">The JSON record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The task reports an operation failure or non-retryable <see cref="ZerobusErrorCode.InvalidState"/> while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the record may still become durable, so a retry can write it twice.
    /// </exception>
    public Task<long> IngestRecordAsync(string payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return _lifetime.RunCancelableAsync(ptr => NativeInterop.StreamIngestJsonRecordAsync(ptr, payload), cancellationToken, rejectDuringClose: true);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(byte[] payload)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(payload);
            return _lifetime.WithReadLock(ptr => NativeInterop.StreamIngestProtoRecord(ptr, payload), rejectDuringClose: true);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecord(byte[])" path="/*[not(self::exception or self::param or self::remarks)]"/>
    /// <remarks>
    /// Returns before server acknowledgment; use <see cref="FlushAsync(CancellationToken)"/> or
    /// <see cref="WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <param name="payload">The protobuf record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The task reports an operation failure or non-retryable <see cref="ZerobusErrorCode.InvalidState"/> while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the record may still become durable, so a retry can write it twice.
    /// </exception>
    public Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return _lifetime.RunCancelableAsync(ptr => NativeInterop.StreamIngestProtoRecordAsync(ptr, payload), cancellationToken, rejectDuringClose: true);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        try
        {
            using var handle = _lifetime.WithReadLock(rejectDuringClose: true);
            return NativeInterop.StreamIngestProtoRecord(_lifetime.GetNativePointerForCall(), payload);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    // ── Batch ingestion ──────────────────────────────────────────────────

    /// <summary>
    /// Ingests a batch of JSON records and returns its assigned offset.
    /// </summary>
    /// <remarks>
    /// The batch succeeds or fails as a unit. All records must be JSON strings. Prefer
    /// this API in hot paths to amortize the per-call interop overhead.
    /// </remarks>
    /// <param name="records">The JSON record strings to ingest.</param>
    /// <returns>The offset representing the entire batch, or null if the batch is empty.</returns>
    /// <exception cref="ZerobusException">Thrown if ingestion fails, or with <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <exception cref="ArgumentNullException">Thrown if the batch or a record in it is null.</exception>
    /// <example>
    /// <code>
    /// string[] records =
    /// [
    ///     "{\"device\": \"sensor-001\", \"temp\": 20}",
    ///     "{\"device\": \"sensor-002\", \"temp\": 21}",
    /// ];
    /// stream.IngestRecords(records);
    /// stream.Flush();
    /// </code>
    /// </example>
    public long? IngestRecords(string[] records)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(records);
            return _lifetime.WithReadLock(ptr => NativeInterop.StreamIngestJsonRecords(ptr, records), rejectDuringClose: true);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecords(string[])" path="/*[not(self::exception or self::param or self::remarks)]"/>
    /// <remarks>
    /// The batch succeeds or fails as a unit. All records must be JSON strings. Prefer
    /// this API in hot paths to amortize the per-call interop overhead. It returns before
    /// server acknowledgment; use <see cref="FlushAsync(CancellationToken)"/> or
    /// <see cref="WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <param name="records">The JSON record strings to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The task reports an operation failure or non-retryable <see cref="ZerobusErrorCode.InvalidState"/> while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the records may still become durable, so a retry can write them twice.
    /// </exception>
    public Task<long?> IngestRecordsAsync(string[] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ThrowIfNullRecord(records);
        return _lifetime.RunCancelableAsync(ptr => NativeInterop.StreamIngestJsonRecordsAsync(ptr, records), cancellationToken, rejectDuringClose: true);
    }

    /// <summary>
    /// Ingests a batch of protobuf records and returns its assigned offset.
    /// </summary>
    /// <remarks>
    /// The batch succeeds or fails as a unit. All records must be serialized protobuf
    /// byte arrays. Prefer this API in hot paths to amortize the per-call interop overhead.
    /// </remarks>
    /// <param name="records">The protobuf record byte spans to ingest.</param>
    /// <returns>The offset representing the entire batch, or null if the batch is empty.</returns>
    /// <exception cref="ZerobusException">Thrown if ingestion fails, or with <see cref="ZerobusErrorCode.InvalidState"/> (not retryable) while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <exception cref="ArgumentNullException">Thrown if the batch or a record in it is null.</exception>
    public long? IngestRecords(byte[][] records)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(records);
            return _lifetime.WithReadLock(ptr => NativeInterop.StreamIngestProtoRecords(ptr, records), rejectDuringClose: true);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecords(byte[][])" path="/*[not(self::exception or self::param or self::remarks)]"/>
    /// <remarks>
    /// The batch succeeds or fails as a unit. All records must be serialized protobuf
    /// byte arrays. Prefer this API in hot paths to amortize the per-call interop overhead.
    /// It returns before server acknowledgment; use <see cref="FlushAsync(CancellationToken)"/> or
    /// <see cref="WaitForOffsetAsync(long, CancellationToken)"/> when acknowledgment is required.
    /// On an open stream with no close pending, sequential async ingest and flush calls run in
    /// call order, so offsets follow call order. Tasks can complete in a different order;
    /// overlapping calls have no defined order.
    /// </remarks>
    /// <param name="records">The protobuf record byte arrays to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The task reports an operation failure or non-retryable <see cref="ZerobusErrorCode.InvalidState"/> while the stream is closing.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the records may still become durable, so a retry can write them twice.
    /// </exception>
    public Task<long?> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ThrowIfNullRecord(records);
        return _lifetime.RunCancelableAsync(ptr => NativeInterop.StreamIngestProtoRecordsAsync(ptr, records), cancellationToken, rejectDuringClose: true);
    }

    // ── Avro ingestion (internal; Beta) ──────────────────────────────────
    // Only AvroZerobusStream exposes these; the generic create methods reject
    // RecordType.Avro, so an untyped Avro stream cannot exist.

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal long IngestAvroRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return IngestAvroRecord(payload.AsSpan());
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal Task<long> IngestAvroRecordAsync(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return _lifetime.WithReadLockAsync(ptr => NativeInterop.StreamIngestAvroRecordAsync(ptr, payload), countErrors: true, rejectDuringClose: true);
    }

    /// <inheritdoc cref="IngestRecord(ReadOnlySpan{byte})"/>
    internal long IngestAvroRecord(ReadOnlySpan<byte> payload)
    {
        try
        {
            using var handle = _lifetime.WithReadLock(rejectDuringClose: true);
            return NativeInterop.StreamIngestAvroRecord(_lifetime.GetNativePointerForCall(), payload);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal long? IngestAvroRecords(byte[][] records)
    {
        try
        {
            ArgumentNullException.ThrowIfNull(records);
            return _lifetime.WithReadLock(ptr => NativeInterop.StreamIngestAvroRecords(ptr, records), rejectDuringClose: true);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal Task<long?> IngestAvroRecordsAsync(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ThrowIfNullRecord(records);
        return _lifetime.WithReadLockAsync(ptr => NativeInterop.StreamIngestAvroRecordsAsync(ptr, records), countErrors: true, rejectDuringClose: true);
    }

    // ── Acknowledgment / flush ───────────────────────────────────────────

    /// <summary>
    /// Waits for the server to acknowledge all records through the specified offset.
    /// </summary>
    /// <remarks>
    /// Acknowledgments are ordered, so waiting for the last offset also confirms every
    /// earlier record. Use this for targeted waits; for a bulk run, <see cref="Flush()"/>
    /// is simpler. Avoid waiting after every record, which limits throughput to one
    /// record per round-trip.
    /// </remarks>
    /// <param name="offset">
    /// The offset to wait for, as returned by <see cref="IngestRecord(string)"/> or
    /// <see cref="IngestRecords(string[])"/>. An empty batch returns <c>null</c>
    /// and has no offset to wait for.
    /// </param>
    /// <exception cref="ZerobusException">Thrown if the wait fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public void WaitForOffset(long offset)
    {
        try
        {
            _lifetime.WithReadLock(ptr => NativeInterop.StreamWaitForOffset(ptr, offset));
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="WaitForOffset(long)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="offset">
    /// The offset to wait for, as returned by <see cref="IngestRecord(string)"/> or
    /// <see cref="IngestRecords(string[])"/>.
    /// </param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default)
    {
        return _lifetime.RunCancelableAsync(ptr => NativeInterop.StreamWaitForOffsetAsync(ptr, offset), cancellationToken);
    }

    /// <summary>
    /// Waits for all records queued before the call to be acknowledged.
    /// </summary>
    /// <remarks>
    /// Records queued while the flush is in progress are not included.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if the flush times out or a record fails with a non-retryable error.
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <example>
    /// <code>
    /// for (int i = 0; i &lt; 1000; i++)
    /// {
    ///     stream.IngestRecord(records[i]);
    /// }
    /// stream.Flush();
    /// </code>
    /// </example>
    public void Flush()
    {
        try
        {
            _lifetime.WithReadLock(NativeInterop.StreamFlush);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="Flush" path="/*[not(self::exception or self::remarks)]"/>
    /// <remarks>
    /// On an open stream with no close pending, sequential async ingest and flush calls run
    /// in call order. This flush covers every earlier async ingest that succeeds. Its turn
    /// wait and acknowledgment wait share one <see cref="StreamConfigurationOptions.FlushTimeout"/>
    /// budget. Overlapping calls have no defined order. Async ingests called after this flush
    /// are not included. Sync ingests made while the flush is in progress may not be included.
    /// </remarks>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        return _lifetime.RunCancelableAsync(NativeInterop.StreamFlushAsync, cancellationToken);
    }

    // ── Unacknowledged records ───────────────────────────────────────────

    /// <summary>
    /// Retrieves all records that have not yet been acknowledged by the server.
    /// <para>
    /// <strong>Important:</strong> This should only be called after the stream has
    /// closed or failed. Calling it on an active stream will return an error.
    /// </para>
    /// </summary>
    /// <returns>
    /// An array of raw record payloads as <see cref="ReadOnlyMemory{T}"/> of <see cref="byte"/>.
    /// JSON payloads are UTF-8 encoded; callers can decode as needed.
    /// </returns>
    /// <exception cref="ZerobusException">Thrown if retrieval fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <example>
    /// <code>
    /// try
    /// {
    ///     stream.Flush();
    /// }
    /// catch (ZerobusException)
    /// {
    ///     // A flush timeout can leave the stream active. GetUnackedRecords
    ///     // requires a closed or failed stream.
    ///     try
    ///     {
    ///         var unacked = stream.GetUnackedRecords();
    ///         Console.WriteLine($"Failed to acknowledge {unacked.Length} records");
    ///     }
    ///     catch (ZerobusException retrieval)
    ///     {
    ///         Console.WriteLine($"Could not inspect unacked records: {retrieval.Message}");
    ///     }
    /// }
    /// </code>
    /// </example>
    public ReadOnlyMemory<byte>[] GetUnackedRecords()
    {
        return _lifetime.WithReadLock(NativeInterop.StreamGetUnackedRecords);
    }

    /// <inheritdoc cref="GetUnackedRecords" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default)
    {
        return _lifetime.RunCancelableAsync(NativeInterop.StreamGetUnackedRecordsAsync, cancellationToken, countErrors: false);
    }

    // ── Close / Dispose ──────────────────────────────────────────────────

    /// <summary>
    /// Gracefully closes the stream after flushing all pending records.
    /// After close, ingestion APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedRecords"/>).
    /// </summary>
    /// <remarks>
    /// This method does not free native resources. Call <see cref="Dispose()"/> after you have
    /// finished any recovery operations. Later close calls join the same operation and report
    /// its failure until a caller has received it. After that, the next close runs the native
    /// close again: it returns at once when the failure came from the native close. When the
    /// earlier attempt failed before the native close ran, the retry is the first native close,
    /// so on a failed stream it reports the unacknowledged records. Callers already waiting for
    /// a failed close still receive its failure. An ingest that starts during a close fails at
    /// once with a non-retryable <see cref="ZerobusErrorCode.InvalidState"/>. Other calls on the
    /// stream wait for a pending close; <c>CloseAsync</c> also blocks the caller thread until
    /// running sync calls return. If the stream is disposed during that wait, an async call's
    /// task reports <see cref="ObjectDisposedException"/>. With an ack callback, close also
    /// waits up to <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/> (default 5
    /// seconds; no bound for <see cref="Timeout.InfiniteTimeSpan"/>).
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails. On a failed stream with unacknowledged records, the
    /// first close throws and <see cref="GetUnackedRecords()"/> remains available; later closes return.
    /// </exception>
    public void Close()
    {
        try { _lifetime.Close(); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default) => _lifetime.CloseAsync(cancellationToken);

    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>
    /// After a canceled flush, disposal can wait about twice FlushTimeout (about ten minutes with
    /// the default timeout), because close flushes again. With an ack callback, close also waits
    /// up to <see cref="StreamConfigurationOptions.CallbackMaxWaitTime"/> for queued callbacks;
    /// <see cref="Timeout.InfiniteTimeSpan"/> removes that bound. The timeout does not stop a
    /// callback that is already running. The free of the last native handle that shares the
    /// callback waits for it to return. This also applies after close returned at its deadline,
    /// or after the stream failed: that free then blocks the calling thread until the running
    /// callback returns. When a recreated stream shares the callback, this stream's disposal can
    /// return first, and the free of the other stream waits instead. Dispose never throws a close
    /// failure; an unobserved failure is logged once after the stream lock is released.
    /// </remarks>
    public void Dispose() => _lifetime.Dispose(true);

    /// <inheritdoc cref="Dispose()" path="/summary"/>
    /// <remarks>
    /// <inheritdoc cref="Dispose()" path="/remarks/node()"/>
    /// Waits asynchronously for canceled async native operations. When it frees the last native
    /// handle that shares the ack callback, the final free still blocks the calling thread until a
    /// running callback returns.
    /// </remarks>
    public ValueTask DisposeAsync() => _lifetime.DisposeAsync();

    /// <summary>
    /// Safety-net release of native memory for leaked instances.
    /// Only frees memory — does NOT call <see cref="NativeInterop.StreamClose"/>,
    /// which performs blocking gRPC I/O and may trigger managed callbacks on
    /// Rust-created threads that corrupt the .NET execution context
    /// (infinite recursion in <c>CultureInfo.CurrentUICulture</c>).
    /// </summary>
    ~ZerobusStream()
    {
        _lifetime?.Dispose(false);
    }

    // Keep the source alive through the native call, and exclude a native close.
    internal T WithNativeOperation<T>(Func<IntPtr, T> call) => _lifetime.WithReadLock(call);

    // The token cancels only the wait for a pending close, before the call starts.
    // Native recreation retains the source before the call returns, so it isn't a tracked operation.
    internal Task<T> WithNativeOperationAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken = default) =>
        _lifetime.WithReadLockAsync(call, cancellationToken, trackOperation: false);

    internal void ValidateNotDisposed() => _lifetime.ThrowIfDisposed();

    // Blocks only a second recreate. Unlike the Arrow claim in StreamLifetime, other calls go on:
    // the recreate reads the source through them.
    internal void ClaimRecreate()
    {
        _lifetime.ThrowIfDisposed();
        if (Interlocked.CompareExchange(ref _recreateClaimed, 1, 0) != 0)
            throw StreamLifetime.ClaimedError();
    }

    internal void ReleaseRecreate() => Volatile.Write(ref _recreateClaimed, 0);

    /// <summary>
    /// Transfers this stream's native pointer to a new wrapper around
    /// <paramref name="newPtr"/>, disposing this one. The provider (when one is
    /// used) is owned by the FFI, not the stream, so only the pointer moves.
    /// Internal use only.
    /// </summary>
    // The old stream drops its own ack reference when its native stream is freed; the new
    // stream holds the one taken for the recreate.
    internal ZerobusStream Recreate(IntPtr newPtr, AckCallbackRegistration? newAck)
    {
        var tags = _lifetime.MetricsTags;
        var replacement = _lifetime.DetachForRecreate(() => new ZerobusStream(newPtr, newAck));
        if (tags is { } metrics) replacement.RegisterMetrics(metrics.Table, metrics.Kind);
        return replacement;
    }

}
