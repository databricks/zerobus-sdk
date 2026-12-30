using System.Buffers;
using Apache.Arrow;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// An Arrow Flight stream that ingests Apache.Arrow record batches or Arrow IPC bytes.
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// <para>
/// An offset from an ingest call means the batch is queued, not durable. Ingest in a loop, then
/// call <see cref="Flush()"/> once. Use <see cref="WaitForOffset(long)"/> only when one batch must
/// be durable before you go on.
/// </para>
/// <para>
/// Dispose waits for pending operations, closes the stream, and frees it. If close fails, read
/// <see cref="GetUnackedBatches()"/> or <see cref="GetUnackedIpcBatches()"/> before disposing,
/// which frees unacknowledged batches.
/// </para>
/// <para>
/// While <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/> or its async form has
/// claimed this stream, other calls on it fail with a non-retryable <see cref="ZerobusException"/>
/// (<see cref="ZerobusErrorCode.InvalidState"/>).
/// </para>
/// <para>
/// Arrow streams reject <see cref="StreamAuth.PersonalAccessToken(string)"/> with a non-retryable
/// <see cref="ZerobusException"/> (<see cref="ZerobusErrorCode.InvalidArgument"/>). Use
/// <see cref="StreamAuth.OAuth(string, string)"/>, <see cref="StreamAuth.Headers"/>,
/// <see cref="StreamAuth.Federated(Func{string})"/>, <see cref="StreamAuth.Federated(Func{string}, string)"/>,
/// <see cref="StreamAuth.Federated(Func{CancellationToken, Task{string}}, CancellationToken)"/> or
/// <see cref="StreamAuth.Federated(Func{CancellationToken, Task{string}}, string, CancellationToken)"/> instead.
/// </para>
/// </remarks>
public sealed class ZerobusArrowStream : IDisposable, IAsyncDisposable
{
    /// <summary>
    /// The <see cref="Exception.Data"/> key that marks a <see cref="ZerobusException"/> from
    /// <see cref="IngestCDataBatch(RecordBatch)"/> or <see cref="IngestCDataBatchAsync(RecordBatch, CancellationToken)"/>
    /// as a pre-export rejection. Its value is <c>true</c>, and the batch stays usable.
    /// </summary>
    /// <remarks>Beta: this API may change in a minor release.</remarks>
    public const string CDataBatchUsableKey = "Zerobus.CDataBatchUsable";

    private readonly StreamLifetime _lifetime;
    // The stats recorder this stream holds one reference to. Null when no stats callback was registered.
    private StreamStatRecorder? _stats;
    // The stream schema for the C Data pre-export check. Null only for test streams, which skip it.
    private readonly ArrowStreamSchema? _schema;

    internal ZerobusArrowStream(IntPtr ptr, StreamStatRecorder? stats = null, ArrowStreamSchema? schema = null)
    {
        _lifetime = new StreamLifetime(this, ptr, NativeArrowInterop.IsClosed, NativeArrowInterop.Close, NativeArrowInterop.CloseAsync, FreeNative, throwDisposeFailure: true);
        _stats = stats;
        _schema = schema;
    }

    // A recreated stream has the source's schema.
    internal ArrowStreamSchema? Schema => _schema;

    internal void RegisterMetrics(string table) => _lifetime.RegisterMetrics(table, "arrow", NativeArrowInterop.GetStats);

    internal string? MetricsTable => _lifetime.MetricsTags?.Table;

    // Frees the native stream, then drops this stream's stats reference. The native free can still
    // run the callback, so the recorder must outlive it.
    private void FreeNative(IntPtr ptr)
    {
        try
        {
            NativeArrowInterop.FreeStream(ptr);
        }
        finally
        {
            var stats = _stats;
            _stats = null;
            stats?.Release();
        }
    }

    /// <summary>
    /// Returns whether the stream has been closed.
    /// </summary>
    /// <remarks>Waits while a close is pending.</remarks>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    /// <exception cref="ZerobusException">A recreate has claimed the stream (InvalidState).</exception>
    public bool IsClosed() => _lifetime.WithReadLock(NativeArrowInterop.IsClosed);

    /// <summary>
    /// (Beta) Returns a snapshot of the stream's counters.
    /// </summary>
    /// <remarks>
    /// <see cref="StreamStats.RecordsInFlight"/> counts rows, not batches: the rows accepted by
    /// ingest and not yet acknowledged. Counting starts when a batch is admitted, not when it
    /// reaches the wire. A partially acknowledged batch counts only its unacknowledged rows.
    /// Each call takes a new snapshot and does not consume data. It does not wait for the
    /// server. It works after <see cref="Close()"/> until the stream is disposed, and waits
    /// while a close is pending. You can call it from any thread during ingest. A stream made
    /// by <c>RecreateStream</c> has its own counters, which start again; its
    /// <see cref="StreamStats.RecordsInFlight"/> includes the replayed rows. This API is Beta
    /// and can change in a minor release.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if the native library cannot read the counters, or a recreate has claimed the
    /// stream (InvalidState).
    /// </exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public StreamStats GetStats() => _lifetime.WithReadLock(NativeArrowInterop.GetStats);

    /// <summary>
    /// Queues one Apache.Arrow record batch and returns its offset. The SDK writes the batch as an
    /// Arrow IPC stream, so the caller can reuse or dispose the batch after this call returns.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>Ingest in a loop, then call <see cref="Flush()"/> once. Do not wait per batch.</para>
    /// </remarks>
    /// <param name="batch">The batch. Its schema must equal the stream schema (names, types, nullability, metadata), and each column's type must match its schema field, including nested child types.</param>
    /// <returns>The logical offset of the queued batch. The batch is not yet durable.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is null.</exception>
    /// <exception cref="ZerobusException">
    /// The batch is invalid or cannot be written as Arrow IPC (<see cref="ZerobusErrorCode.InvalidArgument"/>),
    /// or the stream is closed or failed. An <see cref="ZerobusErrorCode.InvalidSchema"/>
    /// error describes the stream, not the batch; keep the batch.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public long IngestBatch(RecordBatch batch)
    {
        _lifetime.ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        PooledBufferStream ipc;
        try { ipc = ArrowIpc.SerializeBatchPooled(batch); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
        using var buffer = ipc;
        return IngestIpcBatch(ipc.WrittenBytes.AsSpan());
    }

    /// <summary>
    /// Queues one Apache.Arrow record batch without blocking. The task completes with the batch's offset.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>
    /// The SDK writes the batch to a rented buffer before this method returns, so the caller can reuse
    /// or dispose the batch at once. The limits in <see cref="IngestIpcBatchAsync"/> apply: await each
    /// group of N ingest tasks, then flush.
    /// </para>
    /// </remarks>
    /// <param name="batch">The batch. Its schema must equal the stream schema (names, types, nullability, metadata), and each column's type must match its schema field, including nested child types.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with the logical offset of the queued batch.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is null; thrown at the call.</exception>
    /// <exception cref="ZerobusException">
    /// The returned task reports an operation failure, or the batch is invalid or cannot be written as
    /// Arrow IPC (<see cref="ZerobusErrorCode.InvalidArgument"/>). An <see cref="ZerobusErrorCode.InvalidSchema"/>
    /// error describes the stream, not the batch; keep the batch.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops the wait only;
    /// the batch may still be queued, so a retry can send it twice.
    /// </exception>
    public Task<long> IngestBatchAsync(RecordBatch batch, CancellationToken cancellationToken = default) =>
        IngestBatchAsync(batch, ArrayPool<byte>.Shared, cancellationToken);

    // The pool parameter is a test seam: the public overload always rents from the shared pool.
    internal Task<long> IngestBatchAsync(RecordBatch batch, ArrayPool<byte> pool, CancellationToken cancellationToken)
    {
        _lifetime.ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long>(cancellationToken);
        // Like the sync path, write the batch to a rented buffer: the native async ingest decodes
        // the bytes before it returns. A pending close defers that native call until after this
        // method has returned, so the buffer is released inside the call delegate, right after the
        // native ingest has run, and on every path that never reaches it.
        PooledBufferStream ipc;
        try { ipc = ArrowIpc.SerializeBatchPooled(batch, pool); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); return Task.FromException<long>(ex); }
        try
        {
            return _lifetime.RunCancelableAsync(
                ptr =>
                {
                    try { return NativeArrowInterop.IngestBatchAsync(ptr, ipc.WrittenBytes, nameof(IngestBatchAsync)); }
                    finally { ipc.Dispose(); }
                },
                cancellationToken, ipc);
        }
        catch
        {
            // RunCancelableAsync throws synchronously when the stream was disposed in between or
            // the native schedule threw. The delegate may have released the buffer already; a
            // second Dispose is a no-op.
            ipc.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Queues one Apache.Arrow record batch through the Arrow C Data Interface and returns its offset.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>Ingest batches in a loop, then call <see cref="Flush()"/> once.</para>
    /// <para>
    /// When export starts, the call moves the batch buffers. Do not read or reuse the batch after
    /// export. You may dispose the batch after the call, including when it fails. The stream owns the
    /// buffers until acknowledgment, recovery finalization, or stream disposal. The batch must use this
    /// stream's schema. Build it with Apache.Arrow's default native allocator and do not share or
    /// reuse its buffers.
    /// </para>
    /// <para>
    /// A batch that fails the pre-export checks stays usable: no rows, a schema that differs from the
    /// stream schema (names, types, nullability, metadata), a column type or length, buffer ownership,
    /// or buffer sizes. Buffers and children must cover each array's offset and length, including the
    /// last string or list offset. The first string or list offset must be between 0 and the last
    /// offset, and no offset may be less than the one before it. Each non-null dictionary key must be
    /// at least 0 and less than the dictionary length. String values must be valid UTF-8, and no
    /// string offset may point inside a character. A non-nullable field must have no nulls, except
    /// in a struct or fixed-size list child under a null parent row. These checks make one pass over
    /// each offsets, dictionary-key and UTF-8 value buffer, and over the validity bitmap of each
    /// non-nullable field, per batch. Types without a supported size check are rejected; use
    /// IngestBatch.
    /// If the SDK cannot read the stream schema, it skips the schema check; the native ingest then
    /// rejects a mismatch after export, which consumes the batch. After export starts, the batch is
    /// consumed on success and on error, including a native ingest error such as a closed or failed
    /// stream, or an <see cref="ZerobusErrorCode.InvalidArgument"/> from the native import. Keep the
    /// source data to rebuild the batch: a native ingest failure does not queue it or leave it for
    /// replay. Send the rebuilt batch on the new stream after the replayed batches.
    /// </para>
    /// <para>
    /// Beta: a pre-export <see cref="ZerobusException"/> has <see cref="Exception.Data"/>
    /// [<see cref="CDataBatchUsableKey"/>] set to <c>true</c>. The batch stays usable. Errors after
    /// export starts do not have this key.
    /// </para>
    /// </remarks>
    /// <param name="batch">A record batch with the stream schema and exclusively owned native buffers.</param>
    /// <returns>The logical offset of the queued batch. The batch is not yet durable.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is null.</exception>
    /// <exception cref="ZerobusException">
    /// The batch fails the pre-export schema, type, length, ownership, size or layout (offsets,
    /// dictionary keys, UTF-8, nulls in non-nullable fields) checks
    /// (<see cref="ZerobusErrorCode.InvalidArgument"/>, non-retryable; the batch stays usable), the
    /// stream is claimed (<see cref="ZerobusErrorCode.InvalidState"/>; the batch stays usable), or the native
    /// ingest failed after export started, with any code (the batch is consumed).
    /// </exception>
    /// <exception cref="NotSupportedException">The Apache.Arrow version does not expose the ownership state needed for the pre-export check. The batch remains usable.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public long IngestCDataBatch(RecordBatch batch)
    {
        _lifetime.ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        var exportStarted = false;
        try
        {
            _lifetime.ThrowIfClaimed();
            using var handle = _lifetime.WithReadLock();
            // Take the pointer before export: a recreate claim that lands later makes the call throw
            // before any buffer moves. NativeArrowInterop.IngestCDataBatch disposes the export on every path.
            var ptr = _lifetime.GetNativePointerForCall();
            var export = ArrowCDataExport.Create(batch, _schema, out exportStarted);
            return NativeArrowInterop.IngestCDataBatch(ptr, export);
        }
        catch (ZerobusException ex)
        {
            if (!exportStarted) ex.Data[CDataBatchUsableKey] = true;
            _lifetime.RecordError(ex);
            throw;
        }
    }

    /// <summary>
    /// Queues one Apache.Arrow record batch through the Arrow C Data Interface without blocking.
    /// The task completes with the batch's offset.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>
    /// The call moves the batch buffers when export starts. Do not read or reuse the batch after
    /// export. Do not dispose it until the task completes. You may dispose it after the task completes,
    /// including when the task fails or is canceled. The stream owns the buffers until acknowledgment,
    /// recovery finalization, or stream disposal. A batch rejected by a pre-export check (no rows, a
    /// schema that differs from the stream schema, a column type or length, buffer ownership, or buffer
    /// sizes) stays usable. Buffers and children must cover each array's offset and length, including
    /// the last string or list offset. The first string or list offset must be between 0 and the last
    /// offset, and no offset may be less than the one before it. Each non-null dictionary key must be
    /// at least 0 and less than the dictionary length. String values must be valid UTF-8, and no
    /// string offset may point inside a character. A non-nullable field must have no nulls, except
    /// in a struct or fixed-size list child under a null parent row. These checks make one pass over
    /// each offsets, dictionary-key and UTF-8 value buffer, and over the validity bitmap of each
    /// non-nullable field, per batch. Types without a supported size check are rejected; use
    /// IngestBatch.
    /// If the SDK cannot read the stream schema, it skips the schema check; the native ingest then
    /// rejects a mismatch after export, which consumes the batch. The batch must use this stream's
    /// schema. Build it with Apache.Arrow's default native allocator and do not share or reuse its
    /// buffers.
    /// </para>
    /// <para>
    /// Cancellation before export starts does not move the batch. After export starts, cancellation
    /// stops the wait only. A canceled async ingest may or may not be queued, so resending it can
    /// write it twice and skipping it can lose it. Ingest batches in a loop, await the tasks, then
    /// call <see cref="Flush()"/>.
    /// </para>
    /// <para>
    /// The limits in <see cref="IngestIpcBatchAsync"/> apply: each pending call keeps its imported
    /// buffers while it waits for capacity, and <see cref="ArrowStreamConfigurationOptions.MaxInflightBatches"/>
    /// does not bound pending calls. Await each group of N ingest tasks, then flush.
    /// </para>
    /// <para>
    /// After export starts, the batch is consumed on success and on error. After an
    /// <see cref="OperationCanceledException"/>, treat the batch as consumed unless the token was
    /// already canceled when you called. Keep the source data to rebuild it. A canceled async ingest
    /// may or may not be queued, so resending it can write it twice and skipping it can lose it.
    /// </para>
    /// <para>
    /// Beta: a pre-export <see cref="ZerobusException"/> has <see cref="Exception.Data"/>
    /// [<see cref="CDataBatchUsableKey"/>] set to <c>true</c>. The batch stays usable. Errors after
    /// export starts do not have this key.
    /// </para>
    /// </remarks>
    /// <param name="batch">A record batch with the stream schema and exclusively owned native buffers.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <returns>A task that completes with the logical offset of the queued batch.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is null; thrown at the call.</exception>
    /// <exception cref="ZerobusException">
    /// The returned task reports a pre-export schema, type, length, ownership, size or layout
    /// (offsets, dictionary keys, UTF-8, nulls in non-nullable fields) rejection
    /// (<see cref="ZerobusErrorCode.InvalidArgument"/>, non-retryable; the batch stays usable), a
    /// claimed stream (<see cref="ZerobusErrorCode.InvalidState"/>; the batch stays usable), or an operation
    /// failure after export started, with any code, including
    /// <see cref="ZerobusErrorCode.InvalidArgument"/> from the native import (the batch is consumed).
    /// </exception>
    /// <exception cref="NotSupportedException">The Apache.Arrow version does not expose the ownership state needed for the pre-export check. The batch remains usable; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled. A canceled async ingest may or may not be queued, so resending it can write it twice and skipping it can lose it.</exception>
    public Task<long> IngestCDataBatchAsync(RecordBatch batch, CancellationToken cancellationToken = default)
    {
        _lifetime.ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        var exportStarted = false;
        var task = _lifetime.RunCancelableAsync(
            ptr =>
            {
                var export = ArrowCDataExport.Create(batch, _schema, out exportStarted);
                return NativeArrowInterop.IngestCDataBatchAsync(ptr, export, nameof(IngestCDataBatchAsync));
            },
            cancellationToken);
        // The usual path already exported; do not add another task to it. A close wait can still
        // defer export, so mark any pre-export rejection when that task finishes.
        return exportStarted ? task : MarkPreExportRejectionAsync();

        async Task<long> MarkPreExportRejectionAsync()
        {
            try { return await task.ConfigureAwait(false); }
            catch (ZerobusException ex)
            {
                if (!exportStarted) ex.Data[CDataBatchUsableKey] = true;
                throw;
            }
        }
    }

    /// <summary>
    /// Queues one Arrow IPC batch and returns its offset. The bytes are decoded before this call
    /// returns, so the caller can reuse them afterwards.
    /// </summary>
    /// <param name="ipc">An Arrow IPC stream that holds the schema and one record batch.</param>
    /// <returns>The logical offset of the queued batch. The batch is not yet durable.</returns>
    /// <exception cref="ZerobusException">The batch is invalid, or the stream is closed or failed. An <see cref="ZerobusErrorCode.InvalidSchema"/> error describes the stream, not the batch; keep the batch.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public long IngestIpcBatch(ReadOnlySpan<byte> ipc)
    {
        try
        {
            _lifetime.ThrowIfClaimed();
            using var handle = _lifetime.WithReadLock();
            return NativeArrowInterop.IngestBatch(_lifetime.GetNativePointerForCall(), ipc);
        }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <summary>
    /// Queues one Arrow IPC batch without blocking. The task completes with the batch's offset.
    /// </summary>
    /// <param name="ipc">An Arrow IPC stream with the schema and one record batch. Do not change the bytes until the task completes; a pending close can delay decoding.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <remarks>
    /// <see cref="ArrowStreamConfigurationOptions.MaxInflightBatches"/> bounds admitted batches, not
    /// pending calls, and each pending call keeps its decoded batch in memory. Bound your own window:
    /// await each group of N ingest tasks, then flush. Offsets can be assigned in a different order
    /// than the calls. A flush may not include a pending task, so await the tasks before you flush.
    /// </remarks>
    /// <returns>A task that completes with the logical offset of the queued batch.</returns>
    /// <exception cref="ZerobusException">The returned task reports an operation failure. An <see cref="ZerobusErrorCode.InvalidSchema"/> error describes the stream, not the batch; keep the batch.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops the wait only;
    /// the batch may still be queued, so a retry can send it twice.
    /// </exception>
    public Task<long> IngestIpcBatchAsync(ReadOnlyMemory<byte> ipc, CancellationToken cancellationToken = default) =>
        _lifetime.RunCancelableAsync(ptr => NativeArrowInterop.IngestBatchAsync(ptr, ipc, nameof(IngestIpcBatchAsync)), cancellationToken);

    /// <summary>
    /// Waits until the server acknowledges the batch at <paramref name="offset"/>.
    /// </summary>
    /// <param name="offset">An offset returned by an ingest call.</param>
    /// <exception cref="ZerobusException">The wait failed, or the stream was closed or failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public void WaitForOffset(long offset)
    {
        try { _lifetime.WithReadLock(ptr => NativeArrowInterop.WaitForOffset(ptr, offset)); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="WaitForOffset(long)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="offset">An offset returned by an ingest call.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default) =>
        _lifetime.RunCancelableAsync(ptr => NativeArrowInterop.WaitForOffsetAsync(ptr, offset), cancellationToken);

    /// <summary>
    /// Waits until the server acknowledges every batch that has an offset when the flush starts.
    /// </summary>
    /// <remarks>
    /// A flush is sure to include only ingest calls that have returned, or whose task has completed;
    /// a pending task may not be included. Await the ingest tasks before you flush.
    /// </remarks>
    /// <exception cref="ZerobusException">The flush timed out or a batch failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    /// <example>
    /// <code>
    /// foreach (var ipc in batches)
    /// {
    ///     stream.IngestIpcBatch(ipc);
    /// }
    /// stream.Flush();
    /// </code>
    /// </example>
    public void Flush()
    {
        try { _lifetime.WithReadLock(NativeArrowInterop.Flush); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="Flush" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default) =>
        _lifetime.RunCancelableAsync(NativeArrowInterop.FlushAsync, cancellationToken);

    /// <summary>
    /// Gracefully closes the stream after flushing all pending batches.
    /// After close, ingest APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedIpcBatches"/>).
    /// </summary>
    /// <remarks>
    /// If the stream already failed in the background, close reports that failure.
    /// This method does not free native resources. Call <see cref="Dispose()"/>
    /// after you have finished any recovery operations. Later close calls join the same operation.
    /// Once a caller receives a close failure, a later close retries the idempotent native close,
    /// even if the stream already reports closed. Callers already waiting for the failed close
    /// still receive its failure. Other calls on the stream
    /// wait for a pending close; <c>CloseAsync</c> also blocks the caller thread until running sync
    /// calls return. If the stream is disposed during that wait, an async call's task reports
    /// <see cref="ObjectDisposedException"/>.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails.
    /// </exception>
    public void Close()
    {
        try { _lifetime.Close(); }
        catch (ZerobusException ex) { _lifetime.RecordError(ex); throw; }
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default) => _lifetime.CloseAsync(cancellationToken);

    /// <summary>
    /// Returns the unacknowledged batches of a closed or failed stream, each as a self-contained
    /// Arrow IPC stream (schema and one batch).
    /// </summary>
    /// <remarks>
    /// To send them again, use <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/>, or create
    /// a new stream and call <see cref="IngestIpcBatch"/> for each batch. Use one path, not both,
    /// or the batches are sent twice. Then resume at the sync ingest call (<see cref="IngestBatch"/>
    /// or <see cref="IngestIpcBatch"/>) that threw, and resend the batch of each async ingest
    /// (<see cref="IngestBatchAsync(RecordBatch, CancellationToken)"/> or
    /// <see cref="IngestIpcBatchAsync"/>) whose task faulted: neither was queued. A canceled async
    /// ingest may or may not be queued, so resending it can write it twice and skipping it can lose
    /// it. Batches stored before the failure can be written twice. Beta: if the stream ingested
    /// batches with <see cref="IngestCDataBatch"/> or <see cref="IngestCDataBatchAsync"/>,
    /// <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/> fails with a non-retryable
    /// <see cref="ZerobusErrorCode.InvalidArgument"/>, so send the batches to a new stream instead.
    /// </remarks>
    /// <returns>The batches. Empty when none are unacknowledged.</returns>
    /// <exception cref="ZerobusException">
    /// The batches could not be read. An open stream gives <see cref="ZerobusErrorCode.InvalidState"/>.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public byte[][] GetUnackedIpcBatches() => _lifetime.WithReadLock(NativeArrowInterop.GetUnackedBatches);

    /// <inheritdoc cref="GetUnackedIpcBatches" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<byte[][]> GetUnackedIpcBatchesAsync(CancellationToken cancellationToken = default) =>
        GetUnackedIpcBatchesAsync(nameof(GetUnackedIpcBatchesAsync), cancellationToken);

    // The feature is the public method name that a missing-export error reports.
    private Task<byte[][]> GetUnackedIpcBatchesAsync(string feature, CancellationToken cancellationToken) =>
        _lifetime.RunCancelableAsync(ptr => NativeArrowInterop.GetUnackedBatchesAsync(ptr, feature), cancellationToken, countErrors: false);

    /// <summary>
    /// Returns the unacknowledged batches of a closed or failed stream as Apache.Arrow record batches.
    /// </summary>
    /// <remarks>
    /// <para>Beta: this API may change in a minor release.</para>
    /// <para>
    /// The caller owns the returned batches and must dispose each one. If an entry cannot be read,
    /// call <see cref="GetUnackedIpcBatches()"/> for the raw bytes. To send the batches again, use
    /// <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/>, which replays the native IPC bytes
    /// even when an entry cannot be read, or create a new stream and call <see cref="IngestBatch"/> for
    /// each. Use one path, not both, or the batches are sent twice. Then resume at the sync ingest call
    /// (<see cref="IngestBatch"/> or <see cref="IngestIpcBatch"/>) that threw, and resend the batch
    /// of each async ingest (<see cref="IngestBatchAsync(RecordBatch, CancellationToken)"/> or
    /// <see cref="IngestIpcBatchAsync"/>) whose task faulted: neither was queued. A canceled async
    /// ingest may or may not be queued, so resending it can write it twice and skipping it can lose
    /// it. Batches that reached the server before the failure can be written twice by the replay.
    /// </para>
    /// <para>Beta: if the stream ingested batches with <see cref="IngestCDataBatch"/> or
    /// <see cref="IngestCDataBatchAsync"/>, <see cref="ZerobusSdk.RecreateStream(ZerobusArrowStream)"/>
    /// fails with a non-retryable <see cref="ZerobusErrorCode.InvalidArgument"/>, so send the batches
    /// to a new stream instead.</para>
    /// </remarks>
    /// <returns>The batches. Empty when none are unacknowledged.</returns>
    /// <exception cref="ZerobusException">
    /// The batches could not be read. An open stream gives <see cref="ZerobusErrorCode.InvalidState"/>.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public RecordBatch[] GetUnackedBatches() => ToBatches(GetUnackedIpcBatches());

    /// <inheritdoc cref="GetUnackedBatches" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<RecordBatch[]> GetUnackedBatchesAsync(CancellationToken cancellationToken = default) =>
        ToBatchesAsync(GetUnackedIpcBatchesAsync(nameof(GetUnackedBatchesAsync), cancellationToken));

    private static async Task<RecordBatch[]> ToBatchesAsync(Task<byte[][]> ipcBatches) =>
        ToBatches(await ipcBatches.ConfigureAwait(false));

    internal static RecordBatch[] ToBatches(byte[][] ipcBatches)
    {
        var batches = new RecordBatch[ipcBatches.Length];
        try
        {
            // Each entry holds one batch; fail rather than drop an entry that has none.
            for (var i = 0; i < ipcBatches.Length; i++)
            {
                RecordBatch? batch;
                try { batch = ArrowIpc.DeserializeBatch(ipcBatches[i]); }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    throw new ZerobusException(
                        $"An unacknowledged Arrow IPC stream could not be read: {e.Message}",
                        isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null, e);
                }
                batches[i] = batch ?? throw new ZerobusException(
                    "An unacknowledged Arrow IPC stream holds no record batch.",
                    isRetryable: false, ZerobusErrorCode.InvalidArgument, grpcCode: null);
            }
            return batches;
        }
        catch
        {
            foreach (var batch in batches) batch?.Dispose();
            throw;
        }
    }


    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>After a canceled flush, disposal can wait about twice FlushTimeout
    /// (about ten minutes with the default timeout), because close flushes again. If every close wait was
    /// canceled, or the stream failed in the background and was not closed, disposal reports
    /// that failure after freeing the stream. A stream that ingested C Data batches must be disposed
    /// explicitly: freeing it waits for native shutdown with no timeout, and a leaked one can hold the
    /// finalizer thread in that wait.</remarks>
    public void Dispose() => _lifetime.Dispose(true);

    /// <inheritdoc cref="Dispose()" path="/summary"/>
    /// <remarks>Waits asynchronously for canceled async native operations. Otherwise as <see cref="Dispose()"/>.</remarks>
    /// <exception cref="ZerobusException">The returned value task reports a close failure, unless an earlier close already threw the same error.</exception>
    public ValueTask DisposeAsync() => _lifetime.DisposeAsync();

    /// <summary>Frees leaked memory without close, which can block and invoke callbacks on native threads.</summary>
    /// <remarks>For a stream that ingested C Data batches, the native free waits for shutdown with no
    /// timeout, so this finalizer can block the finalizer thread. Dispose such a stream explicitly.</remarks>
    ~ZerobusArrowStream()
    {
        _lifetime?.Dispose(false);
    }

    internal void ValidateNotDisposed() => _lifetime.ThrowIfDisposed();

    internal void ClaimRecreate() => _lifetime.ClaimRecreate();

    internal Task ClaimRecreateAsync(CancellationToken token) => _lifetime.ClaimRecreateAsync(token);

    internal void ReleaseRecreate() => _lifetime.ReleaseRecreate();

    internal T WithRecreateOperation<T>(Func<IntPtr, T> call) => _lifetime.WithRecreateOperation(call);

    internal Task<T> WithRecreateOperationAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken token) =>
        _lifetime.WithRecreateOperationAsync(call, token);

    // Takes the reference that AcquireRecorderForRecreate added for this recreate.
    internal void AdoptRecreatedPointer(IntPtr ptr, StreamStatRecorder? stats)
    {
        _stats = stats;
        _lifetime.AdoptRecreatedPointer(ptr);
    }

    // Adds a reference for a native recreate of this stream. A pending recreate uses the user data
    // until it reports its result, even if the source is freed meanwhile. Call it under the lifetime
    // lock that keeps the source handle open.
    internal StreamStatRecorder? AcquireRecorderForRecreate()
    {
        var stats = _stats;
        stats?.AddRef();
        return stats;
    }

    internal void FinishRecreate() => _lifetime.FinishRecreate();

}
