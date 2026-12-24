using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// An Arrow Flight stream that ingests Arrow IPC record batches.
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
/// <see cref="GetUnackedIpcBatches()"/> before disposing, which frees unacknowledged batches.
/// </para>
/// <para>
/// Arrow streams reject <see cref="StreamAuth.PersonalAccessToken(string)"/> with a non-retryable
/// <see cref="ZerobusException"/> (<see cref="ZerobusErrorCode.InvalidArgument"/>). Use
/// <see cref="StreamAuth.OAuth(string, string)"/>, <see cref="StreamAuth.Headers(IHeadersProvider)"/>,
/// <see cref="StreamAuth.Federated(Func{string})"/> or <see cref="StreamAuth.Federated(Func{string}, string)"/> instead.
/// </para>
/// </remarks>
public sealed class ZerobusArrowStream : IDisposable, IAsyncDisposable
{
    private readonly StreamLifetime _lifetime;

    internal ZerobusArrowStream(IntPtr ptr)
    {
        _lifetime = new StreamLifetime(this, ptr, NativeArrowInterop.IsClosed, NativeArrowInterop.Close, NativeArrowInterop.CloseAsync, NativeArrowInterop.FreeStream, true);
    }

    /// <summary>
    /// Returns whether the stream has been closed.
    /// </summary>
    /// <remarks>Waits while a close is pending.</remarks>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public bool IsClosed() => _lifetime.WithReadLock(NativeArrowInterop.IsClosed);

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
        using var handle = _lifetime.WithReadLock();
        return NativeArrowInterop.IngestBatch(_lifetime.GetNativePointerForCall(), ipc);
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
        RunAsync(ptr => NativeArrowInterop.IngestBatchAsync(ptr, ipc), cancellationToken);

    /// <summary>
    /// Waits until the server acknowledges the batch at <paramref name="offset"/>.
    /// </summary>
    /// <param name="offset">An offset returned by an ingest call.</param>
    /// <exception cref="ZerobusException">The wait failed, or the stream was closed or failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public void WaitForOffset(long offset) => _lifetime.WithReadLock(ptr => NativeArrowInterop.WaitForOffset(ptr, offset));

    /// <inheritdoc cref="WaitForOffset(long)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="offset">An offset returned by an ingest call.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default) =>
        RunAsync(ptr => NativeArrowInterop.WaitForOffsetAsync(ptr, offset), cancellationToken);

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
    public void Flush() => _lifetime.WithReadLock(NativeArrowInterop.Flush);

    /// <inheritdoc cref="Flush" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default) =>
        RunAsync(NativeArrowInterop.FlushAsync, cancellationToken);

    /// <summary>
    /// Gracefully closes the stream after flushing all pending batches.
    /// After close, ingest APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedIpcBatches"/>).
    /// </summary>
    /// <remarks>
    /// If the stream already failed in the background, close reports that failure.
    /// This method does not free native resources. Call <see cref="Dispose()"/>
    /// after you have finished any recovery operations. Later close calls join the same operation.
    /// Once a caller receives a close failure, later close calls succeed, unless that close failed
    /// before the native close ran and the stream is still open: then a later close tries again.
    /// Callers already waiting for that close still receive its failure. Other calls on the stream
    /// wait for a pending close; <c>CloseAsync</c> also blocks the caller thread until running sync
    /// calls return. If the stream is disposed during that wait, an async call's task reports
    /// <see cref="ObjectDisposedException"/>.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails.
    /// </exception>
    public void Close()
    {
        _lifetime.ThrowIfDisposed();
        _lifetime.StartClose(CancellationToken.None, synchronous: true).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        _lifetime.ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return _lifetime.StartClose(cancellationToken);
    }

    /// <summary>
    /// Returns the unacknowledged batches of a closed or failed stream, each as a self-contained
    /// Arrow IPC stream (schema and one batch).
    /// </summary>
    /// <remarks>
    /// To send them again, create a new stream and call <see cref="IngestIpcBatch"/> for each batch.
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
        RunAsync(NativeArrowInterop.GetUnackedBatchesAsync, cancellationToken);

    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>After a canceled flush, disposal can wait about twice FlushTimeout
    /// (about ten minutes with the default timeout), because close flushes again. If every close wait was
    /// canceled, or the stream failed in the background and was not closed, disposal reports
    /// that failure after freeing the stream.</remarks>
    public void Dispose()
    {
        _lifetime.Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc cref="Dispose()" path="/summary"/>
    /// <remarks>Waits asynchronously for canceled async native operations. Otherwise as <see cref="Dispose()"/>.</remarks>
    /// <exception cref="ZerobusException">The returned value task reports a close failure.</exception>
    public ValueTask DisposeAsync() => _lifetime.DisposeAsync();

    /// <summary>Frees leaked memory without close, which can block and invoke callbacks on native threads.</summary>
    ~ZerobusArrowStream()
    {
        _lifetime.Dispose(false);
    }

    private Task<T> RunAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken)
    {
        _lifetime.ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<T>(cancellationToken);
        return _lifetime.WithReadLockAsync(call, cancellationToken, cancelResultWait: true);
    }

    private Task RunAsync(Func<IntPtr, Task> call, CancellationToken token) =>
        RunAsync(async ptr => { await call(ptr).ConfigureAwait(false); return true; }, token);

}
