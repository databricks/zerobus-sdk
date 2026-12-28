using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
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
/// <see cref="StreamAuth.OAuth(string, string)"/>, <see cref="StreamAuth.Headers(IHeadersProvider)"/>,
/// <see cref="StreamAuth.Federated(Func{string})"/> or <see cref="StreamAuth.Federated(Func{string}, string)"/> instead.
/// </para>
/// </remarks>
public sealed class ZerobusArrowStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private int _recreateClaimed;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);
    private readonly object _drainLock = new();
    private Task? _pendingClose;
    private List<Task>? _closeWaits;
    // The stats recorder this stream holds one reference to. Null when no stats callback was registered.
    private StreamStatRecorder? _stats;

    internal ZerobusArrowStream(IntPtr ptr, StreamStatRecorder? stats = null)
    {
        _ptr = ptr;
        _stats = stats;
    }

    /// <summary>
    /// Returns whether the stream has been closed.
    /// </summary>
    /// <remarks>Waits while a close is pending.</remarks>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    /// <exception cref="ZerobusException">A recreate has claimed the stream (InvalidState).</exception>
    public bool IsClosed() => WithReadLock(NativeArrowInterop.IsClosed);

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
    public StreamStats GetStats() => WithReadLock(NativeArrowInterop.GetStats);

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
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        using var ipc = ArrowIpc.SerializeBatchPooled(batch);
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
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long>(cancellationToken);
        // Like the sync path, write the batch to a rented buffer: the native async ingest decodes
        // the bytes before it returns. A pending close defers that native call until after this
        // method has returned, so the buffer is released inside the call delegate, right after the
        // native ingest has run, and on every path that never reaches it.
        PooledBufferStream ipc;
        try { ipc = ArrowIpc.SerializeBatchPooled(batch, pool); }
        catch (ZerobusException ex) { return Task.FromException<long>(ex); }
        try
        {
            return RunAsync(
                ptr =>
                {
                    try { return NativeArrowInterop.IngestBatchAsync(ptr, ipc.WrittenBytes, nameof(IngestBatchAsync)); }
                    finally { ipc.Dispose(); }
                },
                cancellationToken, ipc);
        }
        catch
        {
            // RunAsync throws synchronously when the stream was disposed in between or the native
            // schedule threw. The delegate may have released the buffer already; a second Dispose
            // is a no-op.
            ipc.Dispose();
            throw;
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
        ThrowIfClaimed();
        using var handle = WithReadLock();
        return NativeArrowInterop.IngestBatch(GetNativePointerForCall(), ipc);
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
        RunAsync(ptr => NativeArrowInterop.IngestBatchAsync(ptr, ipc, nameof(IngestIpcBatchAsync)), cancellationToken);

    /// <summary>
    /// Waits until the server acknowledges the batch at <paramref name="offset"/>.
    /// </summary>
    /// <param name="offset">An offset returned by an ingest call.</param>
    /// <exception cref="ZerobusException">The wait failed, or the stream was closed or failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public void WaitForOffset(long offset) => WithReadLock(ptr => NativeArrowInterop.WaitForOffset(ptr, offset));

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
    public void Flush() => WithReadLock(NativeArrowInterop.Flush);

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
        ThrowIfClaimed();
        StartClose(CancellationToken.None, synchronous: true).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        // Before the write lock, so a claimed stream does not block the caller thread.
        if (Volatile.Read(ref _recreateClaimed) != 0)
            return Task.FromException(ClaimedError());
        return StartClose(cancellationToken);
    }

    private Task StartClose(CancellationToken cancellationToken, bool synchronous = false)
    {
        TaskCompletionSource? completion = null;
        IntPtr ptr = IntPtr.Zero;
        Task pending;
        Task wait;
        _lifetimeLock.EnterWriteLock();
        try
        {
            if (!synchronous && cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
            ptr = GetNativePointerForCall();
            pending = _pendingClose!;
            if (pending is { IsCompleted: true } && IsCloseObserved(pending))
            {
                // A close that failed before the native close ran left the stream open: try again.
                if (!pending.IsFaulted || NativeArrowInterop.IsClosed(ptr))
                    return Task.CompletedTask;
                pending = null!;
            }
            if (pending is null)
            {
                // Each attempt carries its own observed flag, so a late waiter marks only the attempt it joined.
                completion = new(new StrongBox<int>(), TaskCreationOptions.RunContinuationsAsynchronously);
                pending = completion.Task;
                Volatile.Write(ref _pendingClose, pending);
            }
            if (synchronous && completion is not null)
                wait = pending;
            else
            {
                wait = ObserveCloseAsync(pending, cancellationToken);
                _closeWaits ??= [];
                _closeWaits.RemoveAll(static task => task.IsCompleted);
                _closeWaits.Add(wait);
            }
        }
        catch (ZerobusException ex) when (!synchronous) { return Task.FromException(ex); }
        finally { _lifetimeLock.ExitWriteLock(); }

        if (completion is not null)
        {
            if (synchronous) RunClose(ptr, completion);
            else _ = RunCloseAsync(ptr, completion);
        }
        return wait;
    }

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
    /// it. Batches stored before the failure can be written twice.
    /// </remarks>
    /// <returns>The batches. Empty when none are unacknowledged.</returns>
    /// <exception cref="ZerobusException">
    /// The batches could not be read. An open stream gives <see cref="ZerobusErrorCode.InvalidState"/>.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed.</exception>
    public byte[][] GetUnackedIpcBatches() => WithReadLock(NativeArrowInterop.GetUnackedBatches);

    /// <inheritdoc cref="GetUnackedIpcBatches" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task after a close wait.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<byte[][]> GetUnackedIpcBatchesAsync(CancellationToken cancellationToken = default) =>
        GetUnackedIpcBatchesAsync(nameof(GetUnackedIpcBatchesAsync), cancellationToken);

    // The feature is the public method name that a missing-export error reports.
    private Task<byte[][]> GetUnackedIpcBatchesAsync(string feature, CancellationToken cancellationToken) =>
        RunAsync(ptr => NativeArrowInterop.GetUnackedBatchesAsync(ptr, feature), cancellationToken);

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

    private void RunClose(IntPtr ptr, TaskCompletionSource completion)
    {
        try
        {
            _asyncOperationsDrained.Wait();
            BeginAsyncOperation();
            // Close even a stream that is already closed: a stream that failed in the background
            // reports its stored failure here.
            try { NativeArrowInterop.Close(ptr); }
            finally { EndAsyncOperation(); }
            MarkCloseObserved(completion.Task);
            completion.TrySetResult();
        }
        catch (Exception ex)
        {
            MarkCloseObserved(completion.Task);
            completion.TrySetException(ex);
        }
    }

    private async Task RunCloseAsync(IntPtr ptr, TaskCompletionSource completion)
    {
        try
        {
            await WaitForDrainAsync().ConfigureAwait(false);
            BeginAsyncOperation();
            try { await NativeArrowInterop.CloseAsync(ptr).ConfigureAwait(false); }
            finally { EndAsyncOperation(); }
            completion.TrySetResult();
        }
        catch (Exception ex) { completion.TrySetException(ex); }
    }

    private async Task ObserveCloseAsync(Task pending, CancellationToken token)
    {
        var wait = WithCancellation(pending, token);
        try { await wait.ConfigureAwait(false); }
        finally
        {
            if (!wait.IsCanceled)
                MarkCloseObserved(pending);
        }
    }

    private static void MarkCloseObserved(Task attempt) => Volatile.Write(ref ((StrongBox<int>)attempt.AsyncState!).Value, 1);

    private static bool IsCloseObserved(Task attempt) => Volatile.Read(ref ((StrongBox<int>)attempt.AsyncState!).Value) != 0;

    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>After a canceled flush, disposal can wait about twice FlushTimeout
    /// (about ten minutes with the default timeout), because close flushes again. If every close wait was
    /// canceled, or the stream failed in the background and was not closed, disposal reports
    /// that failure after freeing the stream.</remarks>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc cref="Dispose()" path="/summary"/>
    /// <remarks>Waits asynchronously for canceled async native operations. Otherwise as <see cref="Dispose()"/>.</remarks>
    /// <exception cref="ZerobusException">The returned value task reports a close failure.</exception>
    public async ValueTask DisposeAsync()
    {
        if (!BeginDispose()) return;
        IntPtr ptr = IntPtr.Zero;
        var shouldClose = false;
        Exception? closeError = await UnobservedCloseErrorAsync().ConfigureAwait(false);
        await WaitForDrainAsync().ConfigureAwait(false);
        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero) return;
            shouldClose = NeedsClose(ptr);
        }

        if (shouldClose)
        {
            try { await NativeArrowInterop.CloseAsync(ptr).ConfigureAwait(false); }
            catch (Exception ex) { closeError ??= ex; }
        }
        FreeNative(ptr);
        GC.SuppressFinalize(this);
        if (closeError is not null)
            ExceptionDispatchInfo.Capture(closeError).Throw();
    }

    private void Dispose(bool disposing)
    {
        if (!BeginDispose()) return;
        Exception? closeError = UnobservedCloseErrorAsync().GetAwaiter().GetResult();
        using var handle = WithWriteLock();
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr == IntPtr.Zero) return;
        if (disposing && NeedsClose(ptr))
        {
            try { NativeArrowInterop.Close(ptr); }
            catch (Exception ex) { closeError ??= ex; }
        }
        FreeNative(ptr);
        if (disposing && closeError is not null)
            ExceptionDispatchInfo.Capture(closeError).Throw();
    }

    // With no close attempt, close even a closed stream, so a background failure is reported.
    private bool NeedsClose(IntPtr ptr) =>
        Volatile.Read(ref _pendingClose) is null || !NativeArrowInterop.IsClosed(ptr);

    private bool BeginDispose()
    {
        _lifetimeLock.EnterWriteLock();
        try { return Interlocked.CompareExchange(ref _disposed, 1, 0) == 0; }
        finally { _lifetimeLock.ExitWriteLock(); }
    }

    private async Task<Exception?> UnobservedCloseErrorAsync()
    {
        var pending = Volatile.Read(ref _pendingClose);
        if (pending is null) return null;
        Exception? error = null;
        try { await pending.ConfigureAwait(false); }
        catch (Exception ex) { error = ex; }
        // Let the close waits registered before dispose update the observed flag first.
        if (_closeWaits is not null)
        {
            try { await Task.WhenAll(_closeWaits).ConfigureAwait(false); } catch { }
        }
        return IsCloseObserved(pending) ? null : error;
    }

    private async Task WaitForDrainAsync(CancellationToken token = default)
    {
        if (_asyncOperationsDrained.IsSet) return;
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registration = ThreadPool.RegisterWaitForSingleObject(_asyncOperationsDrained.WaitHandle,
            static (state, _) => ((TaskCompletionSource)state!).TrySetResult(),
            completion, Timeout.Infinite, executeOnlyOnce: true);
        try { await completion.Task.WaitAsync(token).ConfigureAwait(false); }
        finally { registration.Unregister(null); }
    }

    /// <summary>Frees leaked memory without close, which can block and invoke callbacks on native threads.</summary>
    ~ZerobusArrowStream()
    {
        Dispose(false);
    }

    internal void ValidateNotDisposed() => ThrowIfDisposed();

    // Block new operations while recreation snapshots and replays the closed source.
    internal void ClaimRecreate()
    {
        ClaimRecreateFlag();
        try { RecreateBarrier(); }
        catch { ReleaseRecreate(); throw; }
    }

    internal async Task ClaimRecreateAsync(CancellationToken token)
    {
        ClaimRecreateFlag();
        Task barrier;
        try { barrier = Task.Run(RecreateBarrier); }
        catch { ReleaseRecreate(); throw; }
        try { await barrier.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Keep the claim until the abandoned barrier has finished.
            _ = ReleaseAfterBarrierAsync(barrier);
            throw;
        }
        catch { ReleaseRecreate(); throw; }
    }

    private async Task ReleaseAfterBarrierAsync(Task barrier)
    {
        try { await barrier.ConfigureAwait(false); }
        catch { /* The canceled caller no longer observes the barrier. */ }
        finally { ReleaseRecreate(); }
    }

    private void ClaimRecreateFlag()
    {
        ThrowIfDisposed();
        // Claim first, so a second recreate fails at once instead of waiting for the lock.
        if (Interlocked.CompareExchange(ref _recreateClaimed, 1, 0) != 0)
            throw ClaimedError();
    }

    private static ZerobusException ClaimedError() =>
        new("The source stream is already claimed for recreation.",
            isRetryable: false, ZerobusErrorCode.InvalidState, null);

    private void RecreateBarrier()
    {
        // Enter and exit on the same thread. Calls before the claim finish at this barrier.
        _lifetimeLock.EnterWriteLock();
        try { ThrowIfDisposed(); }
        finally { _lifetimeLock.ExitWriteLock(); }
    }

    internal void ReleaseRecreate() => Volatile.Write(ref _recreateClaimed, 0);

    internal T WithRecreateOperation<T>(Func<IntPtr, T> call)
    {
        using var handle = WithReadLock();
        _asyncOperationsDrained.Wait();
        return call(GetNativePointerForCall(allowRecreate: true));
    }

    internal async Task<T> WithRecreateOperationAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken token)
    {
        var pending = Volatile.Read(ref _pendingClose);
        if (pending is not null)
        {
            try { await pending.WaitAsync(token).ConfigureAwait(false); }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { throw; }
            catch { /* Recreate a failed or closed stream. */ }
        }
        await WaitForDrainAsync(token).ConfigureAwait(false);
        return await WithReadLockAsync(call, token, allowRecreate: true).ConfigureAwait(false);
    }

    // Takes the reference that AcquireRecorderForRecreate added for this recreate.
    internal void AdoptRecreatedPointer(IntPtr ptr, StreamStatRecorder? stats)
    {
        _ptr = ptr;
        _stats = stats;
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

    internal void FinishRecreate()
    {
        ObjectDisposedException.ThrowIf(!BeginDispose(), this);
        var pending = Volatile.Read(ref _pendingClose);
        if (pending is not null)
        {
            try { pending.GetAwaiter().GetResult(); } catch { }
        }
        using var handle = WithWriteLock();
        var oldPtr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (oldPtr != IntPtr.Zero) FreeNative(oldPtr);
        GC.SuppressFinalize(this);
    }

    // Frees the native stream, then drops this stream's stats reference. The native free can still
    // run the callback, so the recorder must outlive it.
    private void FreeNative(IntPtr ptr)
    {
        var stats = _stats;
        _stats = null;
        try { NativeArrowInterop.FreeStream(ptr); }
        finally { stats?.Release(); }
    }

    private IntPtr GetNativePointerForCall(bool allowRecreate = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (!allowRecreate && Volatile.Read(ref _recreateClaimed) != 0)
            throw ClaimedError();
        var ptr = _ptr;
        ObjectDisposedException.ThrowIf(ptr == IntPtr.Zero, this);
        return ptr;
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed != 0, this);

    // Fails at once instead of waiting behind the recreate barrier; the check under
    // the lock still covers a claim made after this read.
    private void ThrowIfClaimed()
    {
        ThrowIfDisposed();
        if (Volatile.Read(ref _recreateClaimed) != 0)
            throw ClaimedError();
    }

    private Task<T> RunAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken, IDisposable? lease = null)
    {
        try
        {
            ThrowIfDisposed();
            if (cancellationToken.IsCancellationRequested)
            {
                // The call delegate never runs, so release the caller's lease here.
                lease?.Dispose();
                return Task.FromCanceled<T>(cancellationToken);
            }
            // Fail at once instead of waiting behind the recreate barrier; the check under
            // the lock still covers a claim made after this read.
            if (Volatile.Read(ref _recreateClaimed) != 0)
            {
                lease?.Dispose();
                return Task.FromException<T>(ClaimedError());
            }
        }
        catch
        {
            // The call delegate never ran, so the caller's lease would leak.
            lease?.Dispose();
            throw;
        }
        return WithReadLockAsync(call, cancellationToken, lease);
    }

    private Task RunAsync(Func<IntPtr, Task> call, CancellationToken token) =>
        RunAsync(async ptr => { await call(ptr).ConfigureAwait(false); return true; }, token);

    private static Task<T> WithCancellation<T>(Task<T> task, CancellationToken token) =>
        token.CanBeCanceled ? WaitObservedAsync(task, token) : task;

    private static Task WithCancellation(Task task, CancellationToken token) =>
        token.CanBeCanceled ? WaitObservedAsync(task, token) : task;

    private static async Task<T> WaitObservedAsync<T>(Task<T> task, CancellationToken token)
    {
        try { return await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { ObserveFault(task); throw; }
    }

    // Observes the abandoned task only after a canceled wait, as ZerobusStream does.
    private static async Task WaitObservedAsync(Task task, CancellationToken token)
    {
        try { await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { ObserveFault(task); throw; }
    }

    private static void ObserveFault(Task task)
    {
        _ = task.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        ThrowIfClaimed();
        using var handle = WithReadLock();
        return call(GetNativePointerForCall());
    }

    private void WithReadLock(Action<IntPtr> call)
    {
        ThrowIfClaimed();
        using var handle = WithReadLock();
        call(GetNativePointerForCall());
    }

    // The lease holds a resource (an ingest's rented buffer) that the call delegate releases; the
    // paths below that never invoke the delegate must release it too.
    private Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken, IDisposable? lease = null, bool allowRecreate = false)
    {
        _lifetimeLock.EnterReadLock();
        try
        {
            IntPtr ptr;
            try { ptr = GetNativePointerForCall(allowRecreate); }
            catch (ZerobusException ex) { lease?.Dispose(); return Task.FromException<T>(ex); }
            catch { lease?.Dispose(); throw; }
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, lease);
            // Checked under the lock, so a cancel during a close wait starts no native call.
            if (cancellationToken.IsCancellationRequested)
            {
                lease?.Dispose();
                return Task.FromCanceled<T>(cancellationToken);
            }
            BeginAsyncOperation();
            Task<T> task;
            try { task = CompleteAsyncOperation(call(ptr)); }
            catch (ZerobusException ex) { EndAsyncOperation(); return Task.FromException<T>(ex); }
            catch { EndAsyncOperation(); throw; }
            return allowRecreate ? task : WithCancellation(task, cancellationToken);
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    private async Task<T> AfterCloseAsync<T>(Task pending, Func<IntPtr, Task<T>> call, CancellationToken cancellationToken, IDisposable? lease)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The wait was canceled, so the call delegate never ran and would leak the lease.
            lease?.Dispose();
            throw;
        }
        catch { /* run against the closed stream */ }
        return await WithReadLockAsync(call, cancellationToken, lease).ConfigureAwait(false);
    }

    private LockHandle WithReadLock()
    {
        while (true)
        {
            _lifetimeLock.EnterReadLock();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is null || pending.IsCompleted)
                return new LockHandle(_lifetimeLock, write: false);
            _lifetimeLock.ExitReadLock();
            try { pending.GetAwaiter().GetResult(); } catch { /* run against the closed stream */ }
        }
    }

    private LockHandle WithWriteLock()
    {
        _lifetimeLock.EnterWriteLock();
        _asyncOperationsDrained.Wait();
        return new LockHandle(_lifetimeLock, write: true);
    }

    private void BeginAsyncOperation()
    {
        if (Interlocked.Increment(ref _inflightAsyncOperations) == 1)
        {
            lock (_drainLock)
            {
                if (Volatile.Read(ref _inflightAsyncOperations) > 0)
                    _asyncOperationsDrained.Reset();
            }
        }
    }

    private void EndAsyncOperation()
    {
        if (Interlocked.Decrement(ref _inflightAsyncOperations) == 0)
        {
            lock (_drainLock)
            {
                if (Volatile.Read(ref _inflightAsyncOperations) == 0)
                    _asyncOperationsDrained.Set();
            }
        }
    }

    private async Task<T> CompleteAsyncOperation<T>(Task<T> task)
    {
        try { return await task.ConfigureAwait(false); }
        finally { EndAsyncOperation(); }
    }

    private readonly struct LockHandle(ReaderWriterLockSlim handle, bool write) : IDisposable
    {
        public void Dispose() { if (write) handle.ExitWriteLock(); else handle.ExitReadLock(); }
    }
}
