using Apache.Arrow;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>An Arrow Flight stream. Ingest batches in a loop, then call <see cref="Flush"/>.</summary>
/// <remarks>
/// Close keeps the native stream available for unacknowledged batch inspection. Dispose it when finished.
/// Cancellation of a read or wait stops waiting. Ingestion and close honor cancellation before submission,
/// then report the native outcome so the caller knows which batches were accepted.
/// </remarks>
public sealed partial class ZerobusArrowStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private int _closed;
    private readonly ReaderWriterLockSlim _lifetime = new();
    private readonly object _asyncLock = new();
    private readonly object _closeLock = new();
    private readonly ManualResetEventSlim _drained = new(true);
    private int _inflight;
    private Task? _closeTask;
    private Task? _disposeTask;

    internal ZerobusArrowStream() { }
    internal void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
    internal void Initialize(IntPtr ptr) => _ptr = ptr;
    internal void Detach(IntPtr ptr) => Interlocked.CompareExchange(ref _ptr, IntPtr.Zero, ptr);

    internal T WithRecreateLock<T>(Func<IntPtr, T> operation) => WithReadLock(operation);
    internal Task<T> WithRecreateLockAsync<T>(Func<IntPtr, Task<T>> operation) => WithReadLockAsync(operation);

    /// <summary>Reads local stream statistics without waiting for acknowledgements or clearing errors.</summary>
    public StreamStats GetStats() => WithReadLock(static ptr => StreamStats.Read(ptr, arrow: true));

    /// <summary>Returns whether the stream has been closed.</summary>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public bool IsClosed() => WithReadLock(ptr => Volatile.Read(ref _closed) != 0 || NativeInterop.ArrowIsClosed(ptr));

    /// <inheritdoc cref="IsClosed"/>
    public Task<bool> IsClosedAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<bool>(cancellationToken);
        try { return Task.FromResult(IsClosed()); }
        catch (Exception ex) { return Task.FromException<bool>(ex); }
    }

    /// <summary>Ingests a self-contained Arrow IPC stream with exactly one batch and returns its offset.</summary>
    /// <remarks>Ingest multiple batches, then call <see cref="Flush"/> once to await acknowledgment.</remarks>
    /// <exception cref="ZerobusException">The stream is closed or ingestion failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public long IngestIpcBatch(ReadOnlySpan<byte> payload)
    {
        _lifetime.EnterReadLock();
        try { return NativeInterop.ArrowIngestIpc(GetPointer(send: true), payload); }
        finally { _lifetime.ExitReadLock(); GC.KeepAlive(this); }
    }

    /// <inheritdoc cref="IngestIpcBatch(ReadOnlySpan{byte})"/>
    /// <exception cref="ArgumentNullException">The payload is null.</exception>
    public long IngestIpcBatch(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return IngestIpcBatch(payload.AsSpan());
    }

    /// <summary>Asynchronously ingests a self-contained Arrow IPC stream with one batch.</summary>
    /// <exception cref="ZerobusException">The stream is closed or ingestion failed.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public Task<long> IngestIpcBatchAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<long>(cancellationToken);
        return WithReadLockAsync(ptr => NativeInterop.ArrowIngestIpcAsync(ptr, payload), send: true);
    }

    /// <summary>Ingests an Arrow record batch and returns its logical offset.</summary>
    /// <remarks>The caller can dispose the batch after submission. Keep its buffers immutable through acknowledgment.
    /// Ingest batches in a loop, then call <see cref="Flush"/> to await acknowledgment.</remarks>
    /// <exception cref="ArgumentNullException">The batch is null.</exception>
    /// <exception cref="ArgumentException">The columns do not match the batch's declared schema or length.</exception>
    /// <exception cref="ZerobusException">The batch schema differs from the stream schema, or native ingestion fails.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    internal long IngestBatchCore(RecordBatch batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        _lifetime.EnterReadLock();
        try
        {
            var ptr = GetPointer(send: true);
            if (ArrowCData.CanExport(batch))
                return ArrowCData.Export(ptr, batch, NativeInterop.ArrowIngestCData);
            using var payload = ArrowIpc.SerializeBatch(batch);
            return NativeInterop.ArrowIngestIpc(ptr, payload.WrittenSpan);
        }
        finally { _lifetime.ExitReadLock(); GC.KeepAlive(this); }
    }

    /// <inheritdoc cref="IngestBatchCore"/>
    internal Task<long> IngestBatchCoreAsync(RecordBatch batch, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(batch);
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<long>(cancellationToken);
        bool canExport = ArrowCData.CanExport(batch);
        return WithReadLockAsync(ptr =>
        {
            if (canExport)
                return ArrowCData.Export(ptr, batch, NativeInterop.ArrowIngestCDataAsync);
            using var payload = ArrowIpc.SerializeBatch(batch);
            return NativeInterop.ArrowIngestIpcAsync(ptr, payload.WrittenMemory);
        }, send: true);
    }

    /// <summary>Waits until the batch at the specified offset is acknowledged.</summary>
    /// <exception cref="ZerobusException">The wait fails.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public void WaitForOffset(long offset) => WithReadLock(ptr => { NativeInterop.ArrowWaitForOffset(ptr, offset); return true; });
    /// <inheritdoc cref="WaitForOffset"/>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
        return WithReadLockAsync(ptr => NativeInterop.ArrowWaitForOffsetAsync(ptr, offset))
            .WaitAsync(cancellationToken);
    }

    /// <summary>Waits for all previously ingested batches to be acknowledged.</summary>
    /// <exception cref="ZerobusException">The flush fails.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public void Flush() => WithReadLock(ptr => { NativeInterop.ArrowFlush(ptr); return true; });
    /// <inheritdoc cref="Flush"/>
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
        return WithReadLockAsync(NativeInterop.ArrowFlushAsync).WaitAsync(cancellationToken);
    }

    /// <summary>Reads the unacknowledged batches of a closed or failed stream.</summary>
    /// <returns>Each byte array contains a single complete Arrow IPC batch stream.</returns>
    /// <exception cref="ZerobusException">The stream is still active or the snapshot fails.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public byte[][] GetUnackedIpcBatches() => WithReadLock(NativeInterop.ArrowGetUnackedBatches);
    /// <inheritdoc cref="GetUnackedIpcBatches"/>
    public Task<byte[][]> GetUnackedIpcBatchesAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<byte[][]>(cancellationToken);
        return WithReadLockAsync(NativeInterop.ArrowGetUnackedBatchesAsync)
            .WaitAsync(cancellationToken);
    }

    /// <summary>Flushes and closes the stream, retaining it for inspection.</summary>
    /// <exception cref="ZerobusException">The close fails.</exception>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public void Close() => CloseAsync().GetAwaiter().GetResult();

    /// <inheritdoc cref="Close"/>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
        lock (_closeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            return BeginClose();
        }
    }

    private Task BeginClose()
    {
        if (_closeTask is not null) return _closeTask;
        Volatile.Write(ref _closed, 1);
        return _closeTask = WithReadLockAsync(NativeInterop.ArrowCloseAsync, allowDisposed: true);
    }

    /// <summary>Closes and frees the stream. Call <see cref="Close"/> first to observe close errors.</summary>
    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync()
    {
        lock (_closeLock)
        {
            Volatile.Write(ref _disposed, 1);
            return new ValueTask(_disposeTask ??= DisposeCoreAsync());
        }
    }

    private async Task DisposeCoreAsync()
    {
        try { await BeginClose().ConfigureAwait(false); }
        catch (Exception ex) { StreamDiagnostics.LogDisposeFailure(ex); }
        // C Data shutdown may wait for foreign release callbacks.
        try { await Task.Run(Free).ConfigureAwait(false); }
        catch (Exception ex) { StreamDiagnostics.LogDisposeFailure(ex); }
        finally { GC.SuppressFinalize(this); }
    }

    /// <summary>Releases an abandoned stream without blocking the finalizer thread.</summary>
    ~ZerobusArrowStream()
    {
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr != IntPtr.Zero)
            ThreadPool.UnsafeQueueUserWorkItem(static handle =>
            {
                try { NativeInterop.ArrowFree(handle); }
                catch (Exception ex) { StreamDiagnostics.LogDisposeFailure(ex); }
            }, ptr, preferLocal: false);
    }

    private void Free()
    {
        _lifetime.EnterWriteLock();
        try
        {
            _drained.Wait();
            var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr != IntPtr.Zero) NativeInterop.ArrowFree(ptr);
        }
        finally { _lifetime.ExitWriteLock(); }
    }

    private IntPtr GetPointer(bool send = false, bool allowDisposed = false)
    {
        ObjectDisposedException.ThrowIf(!allowDisposed && Volatile.Read(ref _disposed) != 0, this);
        ObjectDisposedException.ThrowIf(_ptr == IntPtr.Zero, this);
        if (send && Volatile.Read(ref _closed) != 0)
            throw new ZerobusException("Arrow stream is closed", isRetryable: false, ZerobusErrorCode.InvalidState, null);
        return _ptr;
    }

    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        _lifetime.EnterReadLock();
        try { return call(GetPointer()); }
        finally { _lifetime.ExitReadLock(); GC.KeepAlive(this); }
    }

    private Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call, bool send = false, bool allowDisposed = false)
    {
        _lifetime.EnterReadLock();
        try
        {
            var ptr = GetPointer(send, allowDisposed);
            lock (_asyncLock)
            {
                if (_inflight++ == 0) _drained.Reset();
            }
            try { return EndAsync(call(ptr)); }
            catch { EndOperation(); throw; }
        }
        catch (ZerobusException error) { return Task.FromException<T>(error); }
        finally { _lifetime.ExitReadLock(); GC.KeepAlive(this); }
    }

    private async Task<T> EndAsync<T>(Task<T> operation)
    {
        try { return await operation.ConfigureAwait(false); }
        finally { EndOperation(); }
    }

    private void EndOperation()
    {
        lock (_asyncLock)
        {
            if (--_inflight == 0) _drained.Set();
        }
    }
}
