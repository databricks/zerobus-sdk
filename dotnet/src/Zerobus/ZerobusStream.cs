using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// Represents an active JSON or Protocol Buffer stream for ingesting records.
/// Records can be ingested concurrently and will be acknowledged asynchronously.
/// </summary>
/// <remarks>
/// <para>
/// The stream is thread-safe — you may call <see cref="IngestRecord(string)"/> from
/// multiple threads concurrently.
/// </para>
/// <para>
/// Ingestion is asynchronous: <see cref="IngestRecord(string)"/> returns as soon as the
/// record is queued; the SDK tracks its acknowledgment in the background.
/// </para>
/// <para>
/// <see cref="Close()"/> performs a graceful close (flush + close) but keeps the
/// native stream alive so callers can inspect <see cref="GetUnackedRecords"/> or
/// recover with <c>ZerobusSdk.RecreateStream(...)</c>. Call <see cref="Dispose()"/>
/// when you are completely finished with the stream to free native resources.
/// </para>
/// <para>
/// <c>ZerobusSdk.RecreateStream(stream)</c> consumes <c>stream</c> and returns a
/// replacement stream wrapper. The original wrapper is disposed during recreation.
/// <see cref="DisposeAsync()"/> performs the same graceful close as <see cref="Dispose()"/>
/// without blocking the calling thread, enabling <c>await using</c> for streams.
/// </para>
/// </remarks>
public sealed class ZerobusStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);

    internal ZerobusStream(IntPtr ptr)
    {
        _ptr = ptr;
    }

    /// <summary>
    /// Returns whether the stream has been closed
    /// </summary>
    /// <exception cref="ObjectDisposedException"></exception>
    public bool IsClosed()
    {
        return WithReadLock(NativeMethods.StreamIsClosed);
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
    /// <exception cref="ZerobusException">Thrown if ingestion fails.</exception>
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
        ArgumentNullException.ThrowIfNull(payload);
        return WithReadLock(ptr => NativeInterop.StreamIngestJsonRecord(ptr, payload));
    }

    /// <inheritdoc cref="IngestRecord(string)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="payload">The JSON record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The record is not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long> IngestRecordAsync(string payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long>(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(ptr => NativeInterop.StreamIngestJsonRecordAsync(ptr, payload)),
            cancellationToken);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return WithReadLock(ptr => NativeInterop.StreamIngestProtoRecord(ptr, payload));
    }

    /// <inheritdoc cref="IngestRecord(byte[])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="payload">The protobuf record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The record is not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long>(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(ptr => NativeInterop.StreamIngestProtoRecordAsync(ptr, payload)),
            cancellationToken);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        using var handle = WithReadLock();
        return NativeInterop.StreamIngestProtoRecord(GetNativePointerForCall(), payload);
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
    /// <exception cref="ZerobusException">Thrown if ingestion fails.</exception>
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
        ArgumentNullException.ThrowIfNull(records);
        return WithReadLock(ptr => NativeInterop.StreamIngestJsonRecords(ptr, records));
    }

    /// <inheritdoc cref="IngestRecords(string[])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="records">The JSON record strings to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The records are not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long?> IngestRecordsAsync(string[] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long?>(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(ptr => NativeInterop.StreamIngestJsonRecordsAsync(ptr, records)),
            cancellationToken);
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
    /// <exception cref="ZerobusException">Thrown if ingestion fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    /// <exception cref="ArgumentNullException">Thrown if the batch or a record in it is null.</exception>
    public long? IngestRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return WithReadLock(ptr => NativeInterop.StreamIngestProtoRecords(ptr, records));
    }

    /// <inheritdoc cref="IngestRecords(byte[][])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="records">The protobuf record byte arrays to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// The wait was canceled; the native operation continues. The records are not removed
    /// from the queue and may still become durable.
    /// </exception>
    public Task<long?> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<long?>(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(ptr => NativeInterop.StreamIngestProtoRecordsAsync(ptr, records)),
            cancellationToken);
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
        WithReadLock(ptr => NativeInterop.StreamWaitForOffset(ptr, offset));
    }

    /// <inheritdoc cref="WaitForOffset(long)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="offset">
    /// The offset to wait for, as returned by <see cref="IngestRecord(string)"/> or
    /// <see cref="IngestRecords(string[])"/>.
    /// </param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(ptr => NativeInterop.StreamWaitForOffsetAsync(ptr, offset)),
            cancellationToken);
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
        WithReadLock(NativeInterop.StreamFlush);
    }

    /// <inheritdoc cref="Flush" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(NativeInterop.StreamFlushAsync),
            cancellationToken);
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
        return WithReadLock(NativeInterop.StreamGetUnackedRecords);
    }

    /// <inheritdoc cref="GetUnackedRecords" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<ReadOnlyMemory<byte>[]>(cancellationToken);
        return WithCancellation(
            WithReadLockAsync(NativeInterop.StreamGetUnackedRecordsAsync),
            cancellationToken);
    }

    // ── Close / Dispose ──────────────────────────────────────────────────

    /// <summary>
    /// Gracefully closes the stream after flushing all pending records.
    /// After close, ingestion APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedRecords"/>).
    /// </summary>
    /// <remarks>
    /// This method does not free native resources. Call <see cref="Dispose()"/>
    /// after you have finished any recovery operations.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails.
    /// </exception>
    public void Close()
    {
        using var handle = WithWriteLock();
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var ptr = GetNativePointerForCall();
        if (NativeMethods.StreamIsClosed(ptr)) return;

        NativeInterop.StreamClose(ptr);
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        // Wrap outside the lock helper: the in-flight count must end when the
        // native close ends, not when the wait is canceled, so Dispose waits.
        return WithCancellation(
            WithWriteLockAsync(
                ptr =>
                {
                    if (NativeMethods.StreamIsClosed(ptr))
                        return Task.CompletedTask;
                    return NativeInterop.StreamCloseAsync(ptr);
                }),
            cancellationToken);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <inheritdoc />
    /// <exception cref="ZerobusException">The returned value task reports a close failure.</exception>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0)
            return;

        IntPtr ptr = IntPtr.Zero;
        var shouldClose = false;
        Exception? closeError = null;

        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                return;
            }

            shouldClose = !NativeMethods.StreamIsClosed(ptr);
        }

        if (shouldClose)
        {
            try
            {
                await NativeInterop.StreamCloseAsync(ptr).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                closeError = ex;
            }
        }

        NativeMethods.StreamFree(ptr);
        GC.SuppressFinalize(this);

        if (closeError is not null)
            ExceptionDispatchInfo.Capture(closeError).Throw();
    }

    private void Dispose(bool disposing)
    {
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0) return;

        using var handle = WithWriteLock();
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr == IntPtr.Zero)
        {
            return;
        }

        Exception? closeError = null;

        if (disposing && !NativeMethods.StreamIsClosed(ptr))
        {
            try
            {
                NativeInterop.StreamClose(ptr);
            }
            catch (Exception ex)
            {
                closeError = ex;
            }
        }

        NativeMethods.StreamFree(ptr);

        if (closeError is not null)
            ExceptionDispatchInfo.Capture(closeError).Throw();
    }

    /// <summary>
    /// Safety-net release of native memory for leaked instances.
    /// Only frees memory — does NOT call <see cref="NativeInterop.StreamClose"/>,
    /// which performs blocking gRPC I/O and may trigger managed callbacks on
    /// Rust-created threads that corrupt the .NET execution context
    /// (infinite recursion in <c>CultureInfo.CurrentUICulture</c>).
    /// </summary>
    ~ZerobusStream()
    {
        Dispose(false);
    }

    /// <summary>
    /// Returns the raw native pointer to the underlying C stream.
    /// Internal use only.
    /// </summary>
    internal IntPtr NativePointer
    {
        get
        {
            return WithReadLock(ptr => ptr);
        }
    }

    /// <summary>
    /// Transfers this stream's native pointer to a new wrapper around
    /// <paramref name="newPtr"/>, disposing this one. The provider (when one is
    /// used) is owned by the FFI, not the stream, so only the pointer moves.
    /// Internal use only.
    /// </summary>
    internal ZerobusStream Recreate(IntPtr newPtr)
    {
        var disposed = Interlocked.CompareExchange(ref _disposed, 1, 0);
        ObjectDisposedException.ThrowIf(disposed != 0, this);

        using var handle = WithWriteLock();

        var oldPtr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        var newStream = new ZerobusStream(newPtr);

        // Free the old native stream (don't Close — it's already failed/closed)
        if (oldPtr != IntPtr.Zero)
            NativeMethods.StreamFree(oldPtr);

        return newStream;
    }

    private IntPtr GetNativePointerForCall()
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var ptr = _ptr;
        ObjectDisposedException.ThrowIf(ptr == IntPtr.Zero, this);
        return ptr;
    }

    /// <summary>
    /// State validation that runs before the cancellation check, so a disposed
    /// stream reports <see cref="ObjectDisposedException"/> at the call even when
    /// the caller passes an already-canceled token. The checks under the locks
    /// remain authoritative; this is an ordering guarantee only.
    /// </summary>
    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
    }

    /// <summary>
    /// Returns the task as-is when the token cannot cancel (the default hot path,
    /// zero extra allocation), or a wait that cancels with the token. The FFI has
    /// no cancel of native work, so cancellation stops the wait only.
    /// </summary>
    private static Task<T> WithCancellation<T>(Task<T> task, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled ? task.WaitAsync(cancellationToken) : task;
    }

    private static Task WithCancellation(Task task, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled ? task.WaitAsync(cancellationToken) : task;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        using var handle = WithReadLock();
        return call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void WithReadLock(Action<IntPtr> call)
    {
        using var handle = WithReadLock();
        call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call)
    {
        return WithAsyncLock(writeLock: false, call);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Task WithReadLockAsync(Func<IntPtr, Task> call)
    {
        return WithAsyncLock(writeLock: false, call);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Task WithWriteLockAsync(Func<IntPtr, Task> call)
    {
        return WithAsyncLock(writeLock: true, call);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IDisposable WithReadLock()
    {
        _lifetimeLock.EnterReadLock();
        return new Disposable(() => _lifetimeLock.ExitReadLock());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IDisposable WithWriteLock()
    {
        _lifetimeLock.EnterWriteLock();
        _asyncOperationsDrained.Wait();
        return new Disposable(() => _lifetimeLock.ExitWriteLock());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Task<T> WithAsyncLock<T>(bool writeLock, Func<IntPtr, Task<T>> call)
    {
        var ptr = BeginAsyncOperation(writeLock);
        try
        {
            var task = call(ptr);
            return CompleteAsyncOperation(task);
        }
        catch (ZerobusException ex)
        {
            EndAsyncOperation();
            return Task.FromException<T>(ex);
        }
        catch
        {
            EndAsyncOperation();
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Task WithAsyncLock(bool writeLock, Func<IntPtr, Task> call)
    {
        var ptr = BeginAsyncOperation(writeLock);
        try
        {
            var task = call(ptr);
            return CompleteAsyncOperation(task);
        }
        catch (ZerobusException ex)
        {
            EndAsyncOperation();
            return Task.FromException(ex);
        }
        catch
        {
            EndAsyncOperation();
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IntPtr BeginAsyncOperation(bool writeLock)
    {
        if (writeLock)
            _lifetimeLock.EnterWriteLock();
        else
            _lifetimeLock.EnterReadLock();

        try
        {
            var ptr = GetNativePointerForCall();
            if (Interlocked.Increment(ref _inflightAsyncOperations) == 1)
                _asyncOperationsDrained.Reset();
            return ptr;
        }
        finally
        {
            if (writeLock)
                _lifetimeLock.ExitWriteLock();
            else
                _lifetimeLock.ExitReadLock();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EndAsyncOperation()
    {
        if (Interlocked.Decrement(ref _inflightAsyncOperations) == 0)
            _asyncOperationsDrained.Set();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private async Task<T> CompleteAsyncOperation<T>(Task<T> task)
    {
        try
        {
            return await task.ConfigureAwait(false);
        }
        finally
        {
            EndAsyncOperation();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private async Task CompleteAsyncOperation(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        finally
        {
            EndAsyncOperation();
        }
    }

    private class Disposable(Action action) : IDisposable
    {
        public void Dispose() => action();
    }

}
