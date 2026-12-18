using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// The untyped core of a multiplexed stream: owns the native handle, and lets
/// calls run concurrently while Dispose waits for them.
/// </summary>
/// <remarks>
/// Every sync call takes the lifetime lock shared with
/// <c>TryEnterReadLock(0)</c>. Dispose, the only writer, takes it exclusive
/// before it frees the handle, so a call never waits on the lock: while Dispose
/// holds or waits for it, the call throws <see cref="ObjectDisposedException"/>
/// at once. Async calls do not take the lock. They are counted under
/// <c>_asyncGate</c>, and Dispose sets <c>_disposed</c> (so no new one starts)
/// and waits for that count to drain before it takes the write lock, so a
/// callback that calls an async method never waits behind Dispose, and a
/// pending call can still complete while Dispose waits for it. Close and
/// Dispose always call the native close: a mux is closed for ingestion after
/// one sub-stream fails, while the others still hold records. Close keeps the
/// handle, so GetUnackedRecords works after a failed Close; Dispose frees it. A
/// blocking call or Dispose made from an ack callback fails at once, before any
/// lock, with a fixed, non-retryable error (see
/// <see cref="MultiplexedAckCallbackRegistry.InCallback"/>). Synchronous stream
/// creates and blocking mux calls from an ack callback or headers provider also
/// fail at the FFI.
/// </remarks>
internal sealed class ZerobusMultiplexedStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    // Never disposed: a call that read _disposed == 0 just before Dispose ran
    // can still try the lock afterwards, and it holds nothing a finalizer misses.
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private readonly TaskCompletionSource _disposeDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly object _asyncGate = new();
    private int _inflightAsyncOperations;
    private TaskCompletionSource? _asyncOperationsDrained;

    private ZerobusMultiplexedStream(IntPtr ptr)
    {
        _ptr = ptr;
    }

    /// <summary>
    /// Wraps a newly created native mux. If the wrapper cannot be built (out of
    /// memory), frees the native mux so it does not leak.
    /// </summary>
    internal static ZerobusMultiplexedStream Wrap(IntPtr ptr)
    {
        try
        {
            return new ZerobusMultiplexedStream(ptr);
        }
        catch
        {
            NativeMethods.MultiplexedStreamFree(ptr);
            throw;
        }
    }

    public bool IsClosed()
    {
        if (Volatile.Read(ref _disposed) != 0)
            return true;
        // A thread that already holds the read lock must not take it again.
        var held = _lifetimeLock.IsReadLockHeld;
        if (!held && !_lifetimeLock.TryEnterReadLock(0))
            return true; // Dispose holds or waits for the lock.
        try
        {
            var ptr = _ptr;
            return ptr == IntPtr.Zero || NativeMethods.MultiplexedStreamIsClosed(ptr);
        }
        finally
        {
            if (!held)
                _lifetimeLock.ExitReadLock();
            GC.KeepAlive(this);
        }
    }

    public long IngestProtoRecord(ReadOnlySpan<byte> record)
    {
        // Not WithReadLock: a lambda cannot capture a ReadOnlySpan.
        ThrowIfInAckCallback();
        EnterCall();
        try
        {
            return NativeInterop.MultiplexedIngestProtoRecord(Pointer(), record);
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
            GC.KeepAlive(this);
        }
    }

    public long IngestJsonRecord(string record) => WithReadLock(ptr => NativeInterop.MultiplexedIngestJsonRecord(ptr, record));

    public long? IngestProtoRecords(byte[][] records) =>
        WithReadLock(ptr => NativeInterop.MultiplexedIngestProtoRecords(ptr, records));

    public long? IngestJsonRecords(string[] records) =>
        WithReadLock(ptr => NativeInterop.MultiplexedIngestJsonRecords(ptr, records));

    public void WaitForMessageId(long messageId) =>
        WithReadLock(ptr => { NativeInterop.MultiplexedWaitForMessageId(ptr, messageId); return true; });

    public void Flush() => WithReadLock(ptr => { NativeInterop.MultiplexedFlush(ptr); return true; });

    public void Close() => WithReadLock(ptr => { NativeInterop.MultiplexedClose(ptr); return true; });

    public ReadOnlyMemory<byte>[] GetUnackedRecords() => WithReadLock(NativeInterop.MultiplexedGetUnackedRecords);

    public Task<long> IngestProtoRecordAsync(ReadOnlyMemory<byte> record) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedIngestProtoRecordAsync(ptr, record));

    public Task<long> IngestJsonRecordAsync(string record) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedIngestJsonRecordAsync(ptr, record));

    public Task<long?> IngestProtoRecordsAsync(byte[][] records) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedIngestProtoRecordsAsync(ptr, records));

    public Task<long?> IngestJsonRecordsAsync(string[] records) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedIngestJsonRecordsAsync(ptr, records));

    public Task WaitForMessageIdAsync(long messageId, CancellationToken cancellationToken) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedWaitForMessageIdAsync(ptr, messageId), cancellationToken);

    public Task FlushAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(NativeInterop.MultiplexedFlushAsync, cancellationToken);

    public Task CloseAsync() => WithAsyncOperation(NativeInterop.MultiplexedCloseAsync);

    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(NativeInterop.MultiplexedGetUnackedRecordsAsync, cancellationToken);

    // Decodes inside the tracked call, so Dispose also waits for the decoding.
    public Task<string[]> GetUnackedJsonRecordsAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(async ptr => DecodeJson(
            await NativeInterop.MultiplexedGetUnackedRecordsAsync(ptr).ConfigureAwait(false)), cancellationToken);

    internal static string[] DecodeJson(ReadOnlyMemory<byte>[] records) =>
        Array.ConvertAll(records, memory => System.Text.Encoding.UTF8.GetString(memory.Span));

    public void Dispose()
    {
        // Only the first Dispose runs the native close, a blocking call; a
        // repeated one does nothing new, also from an ack callback.
        if (Volatile.Read(ref _disposed) == 0)
            ThrowIfInAckCallback();
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    public ValueTask DisposeAsync()
    {
        // Checked before the async part, so from an ack callback or inside a
        // call on this stream DisposeAsync throws at the call, like Dispose.
        if (Volatile.Read(ref _disposed) == 0)
        {
            ThrowIfInAckCallback();
            ThrowIfInsideCall();
        }
        return DisposeAsyncCore();
    }

    private async ValueTask DisposeAsyncCore()
    {
        if (!BeginDispose())
        {
            await WaitForDisposeAsync().ConfigureAwait(false);
            return;
        }
        try
        {
            await AsyncOperationsDrained().ConfigureAwait(false);
            // Only sync calls in progress can still hold the read lock; wait for
            // them off the caller's thread.
            var ptr = await Task.Run(TakePointerForDispose).ConfigureAwait(false);
            if (ptr == IntPtr.Zero)
                return;
            try
            {
                try
                {
                    await NativeInterop.MultiplexedCloseAsync(ptr).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    StreamDiagnostics.LogDisposeFailure(ex);
                }
            }
            finally
            {
                // A throwing trace listener must not skip the free.
                NativeMethods.MultiplexedStreamFree(ptr);
            }
            GC.SuppressFinalize(this);
        }
        finally
        {
            _disposeDone.TrySetResult();
        }
    }

    // Marks the stream disposed, so no new call starts; false if it already was.
    private bool BeginDispose()
    {
        if (Volatile.Read(ref _disposed) != 0)
            return false;
        ThrowIfInsideCall();
        return Interlocked.CompareExchange(ref _disposed, 1, 0) == 0;
    }

    // The write lock would wait for this thread's own read lock forever.
    private void ThrowIfInsideCall()
    {
        if (_lifetimeLock.IsReadLockHeld)
            throw new InvalidOperationException("Dispose cannot be called from inside a call on the same stream.");
    }

    private void Dispose(bool disposing)
    {
        if (!disposing)
        {
            // The finalizer only frees: a native close does blocking I/O and can
            // run managed callbacks on Rust threads.
            if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0)
                return;
            var leaked = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (leaked != IntPtr.Zero)
                NativeMethods.MultiplexedStreamFree(leaked);
            return;
        }
        if (!BeginDispose())
        {
            WaitForDispose();
            return;
        }
        try
        {
            WaitForAsyncOperations();
            var ptr = TakePointerForDispose();
            if (ptr == IntPtr.Zero)
                return;
            try
            {
                try
                {
                    NativeInterop.MultiplexedClose(ptr);
                }
                catch (Exception ex)
                {
                    StreamDiagnostics.LogDisposeFailure(ex);
                }
            }
            finally
            {
                // A throwing trace listener must not skip the free.
                NativeMethods.MultiplexedStreamFree(ptr);
            }
        }
        finally
        {
            _disposeDone.TrySetResult();
        }
    }

    // A repeated Dispose waits for the first one, so when any Dispose returns,
    // the stream is closed and its ack callbacks have run. From an ack callback,
    // or inside a call on this stream, it returns at once: the first Dispose
    // waits for those. A headers provider's thread cannot be seen here, so
    // IHeadersProvider forbids Dispose from a provider.
    private void WaitForDispose() => WaitForDisposeAsync().GetAwaiter().GetResult();

    private Task WaitForDisposeAsync() =>
        MultiplexedAckCallbackRegistry.InCallback || _lifetimeLock.IsReadLockHeld
            ? Task.CompletedTask
            : _disposeDone.Task;

    ~ZerobusMultiplexedStream()
    {
        Dispose(disposing: false);
    }

    // Takes the handle under the exclusive lock, after calls in progress
    // returned, so no call can use it afterwards.
    private IntPtr TakePointerForDispose()
    {
        _lifetimeLock.EnterWriteLock();
        try
        {
            return Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        }
        finally
        {
            _lifetimeLock.ExitWriteLock();
        }
    }

    // Takes the read lock without waiting: Dispose is the only writer, so a
    // held or waiting write lock means the stream is being disposed.
    private void EnterCall()
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0 || !_lifetimeLock.TryEnterReadLock(0), this);
    }

    private IntPtr Pointer()
    {
        var ptr = _ptr;
        ObjectDisposedException.ThrowIf(_disposed != 0 || ptr == IntPtr.Zero, this);
        return ptr;
    }

    /// <summary>
    /// The error of a blocking call or Dispose made from an ack callback: the
    /// managed guard's fixed, non-retryable error, named with the .NET methods.
    /// Thrown before any lock, so the call cannot wait behind a Close or
    /// Dispose that waits for this callback.
    /// </summary>
    internal const string BlockingCallInAckCallback =
        "Blocking multiplexed stream calls (IngestRecord, IngestRecords, WaitForMessageId, Flush, " +
        "Close, GetUnackedRecords, Dispose, DisposeAsync) cannot be called from an ack callback: callbacks run on " +
        "SDK threads that must not block. Use the other Async methods, or hand the work to another thread.";

    private static void ThrowIfInAckCallback()
    {
        if (MultiplexedAckCallbackRegistry.InCallback)
            throw new ZerobusException(BlockingCallInAckCallback, isRetryable: false, ZerobusErrorCode.BlockingInAckCallback);
    }

    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        ThrowIfInAckCallback();
        EnterCall();
        try
        {
            return call(Pointer());
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
            GC.KeepAlive(this);
        }
    }

    // Return the tracked task directly. An async wrapper would complete in a
    // separate continuation that could run after Dispose returned.
    private Task<T> WithAsyncOperation<T>(Func<IntPtr, Task<T>> call, CancellationToken waitCancellation = default)
    {
        if (waitCancellation.IsCancellationRequested)
            return Task.FromCanceled<T>(waitCancellation);

        IntPtr ptr;
        try
        {
            ptr = BeginAsyncOperation();
        }
        catch (ObjectDisposedException ex)
        {
            return Task.FromException<T>(ex);
        }

        Task<T> operation;
        try
        {
            operation = call(ptr);
        }
        catch (Exception ex)
        {
            EndAsyncOperation();
            return Task.FromException<T>(ex);
        }

        if (waitCancellation.CanBeCanceled && !operation.IsCompleted)
        {
            // A user's continuation may call Dispose. Never run it inline
            // while the operation is still counted.
            var wait = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = CompleteWaitAsync(operation, wait, waitCancellation);
            return wait.Task;
        }

        _ = operation.ContinueWith(
            static (_, state) => ((ZerobusMultiplexedStream)state!).EndAsyncOperation(),
            this,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return operation;
    }

    private async Task CompleteWaitAsync<T>(
        Task<T> operation, TaskCompletionSource<T> wait, CancellationToken cancellationToken)
    {
        // Cancellation ends only the caller's wait. Keep the handle alive and
        // observe any late native failure until the operation itself finishes.
        using var registration = cancellationToken.UnsafeRegister(
            static (state, token) => ((TaskCompletionSource<T>)state!).TrySetCanceled(token), wait);
        try
        {
            wait.TrySetResult(await operation.ConfigureAwait(false));
        }
        catch (Exception ex)
        {
            wait.TrySetException(ex);
        }
        finally
        {
            EndAsyncOperation();
        }
    }

    private IntPtr BeginAsyncOperation()
    {
        lock (_asyncGate)
        {
            // Dispose sets _disposed before it reads the count under this lock,
            // so no async call starts after Dispose began to wait for them.
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            _inflightAsyncOperations++;
            // Dispose frees the handle only after the count drained, so it is
            // valid for this call.
            return _ptr;
        }
    }

    private void EndAsyncOperation()
    {
        lock (_asyncGate)
        {
            if (--_inflightAsyncOperations == 0)
            {
                Monitor.PulseAll(_asyncGate);
                _asyncOperationsDrained?.TrySetResult();
            }
        }
    }

    // Completes when no async call is in flight; Dispose waits for it before
    // it takes the write lock.
    // The sync Dispose waits on the gate. The count drops in a continuation that
    // the thread pool runs, so if the pool is starved, Dispose can wait until it
    // adds a thread. It does not deadlock: nothing the continuation needs is held.
    private void WaitForAsyncOperations()
    {
        lock (_asyncGate)
        {
            while (_inflightAsyncOperations > 0)
                Monitor.Wait(_asyncGate);
        }
    }

    private Task AsyncOperationsDrained()
    {
        lock (_asyncGate)
        {
            if (_inflightAsyncOperations == 0)
                return Task.CompletedTask;
            _asyncOperationsDrained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _asyncOperationsDrained.Task;
        }
    }
}
