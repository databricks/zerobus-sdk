using System.Diagnostics;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

// The owner is constructed before native creation, so no managed allocation can
// leak a successfully created native handle.
internal sealed class ZerobusMultiplexedStream : IDisposable, IAsyncDisposable
{
    private readonly StreamLifetime _lifetime;
    private readonly object _asyncGate = new();
    // Completes true when a dispose freed the stream, or false when the native close
    // rejected it and the stream was reopened.
    private TaskCompletionSource<bool> _disposeDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _inflightAsyncOperations;
    private TaskCompletionSource? _asyncOperationsDrained;
    private int _disposeStarted;
#if DEBUG
    internal static Action? BeforeCloseAdmissionForTest;
    internal static Action? DisposeStartedForTest;
    internal static Action? DisposeJoinedForTest;
#endif

    internal ZerobusMultiplexedStream()
    {
        _lifetime = new StreamLifetime(this, IntPtr.Zero, NativeInterop.MultiplexedIsClosed,
            NativeInterop.MultiplexedClose, NativeInterop.MultiplexedCloseForDisposeAsync,
            NativeInterop.MultiplexedFree, closeAlreadyClosed: true, reportEachJoinedClose: false);
    }

    internal void Initialize(IntPtr ptr) => _lifetime.Initialize(ptr);

    private void ThrowIfDisposing()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeStarted) != 0, this);
        _lifetime.ThrowIfDisposed();
    }

    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        return _lifetime.WithReadLock(call);
    }

    // Allowed from an SDK callback: it waits for no lock or close (it only try-locks), so
    // it cannot deadlock (see IsClosedNonBlocking). A dispose that still drains async calls
    // reports closed; after the dispose completes, the lifetime throws.
    internal bool IsClosed()
    {
        if (Volatile.Read(ref _disposeStarted) != 0 && !Volatile.Read(ref _disposeDone).Task.IsCompleted)
        {
            return true;
        }
        return _lifetime.IsClosedNonBlocking();
    }

    internal long IngestProtoRecord(ReadOnlySpan<byte> record)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        using var handle = _lifetime.WithReadLock();
        return NativeInterop.MultiplexedIngestProtoRecord(_lifetime.GetNativePointerForCall(), record);
    }

    internal long IngestJsonRecord(string record)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        using var handle = _lifetime.WithReadLock();
        return NativeInterop.MultiplexedIngestJsonRecord(_lifetime.GetNativePointerForCall(), record);
    }

    internal long? IngestProtoRecords(byte[][] records) =>
        WithReadLock(ptr => NativeInterop.MultiplexedIngestProtoRecords(ptr, records));
    internal long? IngestJsonRecords(string[] records) =>
        WithReadLock(ptr => NativeInterop.MultiplexedIngestJsonRecords(ptr, records));
    internal void WaitForMessageId(long messageId)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        _lifetime.WithReadLock(ptr => NativeInterop.MultiplexedWaitForMessageId(ptr, messageId));
    }

    internal void Flush()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        _lifetime.WithReadLock(NativeInterop.MultiplexedFlush);
    }

    internal void Close()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        ThrowIfDisposing();
        // Joins the pending close attempt, so all close calls share one reported failure.
        _lifetime.Close();
    }

    internal ReadOnlyMemory<byte>[] GetUnackedRecords() => WithReadLock(NativeInterop.MultiplexedGetUnackedRecords);
    // The ingest lambdas are static and get the records as state, so an async
    // ingest allocates no closure.
    internal Task<long> IngestProtoRecordAsync(byte[] record, CancellationToken cancellationToken) =>
        WithAsyncOperation(record, static (ptr, r) => NativeInterop.MultiplexedIngestProtoRecordAsync(ptr, r), cancellationToken);

    internal Task<long> IngestJsonRecordAsync(string record, CancellationToken cancellationToken) =>
        WithAsyncOperation(record, static (ptr, r) => NativeInterop.MultiplexedIngestJsonRecordAsync(ptr, r), cancellationToken);
    internal Task<long?> IngestProtoRecordsAsync(byte[][] records, CancellationToken cancellationToken) =>
        WithAsyncOperation(records, static (ptr, r) => NativeInterop.MultiplexedIngestProtoRecordsAsync(ptr, r), cancellationToken);
    internal Task<long?> IngestJsonRecordsAsync(string[] records, CancellationToken cancellationToken) =>
        WithAsyncOperation(records, static (ptr, r) => NativeInterop.MultiplexedIngestJsonRecordsAsync(ptr, r), cancellationToken);
    internal Task WaitForMessageIdAsync(long messageId, CancellationToken cancellationToken) =>
        WithAsyncOperation(ptr => NativeInterop.MultiplexedWaitForMessageIdAsync(ptr, messageId), cancellationToken);
    internal Task FlushAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(NativeInterop.MultiplexedFlushAsync, cancellationToken);
    internal Task CloseAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposing();
        return _lifetime.MuxCloseAsync(RunNativeCloseAsync, cancellationToken);
    }

    // Use mux async accounting instead of the write lock, so callbacks can start a close.
    private Task RunNativeCloseAsync(Action onScheduled)
    {
#if DEBUG
        BeforeCloseAdmissionForTest?.Invoke();
#endif
        return WithAsyncOperation(ptr => NativeInterop.MultiplexedCloseAsync(ptr, onScheduled), CancellationToken.None);
    }

    internal Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(NativeInterop.MultiplexedGetUnackedRecordsAsync, cancellationToken);

    internal Task<string[]> GetUnackedJsonRecordsAsync(CancellationToken cancellationToken) =>
        WithAsyncOperation(async ptr => DecodeJson(
            await NativeInterop.MultiplexedGetUnackedRecordsAsync(ptr).ConfigureAwait(false)), cancellationToken);

    internal static string[] DecodeJson(ReadOnlyMemory<byte>[] records) =>
        Array.ConvertAll(records, memory => System.Text.Encoding.UTF8.GetString(memory.Span));

    private Task<T> WithAsyncOperation<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken) =>
        WithAsyncOperation(call, static (ptr, c) => c(ptr), cancellationToken);

    private Task<T> WithAsyncOperation<TState, T>(
        TState state, Func<IntPtr, TState, Task<T>> call, CancellationToken cancellationToken)
    {
        ThrowIfDisposing();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<T>(cancellationToken);
        var ptr = BeginAsyncOperation();
        Task<T> task;
        try { task = call(ptr, state); }
        catch (Exception error)
        {
            EndAsyncOperation();
            // A call failure, including a missing async export, faults the returned
            // task like the ordinary streams. Disposal errors throw above, at the call.
            return Task.FromException<T>(error);
        }
        TrackAsyncOperation(task);
        return cancellationToken.CanBeCanceled ? task.WaitAsync(cancellationToken) : task;
    }

    private Task WithAsyncOperation(Func<IntPtr, Task> call, CancellationToken cancellationToken) =>
        WithAsyncOperation(async ptr =>
        {
            await call(ptr).ConfigureAwait(false);
            return true;
        }, cancellationToken);

    // Async calls skip StreamLifetime.RunCancelableAsync so an ack callback can submit
    // work without the lifetime lock. This lock guards only admission and drain accounting.
    private IntPtr BeginAsyncOperation()
    {
        lock (_asyncGate)
        {
            ObjectDisposedException.ThrowIf(_disposeStarted != 0, this);
            var ptr = _lifetime.GetNativePointerForCall();
            _inflightAsyncOperations++;
            return ptr;
        }
    }

    private void TrackAsyncOperation(Task task)
    {
        _ = task.ContinueWith(
            static (finished, state) =>
            {
                _ = finished.Exception;
                ((ZerobusMultiplexedStream)state!).EndAsyncOperation();
            },
            this, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    private void EndAsyncOperation()
    {
        lock (_asyncGate)
        {
            if (--_inflightAsyncOperations == 0)
            {
                var drained = _asyncOperationsDrained;
                _asyncOperationsDrained = null;
                drained?.TrySetResult();
            }
        }
    }

    // Returns false when another dispose is running; `running` then completes with
    // that dispose's outcome.
    private bool BeginDispose(out Task drained, out Task<bool> running)
    {
        lock (_asyncGate)
        {
            if (_disposeStarted != 0)
            {
#if DEBUG
                DisposeJoinedForTest?.Invoke();
#endif
                drained = Task.CompletedTask;
                running = _disposeDone.Task;
                return false;
            }
            running = _disposeDone.Task;
            Volatile.Write(ref _disposeStarted, 1);
#if DEBUG
            DisposeStartedForTest?.Invoke();
#endif
            if (_inflightAsyncOperations == 0)
            {
                drained = Task.CompletedTask;
            }
            else
            {
                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _asyncOperationsDrained = completion;
                drained = completion.Task;
            }
            return true;
        }
    }

    // Dispose frees the handle and logs a close error instead of throwing it, so a
    // using block keeps the caller's exception. A close rejected because it ran from
    // an SDK callback is a misuse and still throws.
    public void Dispose()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        Task drained;
        while (!BeginDispose(out drained, out var running))
        {
            // A joined dispose that was rejected left the stream open, so try again.
            if (running.GetAwaiter().GetResult()) return;
        }
        // The successful election owns the operation drain.
        DisposeElected(drained);
    }

    private void DisposeElected(Task drained)
    {
        var rejected = false;
        var interrupted = false;
        Exception? closeError = null;
        try
        {
            // Once this thread owns the dispose, an interrupt must not skip the teardown.
            // The lifetime's write lock can also wait, behind a blocking Flush or WaitForMessageId.
            IgnoringInterrupts(() => drained.GetAwaiter().GetResult(), ref interrupted);
            IgnoringInterrupts(() => _lifetime.Dispose(true), ref interrupted);
        }
        catch (ZerobusException ex) when (ex.ErrorCode == ZerobusErrorCode.BlockingInAckCallback)
        {
            rejected = true;
            // The lifetime re-armed any interrupt it caught, and the reopen takes the async
            // gate. A contended Monitor.Enter throws before it takes the lock, so a retry is safe.
            IgnoringInterrupts(ReopenAfterRejectedDispose, ref interrupted);
            if (interrupted) Thread.CurrentThread.Interrupt();
            throw;
        }
        catch (Exception ex)
        {
            closeError = ex;
        }
        finally
        {
            if (!rejected) EndDispose();
        }
        // After EndDispose, so a listener that disposes this stream here returns at once.
        if (closeError is not null) TraceDisposeError("Dispose", closeError);
        if (interrupted) Thread.CurrentThread.Interrupt();
    }

    // Sets interrupted when an interrupt arrived, also if wait then throws; the caller re-arms it.
    private static void IgnoringInterrupts(Action wait, ref bool interrupted)
    {
        while (true)
        {
            try { wait(); return; }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
    }

    public ValueTask DisposeAsync()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        return new ValueTask(DisposeAsyncElection());
    }

    private async Task DisposeAsyncElection()
    {
        Task drained;
        while (!BeginDispose(out drained, out var running))
        {
            // A joined dispose that was rejected left the stream open, so try again.
            if (await running.ConfigureAwait(false)) return;
        }
        await DisposeAsyncCore(drained).ConfigureAwait(false);
    }

    private async Task DisposeAsyncCore(Task drained)
    {
        var rejected = false;
        Exception? closeError = null;
        try
        {
            await drained.ConfigureAwait(false);
            // The lifetime takes its write lock synchronously. Take it on a pool thread,
            // so a sync call that holds the read lock does not block the caller.
            await Task.Run(() => _lifetime.DisposeAsync().AsTask()).ConfigureAwait(false);
        }
        catch (ZerobusException ex) when (ex.ErrorCode == ZerobusErrorCode.BlockingInAckCallback)
        {
            rejected = true;
            ReopenAfterRejectedDispose();
            throw;
        }
        catch (Exception ex)
        {
            closeError = ex;
        }
        finally
        {
            if (!rejected) EndDispose();
        }
        // After EndDispose, so a listener that disposes this stream here returns at once.
        if (closeError is not null) TraceDisposeError("DisposeAsync", closeError);
    }

    private void EndDispose()
    {
        _disposeDone.TrySetResult(true);
        GC.SuppressFinalize(this);
    }

    // The lifetime undid a dispose that the native close rejected (BlockingInAckCallback),
    // so the stream stays open. Undo this wrapper's dispose too: new calls are admitted
    // again, a later dispose closes the stream, and the finalizer stays armed. A concurrent
    // dispose that waits on this one gets false and starts its own dispose.
    private void ReopenAfterRejectedDispose()
    {
        TaskCompletionSource<bool> done;
        lock (_asyncGate)
        {
            done = _disposeDone;
            _disposeDone = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _disposeStarted, 0);
        }
        done.TrySetResult(false);
    }

    internal static void TraceDisposeError(string method, Exception ex)
    {
        try { Trace.TraceError($"Zerobus: multiplexed stream close during {method} failed: {ex}"); }
        catch { /* A trace listener must not make Dispose throw. */ }
    }

    ~ZerobusMultiplexedStream() => _lifetime?.Dispose(false);
}
