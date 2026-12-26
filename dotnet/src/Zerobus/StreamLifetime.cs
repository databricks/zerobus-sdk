using System.Runtime.CompilerServices;

namespace Databricks.Zerobus;

// Owns the native handle and serializes close, dispose, and native operations.
internal sealed class StreamLifetime
{
    private IntPtr _ptr;
    private int _disposed;
    private int _closeAdmissions;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);
    private readonly object _drainLock = new();
    private Task? _pendingClose;
    private List<Task>? _closeWaits;
    private readonly object _owner;
    private readonly Func<IntPtr, bool> _isClosed;
    private readonly Action<IntPtr> _close;
    private readonly Func<IntPtr, Task> _closeAsync;
    private readonly Action<IntPtr> _free;

    internal StreamLifetime(object owner, IntPtr ptr, Func<IntPtr, bool> isClosed,
        Action<IntPtr> close, Func<IntPtr, Task> closeAsync, Action<IntPtr> free)
    {
        _owner = owner;
        _ptr = ptr;
        _isClosed = isClosed;
        _close = close;
        _closeAsync = closeAsync;
        _free = free;
    }

    internal IntPtr GetNativePointerForCall()
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, _owner);
        var ptr = _ptr;
        ObjectDisposedException.ThrowIf(ptr == IntPtr.Zero, _owner);
        return ptr;
    }

    /// <summary>
    /// Checks disposal before cancellation, so a disposed stream throws at the call even
    /// with an already-canceled token. The checks under the locks remain authoritative.
    /// </summary>
    internal void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed != 0, _owner);

    internal void Close()
    {
        ThrowIfDisposed();
        StartClose(CancellationToken.None, synchronous: true).GetAwaiter().GetResult();
    }

    internal Task CloseAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return StartClose(cancellationToken);
    }

    /// <summary>
    /// Shared async body: throws at the call when disposed, starts no native work for a
    /// canceled token, and passes the token to the close wait and the result wait.
    /// </summary>
    internal Task<T> RunCancelableAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken,
        bool rejectDuringClose = false)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<T>(cancellationToken);
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true, rejectDuringClose: rejectDuringClose);
    }

    /// <inheritdoc cref="RunCancelableAsync{T}(Func{IntPtr, Task{T}}, CancellationToken, bool)"/>
    internal Task RunCancelableAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true);
    }

    private Task StartClose(CancellationToken cancellationToken, bool synchronous = false)
    {
        TaskCompletionSource? completion = null;
        IntPtr ptr = IntPtr.Zero;
        Task pending;
        Task wait;
        EnterClosingWriteLock();
        try
        {
            if (!synchronous && cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
            ptr = GetNativePointerForCall();
            pending = _pendingClose!;
            if (pending is { IsCompleted: true } && IsCloseObserved(pending))
            {
                // A close that failed before the native close ran left the stream open: try again.
                if (!pending.IsFaulted || _isClosed(ptr))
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
            {
                wait = pending;
            }
            else
            {
                wait = ObserveCloseAsync(pending, cancellationToken);
                _closeWaits ??= [];
                _closeWaits.RemoveAll(static task => task.IsCompleted);
                _closeWaits.Add(wait);
            }
        }
        finally { ExitClosingWriteLock(); }

        if (completion is not null)
        {
            if (synchronous) RunClose(ptr, completion);
            else _ = RunCloseAsync(ptr, completion);
        }
        return wait;
    }

    private void RunClose(IntPtr ptr, TaskCompletionSource completion)
    {
        try
        {
            _asyncOperationsDrained.Wait();
            BeginAsyncOperation();
            try
            {
                // A failed stream may still have unacknowledged records; let native close report them.
                _close(ptr);
            }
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
            try
            {
                // A failed stream may still have unacknowledged records; let native close report them.
                await _closeAsync(ptr).ConfigureAwait(false);
            }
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

    internal async ValueTask DisposeAsync()
    {
        if (!BeginDispose()) return;

        IntPtr ptr = IntPtr.Zero;
        var shouldClose = false;
        Exception? closeError = await UnobservedCloseErrorAsync().ConfigureAwait(false);
        await WaitForDrainAsync().ConfigureAwait(false);

        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                return;
            }

            shouldClose = _pendingClose is null || !_isClosed(ptr);
        }

        if (shouldClose)
        {
            try
            {
                await _closeAsync(ptr).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        _free(ptr);
        GC.SuppressFinalize(_owner);

        if (closeError is not null)
            StreamDiagnostics.LogDisposeFailure(closeError);
    }

    internal void Dispose(bool disposing)
    {
        DisposeCore(disposing);
        if (disposing) GC.SuppressFinalize(_owner);
    }

    private void DisposeCore(bool disposing)
    {
        if (!BeginDispose()) return;

        Exception? closeError = UnobservedCloseErrorAsync().GetAwaiter().GetResult();
        IntPtr ptr;
        bool shouldClose;
        // Close and free outside the write lock, as DisposeAsync does, so an ack callback that
        // calls this stream against the docs cannot deadlock with native free. After an earlier
        // close left the stream closed, close is skipped and free can drop queued callback calls.
        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                return;
            }

            shouldClose = disposing && (_pendingClose is null || !_isClosed(ptr));
        }

        if (shouldClose)
        {
            try
            {
                _close(ptr);
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        _free(ptr);

        if (disposing && closeError is not null)
            StreamDiagnostics.LogDisposeFailure(closeError);
    }

    internal T DetachForRecreate<T>(Func<T> createReplacement)
    {
        // Native recreation retained the source and returned the replacement before this handoff.
        // If disposal already owns the source handle, the replacement still belongs to the caller.
        if (!BeginDispose()) return createReplacement();
        var pending = Volatile.Read(ref _pendingClose);
        if (pending is not null)
        {
            try { pending.GetAwaiter().GetResult(); } catch { }
        }

        IntPtr oldPtr;
        using (WithWriteLock())
            oldPtr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        var replacement = createReplacement();

        // Free the old native stream (don't close it: it already failed or closed), outside the
        // write lock like Dispose. Queued ack and error callbacks on the old stream can be lost.
        if (oldPtr != IntPtr.Zero)
            _free(oldPtr);
        return replacement;
    }

    private bool BeginDispose()
    {
        EnterClosingWriteLock();
        try { return Interlocked.CompareExchange(ref _disposed, 1, 0) == 0; }
        finally { ExitClosingWriteLock(); }
    }

    // A close or dispose is admitted, then waits for the write lock. Ingests see the
    // admission and fail at once instead of queuing behind the lock.
    private void EnterClosingWriteLock()
    {
        Interlocked.Increment(ref _closeAdmissions);
        try { _lifetimeLock.EnterWriteLock(); }
        catch
        {
            Interlocked.Decrement(ref _closeAdmissions);
            throw;
        }
    }

    private void ExitClosingWriteLock()
    {
        _lifetimeLock.ExitWriteLock();
        Interlocked.Decrement(ref _closeAdmissions);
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

    private Task WaitForDrainAsync()
    {
        if (_asyncOperationsDrained.IsSet) return Task.CompletedTask;
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ThreadPool.RegisterWaitForSingleObject(_asyncOperationsDrained.WaitHandle,
            static (state, _) => ((TaskCompletionSource)state!).TrySetResult(),
            completion, Timeout.Infinite, executeOnlyOnce: true);
        return completion.Task;
    }

    /// <summary>
    /// Returns the task as-is when the token cannot cancel. The default path has no extra allocation.
    /// Otherwise, cancellation stops the wait only; the native work continues.
    /// </summary>
    private static Task<T> WithCancellation<T>(Task<T> task, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled ? WaitWithCancellationAsync(task, cancellationToken) : task;
    }

    private static Task WithCancellation(Task task, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled ? WaitWithCancellationAsync(task, cancellationToken) : task;
    }

    private static async Task<T> WaitWithCancellationAsync<T>(Task<T> task, CancellationToken token)
    {
        try { return await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            ObserveFault(task);
            throw;
        }
    }

    private static async Task WaitWithCancellationAsync(Task task, CancellationToken token)
    {
        try { await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            ObserveFault(task);
            throw;
        }
    }

    private static void ObserveFault(Task task)
    {
        _ = task.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private void CheckIngestAdmission()
    {
        ThrowIfDisposed();
        var pending = Volatile.Read(ref _pendingClose);
        if (Volatile.Read(ref _closeAdmissions) != 0 || pending is { IsCompleted: false })
            throw new ZerobusException("The stream is closing or closed.", isRetryable: false,
                ZerobusErrorCode.InvalidState, grpcCode: null);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal T WithReadLock<T>(Func<IntPtr, T> call, bool rejectDuringClose = false)
    {
        using var handle = WithReadLock(rejectDuringClose);
        return call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void WithReadLock(Action<IntPtr> call)
    {
        using var handle = WithReadLock();
        call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken = default,
        bool cancelResultWait = false, bool trackOperation = true, bool rejectDuringClose = false)
    {
        if (rejectDuringClose)
        {
            // Fail before waiting for a close's write lock.
            try { CheckIngestAdmission(); }
            catch (ZerobusException ex) { return Task.FromException<T>(ex); }
        }
        _lifetimeLock.EnterReadLock();
        try
        {
            var ptr = GetNativePointerForCall();
            var pending = Volatile.Read(ref _pendingClose);
            if (rejectDuringClose)
            {
                try { CheckIngestAdmission(); }
                catch (ZerobusException ex) { return Task.FromException<T>(ex); }
            }
            else if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, cancelResultWait, trackOperation);
            // Checked under the lock, so a cancel during a close wait starts no native call.
            if (cancellationToken.IsCancellationRequested)
                return Task.FromCanceled<T>(cancellationToken);
            if (!trackOperation) return call(ptr);
            BeginAsyncOperation();
            Task<T> task;
            try { task = CompleteAsyncOperation(call(ptr)); }
            catch (ZerobusException ex) { EndAsyncOperation(); return Task.FromException<T>(ex); }
            catch { EndAsyncOperation(); throw; }
            return cancelResultWait ? WithCancellation(task, cancellationToken) : task;
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Task WithReadLockAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken = default,
        bool cancelResultWait = false)
    {
        _lifetimeLock.EnterReadLock();
        try
        {
            var ptr = GetNativePointerForCall();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, cancelResultWait);
            if (cancellationToken.IsCancellationRequested)
                return Task.FromCanceled(cancellationToken);
            BeginAsyncOperation();
            Task task;
            try { task = CompleteAsyncOperation(call(ptr)); }
            catch (ZerobusException ex) { EndAsyncOperation(); return Task.FromException(ex); }
            catch { EndAsyncOperation(); throw; }
            return cancelResultWait ? WithCancellation(task, cancellationToken) : task;
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    private async Task<T> AfterCloseAsync<T>(Task pending, Func<IntPtr, Task<T>> call, CancellationToken cancellationToken,
        bool cancelResultWait, bool trackOperation)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch { /* run against the closed stream */ }
        return await WithReadLockAsync(call, cancellationToken, cancelResultWait, trackOperation).ConfigureAwait(false);
    }

    private async Task AfterCloseAsync(Task pending, Func<IntPtr, Task> call, CancellationToken cancellationToken,
        bool cancelResultWait)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch { /* run against the closed stream */ }
        await WithReadLockAsync(call, cancellationToken, cancelResultWait).ConfigureAwait(false);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal LockHandle WithReadLock(bool rejectDuringClose = false)
    {
        if (rejectDuringClose)
        {
            // Fail before waiting for a close's write lock.
            CheckIngestAdmission();
            _lifetimeLock.EnterReadLock();
            try
            {
                CheckIngestAdmission();
                return new LockHandle(this, write: false);
            }
            catch
            {
                _lifetimeLock.ExitReadLock();
                throw;
            }
        }

        while (true)
        {
            _lifetimeLock.EnterReadLock();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is null || pending.IsCompleted)
                return new LockHandle(this, write: false);
            _lifetimeLock.ExitReadLock();
            try { pending.GetAwaiter().GetResult(); } catch { /* run against the closed stream */ }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private LockHandle WithWriteLock()
    {
        _lifetimeLock.EnterWriteLock();
        _asyncOperationsDrained.Wait();
        return new LockHandle(this, write: true);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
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

    internal readonly struct LockHandle(StreamLifetime owner, bool write) : IDisposable
    {
        public void Dispose() { if (write) owner._lifetimeLock.ExitWriteLock(); else owner._lifetimeLock.ExitReadLock(); }
    }

}
