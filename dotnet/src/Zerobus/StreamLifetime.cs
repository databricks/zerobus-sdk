using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Databricks.Zerobus;

// Owns the native handle and serializes close, dispose, and native operations.
internal sealed class StreamLifetime
{
    private IntPtr _ptr;
    private int _disposed;
    private int _recreateClaimed;
    private int _closeAdmissions;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);
    private readonly object _drainLock = new();
    private Task? _pendingClose;
    private List<Task>? _closeWaits;
    private StreamMetricsRegistry.Entry? _metrics;
    private (string Table, string Kind)? _metricsTags;
    private readonly object _owner;
    private readonly Func<IntPtr, bool> _isClosed;
    private readonly Action<IntPtr> _close;
    private readonly Func<IntPtr, Task> _closeAsync;
    private readonly Action<IntPtr> _free;
    private readonly bool _throwDisposeFailure;

    internal StreamLifetime(object owner, IntPtr ptr, Func<IntPtr, bool> isClosed,
        Action<IntPtr> close, Func<IntPtr, Task> closeAsync, Action<IntPtr> free, bool throwDisposeFailure)
    {
        _owner = owner;
        _ptr = ptr;
        _isClosed = isClosed;
        _close = close;
        _closeAsync = closeAsync;
        _free = free;
        _throwDisposeFailure = throwDisposeFailure;
    }

    internal (string Table, string Kind)? MetricsTags => _metricsTags;

    // Does not throw: the registry creates its instruments without failing (see EnsureInstruments).
    internal void RegisterMetrics(string table, string kind, Func<IntPtr, StreamStats> getStats,
        Func<bool>? isBusy = null)
    {
        _metricsTags = (table, kind);
        _metrics = StreamMetricsRegistry.Default.Register(this, table, kind, getStats, isBusy);
    }

    // Call it from a catch block after the stream's locks are released, never from an exception
    // filter: a filter runs before the inner finally blocks, so a listener would run under the lock.
    internal void RecordError(ZerobusException error)
    {
        if (_metricsTags is { } tags) StreamMetricsRegistry.Default.RecordError(tags.Table, tags.Kind, error);
    }

    internal void RemoveMetrics()
    {
        var entry = Interlocked.Exchange(ref _metrics, null);
        if (entry is not null) StreamMetricsRegistry.Default.Remove(entry);
    }

    internal bool TryGetStatsValue(
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy, Func<StreamStats, ulong> select, out long value)
    {
        value = 0;
        if (!_lifetimeLock.TryEnterReadLock(0)) return false;
        try
        {
            if (_disposed != 0 || _ptr == IntPtr.Zero || Volatile.Read(ref _recreateClaimed) != 0
                || isBusy?.Invoke() == true
                // Skip a running or finished close. After a failed close, _isClosed decides.
                || Volatile.Read(ref _pendingClose) is { IsFaulted: false } || _isClosed(_ptr)) return false;
            value = checked((long)select(getStats(_ptr)));
            return true;
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    internal IntPtr GetNativePointerForCall(bool allowRecreate = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, _owner);
        if (!allowRecreate && Volatile.Read(ref _recreateClaimed) != 0)
            throw ClaimedError();
        var ptr = _ptr;
        ObjectDisposedException.ThrowIf(ptr == IntPtr.Zero, _owner);
        return ptr;
    }

    /// <summary>
    /// Checks disposal before cancellation, so a disposed stream throws at the call even
    /// with an already-canceled token. The checks under the locks remain authoritative.
    /// </summary>
    internal void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed != 0, _owner);

    // Fails at once instead of waiting behind the recreate barrier; the check under
    // the lock still covers a claim made after this read.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ThrowIfClaimed()
    {
        ThrowIfDisposed();
        if (Volatile.Read(ref _recreateClaimed) != 0)
            throw ClaimedError();
    }

    internal void Close()
    {
        ThrowIfClaimed();
        StartClose(CancellationToken.None, synchronous: true).GetAwaiter().GetResult();
    }

    internal Task CloseAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        // Before the write lock, so a claimed stream does not block the caller thread.
        if (Volatile.Read(ref _recreateClaimed) != 0)
        {
            var error = ClaimedError();
            RecordError(error);
            return Task.FromException(error);
        }
        return ReportCloseErrorAsync(StartClose(cancellationToken));
    }

    private async Task ReportCloseErrorAsync(Task close)
    {
        try { await close.ConfigureAwait(false); }
        catch (ZerobusException ex) { RecordError(ex); throw; }
    }

    /// <summary>
    /// Shared async body: throws at the call when disposed, starts no native work for a
    /// canceled token, and passes the token to the close wait and the result wait.
    /// </summary>
    /// <remarks>
    /// The lease holds a resource (an ingest's rented buffer) that the call delegate releases;
    /// every path that never invokes the delegate releases it here.
    /// </remarks>
    internal Task<T> RunCancelableAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken,
        IDisposable? lease = null, bool countErrors = true, bool rejectDuringClose = false)
    {
        try
        {
            ThrowIfDisposed();
            if (cancellationToken.IsCancellationRequested)
            {
                lease?.Dispose();
                return Task.FromCanceled<T>(cancellationToken);
            }
            // Fail at once instead of waiting behind the recreate barrier; the check under
            // the lock still covers a claim made after this read.
            if (Volatile.Read(ref _recreateClaimed) != 0)
            {
                lease?.Dispose();
                var error = ClaimedError();
                if (countErrors) RecordError(error);
                return Task.FromException<T>(error);
            }
        }
        catch
        {
            lease?.Dispose();
            throw;
        }
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true, lease: lease, countErrors: countErrors,
            rejectDuringClose: rejectDuringClose);
    }

    /// <inheritdoc cref="RunCancelableAsync{T}(Func{IntPtr, Task{T}}, CancellationToken, IDisposable, bool, bool)" path="/summary"/>
    internal Task RunCancelableAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken, bool countErrors = true)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        if (Volatile.Read(ref _recreateClaimed) != 0)
        {
            var error = ClaimedError();
            if (countErrors) RecordError(error);
            return Task.FromException(error);
        }
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true, countErrors: countErrors);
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
                // The native close is idempotent, so a faulted attempt always retries it.
                if (!pending.IsFaulted)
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
        catch (ZerobusException ex) when (!synchronous) { return Task.FromException(ex); }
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
            RemoveMetrics();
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
            RemoveMetrics();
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

            shouldClose = NeedsClose(ptr);
        }

        if (shouldClose)
        {
            try
            {
                await _closeAsync(ptr).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                if (!IsRepeatedObservedCloseFailure(ex))
                    closeError ??= ex;
            }
        }

        _free(ptr);
        GC.SuppressFinalize(_owner);

        if (closeError is not null)
            ReportDisposeFailure(closeError);
    }

    private bool NeedsClose(IntPtr ptr) => _pendingClose is null or { IsFaulted: true } || !_isClosed(ptr);

    // Arrow's native close returns its final outcome again; the caller already saw this one.
    private bool IsRepeatedObservedCloseFailure(Exception error) =>
        Volatile.Read(ref _pendingClose) is { IsFaulted: true } pending && IsCloseObserved(pending)
        && pending.Exception!.InnerException is ZerobusException seen && error is ZerobusException repeated
        && (seen.ErrorCode, seen.GrpcCode, seen.Message) == (repeated.ErrorCode, repeated.GrpcCode, repeated.Message);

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
        // calls this stream against the docs cannot deadlock with native free. After a successful
        // close left the stream closed, close is skipped and free can drop queued callback calls.
        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                return;
            }

            shouldClose = disposing && NeedsClose(ptr);
        }

        if (shouldClose)
        {
            try
            {
                _close(ptr);
            }
            catch (Exception ex)
            {
                if (!IsRepeatedObservedCloseFailure(ex))
                    closeError ??= ex;
            }
        }

        _free(ptr);

        if (disposing && closeError is not null)
            ReportDisposeFailure(closeError);
    }

    private void ReportDisposeFailure(Exception error)
    {
        if (error is ZerobusException zerobusError) RecordError(zerobusError);
        if (_throwDisposeFailure)
            ExceptionDispatchInfo.Capture(error).Throw();
        StreamDiagnostics.LogDisposeFailure(error);
    }

    internal T DetachForRecreate<T>(Func<T> createReplacement, bool throwIfDisposed = false)
    {
        // Native recreation retained the source and returned the replacement before this handoff.
        // If disposal already owns the source handle, the replacement still belongs to the caller.
        // The Arrow handoff still throws ObjectDisposedException here, as before.
        if (!BeginDispose())
        {
            ObjectDisposedException.ThrowIf(throwIfDisposed, _owner);
            return createReplacement();
        }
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

    // Block new operations while recreation snapshots and replays the closed source.
    // Only Arrow streams use this claim. The gRPC ZerobusStream keeps its own flag, which blocks
    // only a second recreate: its recreate reads the source through normal calls.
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

    internal static ZerobusException ClaimedError() =>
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

    internal void AdoptRecreatedPointer(IntPtr ptr)
    {
        Debug.Assert(_ptr == IntPtr.Zero, "A recreated stream adopts its handle only once, into an empty wrapper.");
        _ptr = ptr;
    }

    // Frees the source after the replacement adopted its handle; the replacement already exists.
    internal void FinishRecreate()
    {
        DetachForRecreate<object?>(() => null, throwIfDisposed: true);
        GC.SuppressFinalize(_owner);
    }

    private bool BeginDispose()
    {
        RemoveMetrics();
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

    /// <summary>
    /// Returns the task as-is when the token cannot cancel. The default path has no extra allocation.
    /// Otherwise, cancellation stops the wait only; the native work continues.
    /// </summary>
    private Task WithCancellation(Task task, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled ? WaitWithCancellationAsync(task, cancellationToken, countErrors: false) : task;
    }

    private async Task<T> WaitWithCancellationAsync<T>(Task<T> task, CancellationToken token, bool countErrors)
    {
        try { return await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            ObserveFault(task);
            throw;
        }
        catch (ZerobusException ex) when (countErrors) { RecordError(ex); throw; }
    }

    private async Task WaitWithCancellationAsync(Task task, CancellationToken token, bool countErrors)
    {
        try { await task.WaitAsync(token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            ObserveFault(task);
            throw;
        }
        catch (ZerobusException ex) when (countErrors) { RecordError(ex); throw; }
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
        ThrowIfClaimed();
        using var handle = WithReadLock(rejectDuringClose);
        return call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void WithReadLock(Action<IntPtr> call)
    {
        ThrowIfClaimed();
        using var handle = WithReadLock();
        call(GetNativePointerForCall());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken = default,
        bool cancelResultWait = false, IDisposable? lease = null, bool allowRecreate = false, bool countErrors = false,
        bool trackOperation = true, bool rejectDuringClose = false)
    {
        ZerobusException? error = null;
        Task<T> task;
        if (rejectDuringClose)
        {
            // Fail before waiting for a close's write lock.
            try { CheckIngestAdmission(); }
            catch (ZerobusException ex)
            {
                lease?.Dispose();
                if (countErrors) RecordError(ex);
                return Task.FromException<T>(ex);
            }
            catch { lease?.Dispose(); throw; }
        }
        try { _lifetimeLock.EnterReadLock(); }
        catch { lease?.Dispose(); throw; }
        try
        {
            IntPtr ptr;
            try { ptr = GetNativePointerForCall(allowRecreate); }
            catch (ZerobusException ex) { lease?.Dispose(); error = ex; return Task.FromException<T>(ex); }
            catch { lease?.Dispose(); throw; }
            var pending = Volatile.Read(ref _pendingClose);
            if (rejectDuringClose)
            {
                try { CheckIngestAdmission(); }
                catch (ZerobusException ex) { lease?.Dispose(); error = ex; return Task.FromException<T>(ex); }
                catch { lease?.Dispose(); throw; }
            }
            else if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, cancelResultWait: cancelResultWait, lease: lease, allowRecreate: allowRecreate, countErrors: countErrors, trackOperation: trackOperation);
            // Checked under the lock, so a cancel during a close wait starts no native call.
            if (cancellationToken.IsCancellationRequested)
            {
                lease?.Dispose();
                return Task.FromCanceled<T>(cancellationToken);
            }
            if (!trackOperation) return call(ptr);
            BeginAsyncOperation();
            try { task = call(ptr); }
            catch (ZerobusException ex) { EndAsyncOperation(); error = ex; return Task.FromException<T>(ex); }
            catch { EndAsyncOperation(); throw; }
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
            if (countErrors && error is not null) RecordError(error);
        }
        return TrackAsyncOperation(task, cancellationToken, cancelResultWait, countErrors);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Task WithReadLockAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken = default,
        bool cancelResultWait = false, bool countErrors = false)
    {
        ZerobusException? error = null;
        Task task;
        _lifetimeLock.EnterReadLock();
        try
        {
            IntPtr ptr;
            try { ptr = GetNativePointerForCall(); }
            catch (ZerobusException ex) { error = ex; return Task.FromException(ex); }
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, cancelResultWait: cancelResultWait, countErrors: countErrors);
            if (cancellationToken.IsCancellationRequested)
                return Task.FromCanceled(cancellationToken);
            BeginAsyncOperation();
            try { task = call(ptr); }
            catch (ZerobusException ex) { EndAsyncOperation(); error = ex; return Task.FromException(ex); }
            catch { EndAsyncOperation(); throw; }
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
            if (countErrors && error is not null) RecordError(error);
        }
        return TrackAsyncOperation(task, cancellationToken, cancelResultWait, countErrors);
    }

    // Called after the read lock is released, so a task that has already failed, or fails while
    // this runs, is never counted under the lock; the open async operation still holds a dispose's
    // drain. Ends the operation when the task completes and counts its error once: in the
    // cancelable wait when it wraps the task, else in the completion.
    private Task<T> TrackAsyncOperation<T>(Task<T> task, CancellationToken token, bool cancelResultWait, bool countErrors)
    {
        var waitCounts = cancelResultWait && token.CanBeCanceled;
        var tracked = CompleteAsyncOperation(task, countErrors && !waitCounts);
        return waitCounts ? WaitWithCancellationAsync(tracked, token, countErrors) : tracked;
    }

    private Task TrackAsyncOperation(Task task, CancellationToken token, bool cancelResultWait, bool countErrors)
    {
        var waitCounts = cancelResultWait && token.CanBeCanceled;
        var tracked = CompleteAsyncOperation(task, countErrors && !waitCounts);
        return waitCounts ? WaitWithCancellationAsync(tracked, token, countErrors) : tracked;
    }

    private async Task<T> AfterCloseAsync<T>(Task pending, Func<IntPtr, Task<T>> call, CancellationToken cancellationToken,
        bool cancelResultWait, IDisposable? lease, bool allowRecreate, bool countErrors, bool trackOperation)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The wait was canceled, so the call delegate never ran and would leak the lease.
            lease?.Dispose();
            throw;
        }
        catch { /* run against the closed stream */ }
        return await WithReadLockAsync(call, cancellationToken, cancelResultWait: cancelResultWait, lease: lease,
            allowRecreate: allowRecreate, countErrors: countErrors, trackOperation: trackOperation).ConfigureAwait(false);
    }

    private async Task AfterCloseAsync(Task pending, Func<IntPtr, Task> call, CancellationToken cancellationToken,
        bool cancelResultWait, bool countErrors)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch { /* run against the closed stream */ }
        await WithReadLockAsync(call, cancellationToken, cancelResultWait: cancelResultWait, countErrors: countErrors).ConfigureAwait(false);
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
    private async Task<T> CompleteAsyncOperation<T>(Task<T> task, bool countErrors)
    {
        ZerobusException? error = null;
        try
        {
            return await task.ConfigureAwait(false);
        }
        catch (ZerobusException ex) when (countErrors)
        {
            error = ex;
            throw;
        }
        finally
        {
            EndAsyncOperation();
            // After the drain signal, so a listener cannot block a dispose that waits for it.
            if (error is not null) RecordError(error);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private async Task CompleteAsyncOperation(Task task, bool countErrors)
    {
        ZerobusException? error = null;
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (ZerobusException ex) when (countErrors)
        {
            error = ex;
            throw;
        }
        finally
        {
            EndAsyncOperation();
            // After the drain signal, so a listener cannot block a dispose that waits for it.
            if (error is not null) RecordError(error);
        }
    }

    internal readonly struct LockHandle(StreamLifetime owner, bool write) : IDisposable
    {
        public void Dispose() { if (write) owner._lifetimeLock.ExitWriteLock(); else owner._lifetimeLock.ExitReadLock(); }
    }

}
