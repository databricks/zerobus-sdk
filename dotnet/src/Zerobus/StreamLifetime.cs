using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Databricks.Zerobus;

// Owns the native handle and serializes close, dispose, and native operations.
internal sealed class StreamLifetime
{
    private IntPtr _ptr;
    private int _disposed;
    // Set once a dispose has freed the handle. Until then, a disposed mux stream
    // reports closed (see IsClosedNonBlocking).
    private int _disposeCompleted;
    private int _recreateClaimed;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);
    private readonly object _drainLock = new();
    private readonly object _closeLock = new();
    private CloseAttempt? _attempt;
    private StreamMetricsRegistry.Entry? _metrics;
    private (string Table, string Kind)? _metricsTags;
    private readonly object _owner;
    private readonly Func<IntPtr, bool> _isClosed;
    private readonly Action<IntPtr> _close;
    private readonly Func<IntPtr, Task> _closeAsync;
    private readonly Action<IntPtr> _free;
    // Close an already-closed Arrow or multiplexed stream to report a stored
    // background failure.
    private readonly bool _closeAlreadyClosed;
    // Ordinary and Arrow streams report a close failure to every caller that joins the attempt.
    // A multiplexed stream reports it once outside SDK callbacks.
    private readonly bool _reportEachJoinedClose;

    internal StreamLifetime(object owner, IntPtr ptr, Func<IntPtr, bool> isClosed,
        Action<IntPtr> close, Func<IntPtr, Task> closeAsync, Action<IntPtr> free, bool closeAlreadyClosed,
        bool reportEachJoinedClose = true)
    {
        _owner = owner;
        _ptr = ptr;
        _isClosed = isClosed;
        _close = close;
        _closeAsync = closeAsync;
        _free = free;
        _closeAlreadyClosed = closeAlreadyClosed;
        _reportEachJoinedClose = reportEachJoinedClose;
    }

    // Only before the owner is published. Used when allocation must precede native creation.
    internal void Initialize(IntPtr ptr) => _ptr = ptr;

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
                || Volatile.Read(ref _attempt)?.Done is { IsFaulted: false } || _isClosed(_ptr)) return false;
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

    private sealed class CloseAttempt
    {
        internal readonly TaskCompletionSource Completion;
        internal CloseAttempt(TaskCompletionSource? completion = null) =>
            Completion = completion ?? new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task Done => Completion.Task;
        internal readonly List<Task> Handoffs = [];
        internal bool Admitted;
        internal bool Reported;
    }

#if DEBUG
    internal static Action? ClosePublishedForTest;
    internal static Action? BeforeCloseErrorClaimForTest;
    internal Func<Task> CloseObserverForTest()
    {
        var attempt = Volatile.Read(ref _attempt)!;
        return () => ObserveCloseAsync(attempt, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            CancellationToken.None, reportEach: false);
    }
    internal int CloseHandoffCountForTest { get { lock (_closeLock) return _attempt?.Handoffs.Count ?? 0; } }
    internal void SetPendingCloseForTest(TaskCompletionSource? completion)
    {
        lock (_closeLock)
        {
            if (completion is null) { _attempt = null; return; }
            _attempt = new CloseAttempt(completion) { Admitted = true, Reported = true };
        }
    }
#endif

    // Publish the attempt and register the caller before starting its body.
    private (CloseAttempt Attempt, bool Winner, bool Retry, bool PreviousAdmitted, TaskCompletionSource Handoff, bool ReportEach)
        ElectClose()
    {
        lock (_closeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, _owner);
            var current = _attempt;
            var retry = current is not null && current.Done.IsCompleted &&
                (!current.Admitted || (current.Done.IsFaulted && current.Reported));
            var winner = current is null || retry;
            var previousAdmitted = current?.Admitted ?? false;
            if (winner) Volatile.Write(ref _attempt, current = new CloseAttempt());
            var handoff = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            current!.Handoffs.RemoveAll(static task => task.IsCompleted);
            current.Handoffs.Add(handoff.Task);
            return (current, winner, retry, previousAdmitted, handoff, _reportEachJoinedClose);
        }
    }

    internal Task MuxCloseAsync(Func<Action, Task> startClose, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
        var election = ElectClose();
        var wait = ObserveCloseAsync(election.Attempt, election.Handoff, cancellationToken, election.ReportEach);
        if (election.Winner)
        {
#if DEBUG
            ClosePublishedForTest?.Invoke();
#endif
            _ = RunMuxCloseAsync(election.Attempt, election.Retry, election.PreviousAdmitted, startClose);
        }
        return wait;
    }

    // A retry after an admitted close that already closed the stream completes at once,
    // with that close's result. Returns true when the retry completed.
    private bool CompleteRetryIfClosed(CloseAttempt attempt, IntPtr ptr, bool retry, bool previousAdmitted)
    {
        if (!retry || !previousAdmitted || !_isClosed(ptr)) return false;
        attempt.Admitted = true;
        attempt.Completion.TrySetResult();
        return true;
    }

    private async Task RunMuxCloseAsync(CloseAttempt attempt, bool retry, bool previousAdmitted, Func<Action, Task> startClose)
    {
        try
        {
            // Disposal waits for Done, so the pointer stays live through this probe.
            if (CompleteRetryIfClosed(attempt, _ptr, retry, previousAdmitted)) return;
            await startClose(() => attempt.Admitted = true).ConfigureAwait(false);
            attempt.Completion.TrySetResult();
        }
        catch (Exception ex) { attempt.Completion.TrySetException(ex); }
    }

    private async Task ObserveCloseAsync(CloseAttempt attempt, TaskCompletionSource handoff, CancellationToken token, bool reportEach)
    {
        // Check on the caller's thread before the first await. A mux close started in an
        // SDK callback leaves its failure unclaimed so a later close can still report it.
        var claim = _reportEachJoinedClose
            || !(MultiplexedCallbackScope.InCallback || Native.NativeCallbackScope.IsActive);
        try
        {
            try { await WithCancellation(attempt.Done, token).ConfigureAwait(false); }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { throw; }
            catch { /* Claim the failure under the close lock. */ }
#if DEBUG
            if (attempt.Done.IsFaulted) BeforeCloseErrorClaimForTest?.Invoke();
#endif
            var error = ClaimCloseError(attempt, claim);
            // A failure before admission goes to every caller and stays unclaimed, so Dispose
            // still closes the stream. A close from a callback always sees the failure.
            if ((!claim || reportEach || !attempt.Admitted) && attempt.Done.IsFaulted)
                error = attempt.Done.Exception!.InnerException;
            if (error is not null) ExceptionDispatchInfo.Capture(error).Throw();
        }
        finally { handoff.TrySetResult(); }
    }

    private Exception? ClaimCloseError(CloseAttempt attempt, bool claim = true)
    {
        lock (_closeLock)
        {
            if (!attempt.Admitted || !attempt.Done.IsFaulted || attempt.Reported) return null;
            if (claim) attempt.Reported = true;
            return attempt.Done.Exception!.InnerException!;
        }
    }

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
        IDisposable? lease = null, bool countErrors = true)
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
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true, lease: lease, countErrors: countErrors);
    }

    /// <inheritdoc cref="RunCancelableAsync{T}(Func{IntPtr, Task{T}}, CancellationToken, IDisposable, bool)" path="/summary"/>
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
        IntPtr ptr;
        (CloseAttempt Attempt, bool Winner, bool Retry, bool PreviousAdmitted, TaskCompletionSource Handoff, bool ReportEach) election;
        _lifetimeLock.EnterWriteLock();
        try
        {
            if (!synchronous && cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
            ptr = GetNativePointerForCall();
            election = ElectClose();
        }
        catch (ZerobusException ex) when (!synchronous) { return Task.FromException(ex); }
        finally { _lifetimeLock.ExitWriteLock(); }

        // A sync winner closes on this thread, before its observer exists, so the caller
        // waits on the attempt without a thread-pool hop. The handoff is still registered.
        if (synchronous && election.Winner)
        {
#if DEBUG
            ClosePublishedForTest?.Invoke();
#endif
            RunClose(ptr, election.Attempt, election.Retry, election.PreviousAdmitted);
        }
        // A sync joiner waits on its own thread before its observer exists, so the observer
        // then claims inline. An interrupted joiner claims nothing, and a later close reports it.
        if (synchronous && !election.Winner)
        {
            try { election.Attempt.Done.Wait(); }
            catch (AggregateException) { /* The observer claims it below. */ }
            catch (ThreadInterruptedException) { election.Handoff.TrySetResult(); throw; }
        }
        var wait = ObserveCloseAsync(election.Attempt, election.Handoff, cancellationToken, election.ReportEach);
        if (election.Winner && !synchronous)
        {
#if DEBUG
            ClosePublishedForTest?.Invoke();
#endif
            _ = RunCloseAsync(ptr, election.Attempt, election.Retry, election.PreviousAdmitted);
        }
        return wait;
    }

    private void RunClose(IntPtr ptr, CloseAttempt attempt, bool retry, bool previousAdmitted)
    {
        try
        {
            if (CompleteRetryIfClosed(attempt, ptr, retry, previousAdmitted)) return;
            _asyncOperationsDrained.Wait();
            BeginAsyncOperation();
            try
            {
                if (_closeAlreadyClosed || !_isClosed(ptr))
                {
                    attempt.Admitted = true;
                    _close(ptr);
                }
            }
            finally { EndAsyncOperation(); }
            RemoveMetrics();
            attempt.Completion.TrySetResult();
        }
        catch (Exception ex) { attempt.Completion.TrySetException(ex); }
    }

    private async Task RunCloseAsync(IntPtr ptr, CloseAttempt attempt, bool retry, bool previousAdmitted)
    {
        try
        {
            if (CompleteRetryIfClosed(attempt, ptr, retry, previousAdmitted)) return;
            await WaitForDrainAsync().ConfigureAwait(false);
            BeginAsyncOperation();
            try
            {
                if (_closeAlreadyClosed || !_isClosed(ptr))
                {
                    attempt.Admitted = true;
                    await _closeAsync(ptr).ConfigureAwait(false);
                }
            }
            finally { EndAsyncOperation(); }
            RemoveMetrics();
            attempt.Completion.TrySetResult();
        }
        catch (Exception ex) { attempt.Completion.TrySetException(ex); }
    }

    internal async ValueTask DisposeAsync()
    {
        if (!BeginDispose(out var attempt, out var handoffs)) return;
        await DisposeAsyncCore(attempt, handoffs).ConfigureAwait(false);
    }

    // A dispose is complete once the handle is freed, even if the close error is then
    // rethrown. Only a rejected close (see UndoRejectedDispose) leaves it incomplete.
    private void MarkDisposeCompleted() => Volatile.Write(ref _disposeCompleted, 1);

    private async ValueTask DisposeAsyncCore(CloseAttempt? attempt, Task[] handoffs)
    {
        IntPtr ptr = IntPtr.Zero;
        var shouldClose = false;
        Exception? closeError = await UnobservedCloseErrorAsync(attempt, handoffs).ConfigureAwait(false);
        await WaitForDrainAsync().ConfigureAwait(false);

        using (WithWriteLock())
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                MarkDisposeCompleted();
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
            catch (ZerobusException ex) when (ex.ErrorCode == ZerobusErrorCode.BlockingInAckCallback)
            {
                UndoRejectedDispose(ptr);
                throw;
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        _free(ptr);
        MarkDisposeCompleted();
        GC.SuppressFinalize(_owner);

        if (closeError is not null)
        {
            if (closeError is ZerobusException zerobusError) RecordError(zerobusError);
            ExceptionDispatchInfo.Capture(closeError).Throw();
        }
    }

    internal void Dispose(bool disposing)
    {
        // Only the call that began the dispose marks it complete, so a second
        // call that returns early cannot end a dispose that is still running.
        // A rejected dispose is undone, so it is not complete and the
        // finalizer stays armed.
        if (BeginDispose(out var attempt, out var handoffs)) DisposeCore(disposing, attempt, handoffs);
        else if (disposing) GC.SuppressFinalize(_owner);
    }

    private void DisposeCore(bool disposing, CloseAttempt? attempt, Task[] handoffs)
    {
        // This call owns the dispose, so an interrupt must not skip the free (the handle would
        // leak). Wait through it, then re-arm it for the caller's next blocking call.
        var interrupted = false;
        try { DisposeOwned(disposing, attempt, handoffs, ref interrupted); }
        finally { if (interrupted) Thread.CurrentThread.Interrupt(); }
    }

    private void DisposeOwned(bool disposing, CloseAttempt? attempt, Task[] handoffs, ref bool interrupted)
    {
        Exception? closeError = WaitThroughInterrupts(UnobservedCloseErrorAsync(attempt, handoffs), ref interrupted);
        IntPtr ptr;
        bool shouldClose;
        // Close and free outside the write lock, as DisposeAsync does, so an ack callback that
        // calls this stream against the docs cannot deadlock with native free. When NeedsClose
        // is false (a closed gRPC stream, or an Arrow stream that a close already ran on), close
        // is skipped and free can drop queued ack and error calls. The finalizer runs with
        // disposing == false: it never calls close, so it frees with no caller to report to.
        using (WithWriteLockThroughInterrupts(ref interrupted))
        {
            ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr == IntPtr.Zero)
            {
                MarkDisposeCompleted();
                if (disposing) GC.SuppressFinalize(_owner);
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
            catch (ZerobusException ex) when (ex.ErrorCode == ZerobusErrorCode.BlockingInAckCallback)
            {
                UndoRejectedDispose(ptr);
                throw;
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        _free(ptr);
        MarkDisposeCompleted();
        if (disposing) GC.SuppressFinalize(_owner);

        if (disposing && closeError is not null)
        {
            if (closeError is ZerobusException zerobusError) RecordError(zerobusError);
            ExceptionDispatchInfo.Capture(closeError).Throw();
        }
    }

    // The native close reported BlockingInAckCallback and did not close the stream.
    // Put the handle back and undo the dispose state, so the stream stays open and
    // no queued record is lost. While _disposed is 1 no other path writes _ptr.
    private void UndoRejectedDispose(IntPtr ptr)
    {
        var previous = Interlocked.CompareExchange(ref _ptr, ptr, IntPtr.Zero);
        Debug.Assert(previous == IntPtr.Zero, "A rejected dispose restores an empty handle slot.");
        lock (_closeLock) Volatile.Write(ref _disposed, 0);
    }

    // With closeAlreadyClosed (Arrow) and no close attempt, close even a closed stream, so a
    // background failure is reported.
    private bool NeedsClose(IntPtr ptr) =>
        (_closeAlreadyClosed && !(_attempt?.Admitted ?? false)) || !_isClosed(ptr);

    internal T DetachForRecreate<T>(Func<T> createReplacement, bool throwIfDisposed = false)
    {
        // Native recreation retained the source and returned the replacement before this handoff.
        // If disposal already owns the source handle, the replacement still belongs to the caller.
        // The Arrow handoff still throws ObjectDisposedException here, as before.
        if (!BeginDispose(out var attempt, out _))
        {
            ObjectDisposedException.ThrowIf(throwIfDisposed, _owner);
            return createReplacement();
        }
        var pending = attempt?.Done;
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
        var pending = Volatile.Read(ref _attempt)?.Done;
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

    private bool BeginDispose(out CloseAttempt? attempt, out Task[] handoffs)
    {
        RemoveMetrics();
        // The write lock is the barrier: calls that hold the read lock finish before the
        // dispose starts. A mux DisposeAsync takes this lock on a pool thread (see the mux
        // wrapper); ordinary and Arrow DisposeAsync take it on the caller's thread.
        _lifetimeLock.EnterWriteLock();
        try
        {
            lock (_closeLock)
            {
                attempt = _attempt;
                handoffs = attempt?.Handoffs.ToArray() ?? [];
                if (_disposed != 0) return false;
                Volatile.Write(ref _disposed, 1);
                return true;
            }
        }
        finally { _lifetimeLock.ExitWriteLock(); }
    }

    private async Task<Exception?> UnobservedCloseErrorAsync(CloseAttempt? attempt, Task[] handoffs)
    {
        if (attempt is null) return null;
        try { await attempt.Done.ConfigureAwait(false); } catch { }
        await Task.WhenAll(handoffs).ConfigureAwait(false);
        return ClaimCloseError(attempt);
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

    // Multiplexed streams only: reports closed at once while a close or dispose
    // runs, instead of waiting for it (a close can wait up to the flush timeout,
    // and a headers provider that polls IsClosed must not wait behind it).
    // Ordinary streams keep the waiting behavior of WithReadLock.
    // A dispose that has not finished reports closed and never reads the handle,
    // because that dispose frees it. Once it finishes, IsClosed throws.
    internal bool IsClosedNonBlocking()
    {
        if (Volatile.Read(ref _disposed) != 0) return DisposedIsClosed();
        var pending = Volatile.Read(ref _attempt)?.Done;
        if (pending is not null && !pending.IsCompleted) return true;
        if (!_lifetimeLock.TryEnterReadLock(0)) return true;
        try
        {
            // Dispose takes the write lock before it frees the handle, so the
            // pointer stays live while this read lock is held.
            if (Volatile.Read(ref _disposed) != 0) return DisposedIsClosed();
            var ptr = _ptr;
            ObjectDisposedException.ThrowIf(ptr == IntPtr.Zero, _owner);
            return _isClosed(ptr);
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    private bool DisposedIsClosed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeCompleted) != 0, _owner);
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal T WithReadLock<T>(Func<IntPtr, T> call)
    {
        ThrowIfClaimed();
        using var handle = WithReadLock();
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
        bool trackOperation = true)
    {
        ZerobusException? error = null;
        Task<T> task;
        _lifetimeLock.EnterReadLock();
        try
        {
            IntPtr ptr;
            try { ptr = GetNativePointerForCall(allowRecreate); }
            catch (ZerobusException ex) { lease?.Dispose(); error = ex; return Task.FromException<T>(ex); }
            catch { lease?.Dispose(); throw; }
            var pending = Volatile.Read(ref _attempt)?.Done;
            if (pending is not null && !pending.IsCompleted)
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
            var pending = Volatile.Read(ref _attempt)?.Done;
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
    internal LockHandle WithReadLock()
    {
        while (true)
        {
            _lifetimeLock.EnterReadLock();
            var pending = Volatile.Read(ref _attempt)?.Done;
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

    // WithWriteLock for a dispose that owns the handle: an interrupt neither skips the lock nor
    // leaves it held. The caller re-arms the interrupt after the free.
    private LockHandle WithWriteLockThroughInterrupts(ref bool interrupted)
    {
        while (true)
        {
            try { _lifetimeLock.EnterWriteLock(); break; }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
        while (true)
        {
            try { _asyncOperationsDrained.Wait(); break; }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
        return new LockHandle(this, write: true);
    }

    private static T WaitThroughInterrupts<T>(Task<T> task, ref bool interrupted)
    {
        while (true)
        {
            try { return task.GetAwaiter().GetResult(); }
            catch (ThreadInterruptedException) { interrupted = true; }
        }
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
