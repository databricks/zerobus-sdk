using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// Represents an active JSON or Protocol Buffer stream for ingesting records.
/// Records can be ingested concurrently and will be acknowledged asynchronously.
/// </summary>
/// <remarks>See <see cref="TypedZerobusStream"/> for stream lifecycle guidance.</remarks>
[Obsolete("Use JsonZerobusStream or ProtoZerobusStream. This type will be removed in 2.0.0.", DiagnosticId = "ZEROBUS0001")]
public sealed class ZerobusStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private int _inflightAsyncOperations;
    private readonly ManualResetEventSlim _asyncOperationsDrained = new(initialState: true);
    private readonly object _drainLock = new();
    private Task? _pendingClose;
    private int _closeAdmissions;
    private List<Task>? _closeWaits;
    private int _recreateClaimed;

    internal long AckKey { get; }

    internal ZerobusStream(IntPtr ptr, long ackKey = 0)
    {
        AckKey = ackKey;
        _ptr = ptr;
    }

    /// <summary>
    /// Returns whether the stream has been closed
    /// </summary>
    /// <remarks>Waits while a close is pending.</remarks>
    /// <exception cref="ObjectDisposedException"></exception>
    public bool IsClosed()
    {
        return WithReadLock(NativeMethods.StreamIsClosed);
    }

    /// <summary>Reads local stream statistics without waiting for acknowledgments or clearing errors.</summary>
    /// <remarks>After <see cref="Close()"/> or <see cref="CloseAsync(CancellationToken)"/> completes, the final snapshot remains available until disposal.</remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    public StreamStats GetStats()
    {
        return WithReadLock(ptr => StreamStats.Read(ptr, arrow: false));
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
    /// <exception cref="ArgumentException">The JSON payload contains an embedded NUL character.</exception>
    public long IngestRecord(string payload)
    {
        NativeString.Validate(payload);
        return WithIngestLock(ptr => NativeInterop.StreamIngestJsonRecord(ptr, payload));
    }

    /// <inheritdoc cref="IngestRecord(string)" path="/*[not(self::exception or self::param)]"/>
    /// <param name="payload">The JSON record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">The JSON payload contains a NUL character.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the record may still become durable, so a retry can write it twice.
    /// </exception>
    public Task<long> IngestRecordAsync(string payload, CancellationToken cancellationToken = default)
    {
        NativeString.Validate(payload);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestJsonRecordAsync(ptr, payload), cancellationToken);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return WithIngestLock(ptr => NativeInterop.StreamIngestProtoRecord(ptr, payload));
    }

    /// <inheritdoc cref="IngestRecord(byte[])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="payload">The protobuf record payload.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">A required argument is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the record may still become durable, so a retry can write it twice.
    /// </exception>
    public Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestProtoRecordAsync(ptr, payload), cancellationToken);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        using var handle = WithIngestLock();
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
    /// <exception cref="ArgumentException">A JSON payload contains an embedded NUL character.</exception>
    public long? IngestRecords(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return WithIngestLock(ptr => NativeInterop.StreamIngestJsonRecords(ptr, records));
    }

    /// <inheritdoc cref="IngestRecords(string[])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="records">The JSON record strings to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">A JSON payload contains a NUL character.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the records may still become durable, so a retry can write them twice.
    /// </exception>
    public Task<long?> IngestRecordsAsync(string[] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ValidateJsonRecords(records);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestJsonRecordsAsync(ptr, records), cancellationToken);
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
        return WithIngestLock(ptr => NativeInterop.StreamIngestProtoRecords(ptr, records));
    }

    /// <inheritdoc cref="IngestRecords(byte[][])" path="/*[not(self::exception or self::param)]"/>
    /// <param name="records">The protobuf record byte arrays to ingest.</param>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="ArgumentNullException">The batch or a record in it is null; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">
    /// An already-canceled token starts no native work. Otherwise, cancellation stops
    /// the wait only; the records may still become durable, so a retry can write them twice.
    /// </exception>
    public Task<long?> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ThrowIfNullRecord(records);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestProtoRecordsAsync(ptr, records), cancellationToken);
    }

    // ── Avro ingestion (internal; Beta) ──────────────────────────────────
    // Only AvroZerobusStream exposes these; the generic create methods reject
    // RecordType.Avro, so an untyped Avro stream cannot exist.

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal long IngestAvroRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return IngestAvroRecord(payload.AsSpan());
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal Task<long> IngestAvroRecordAsync(byte[] payload, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(payload);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestAvroRecordAsync(ptr, payload), cancellationToken);
    }

    /// <inheritdoc cref="IngestRecord(ReadOnlySpan{byte})"/>
    internal long IngestAvroRecord(ReadOnlySpan<byte> payload)
    {
        using var handle = WithIngestLock();
        return NativeInterop.StreamIngestAvroRecord(GetNativePointerForCall(), payload);
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal long? IngestAvroRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        return WithIngestLock(ptr => NativeInterop.StreamIngestAvroRecords(ptr, records));
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal Task<long?> IngestAvroRecordsAsync(byte[][] records, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(records);
        NativeInterop.ThrowIfNullRecord(records);
        return RunCancelableIngestAsync(ptr => NativeInterop.StreamIngestAvroRecordsAsync(ptr, records), cancellationToken);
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
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default)
    {
        return RunCancelableAsync(ptr => NativeInterop.StreamWaitForOffsetAsync(ptr, offset), cancellationToken);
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
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        return RunCancelableAsync(NativeInterop.StreamFlushAsync, cancellationToken);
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
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken = default)
    {
        return RunCancelableAsync(NativeInterop.StreamGetUnackedRecordsAsync, cancellationToken);
    }

    // ── Close / Dispose ──────────────────────────────────────────────────

    /// <summary>
    /// Gracefully closes the stream after flushing all pending records.
    /// After close, ingestion APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedRecords"/>).
    /// </summary>
    /// <remarks>
    /// This method does not free native resources. Call <see cref="Dispose()"/>
    /// after you have finished any recovery operations. Later close calls join the same operation.
    /// Once a caller receives a close failure, later close calls succeed, unless that close failed
    /// before the native close ran and the stream is still open: then a later close tries again.
    /// Callers already waiting for that close still receive its failure. Non-ingestion calls on the stream
    /// wait for a pending close. New ingestion is rejected immediately once
    /// closing starts. <c>CloseAsync</c> also blocks the caller thread until running sync
    /// calls return. If the stream is disposed during that wait, an async call's task reports
    /// <see cref="ObjectDisposedException"/>.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails.
    /// </exception>
    public void Close()
    {
        ThrowIfDisposed();
        StartClose(CancellationToken.None, synchronous: true).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="Close" path="/*[not(self::exception)]"/>
    /// <param name="cancellationToken">A token that cancels the wait only; the native operation continues.</param>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return StartClose(cancellationToken);
    }

    private Task StartClose(CancellationToken cancellationToken, bool synchronous = false)
    {
        TaskCompletionSource? completion = null;
        IntPtr ptr = IntPtr.Zero;
        Task pending;
        Task wait;
        Interlocked.Increment(ref _closeAdmissions);
        var lockTaken = false;
        try
        {
            _lifetimeLock.EnterWriteLock();
            lockTaken = true;
            if (!synchronous && cancellationToken.IsCancellationRequested) return Task.FromCanceled(cancellationToken);
            ptr = GetNativePointerForCall();
            pending = _pendingClose!;
            if (pending is { IsCompleted: true } && IsCloseObserved(pending))
            {
                // A close that failed before the native close ran left the stream open: try again.
                if (!pending.IsFaulted || NativeMethods.StreamIsClosed(ptr))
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
        finally
        {
            if (lockTaken) _lifetimeLock.ExitWriteLock();
            Interlocked.Decrement(ref _closeAdmissions);
        }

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
                // A failed stream may be closed with unacknowledged records.
                NativeInterop.StreamClose(ptr);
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
                await NativeInterop.StreamCloseAsync(ptr).ConfigureAwait(false);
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

    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>Stops new ingestion immediately. Close failures are logged and never thrown.
    /// Call <see cref="Close"/> first to handle a close failure explicitly. Disposal still waits
    /// for admitted operations and a pending native close before freeing the stream.</remarks>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Waits for native operations, closes the stream, and frees its resources.</summary>
    /// <remarks>Stops new ingestion immediately and waits asynchronously for admitted native
    /// operations. Close failures are logged and never thrown. Call <see cref="CloseAsync"/>
    /// first to handle a close failure explicitly.</remarks>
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
            if (ptr == IntPtr.Zero)
            {
                return;
            }

            shouldClose = _pendingClose is null || !NativeMethods.StreamIsClosed(ptr);
        }

        if (shouldClose)
        {
            try
            {
                await NativeInterop.StreamCloseAsync(ptr).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        ReleaseNativeStream(ptr);
        GC.SuppressFinalize(this);

        if (closeError is not null)
            StreamDiagnostics.LogDisposeFailure(closeError);
    }

    private void Dispose(bool disposing)
    {
        if (!BeginDispose()) return;

        Exception? closeError = UnobservedCloseErrorAsync().GetAwaiter().GetResult();
        using var handle = WithWriteLock();
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr == IntPtr.Zero)
        {
            return;
        }

        if (disposing && (_pendingClose is null || !NativeMethods.StreamIsClosed(ptr)))
        {
            try
            {
                NativeInterop.StreamClose(ptr);
            }
            catch (Exception ex)
            {
                closeError ??= ex;
            }
        }

        ReleaseNativeStream(ptr);

        if (disposing && closeError is not null)
            StreamDiagnostics.LogDisposeFailure(closeError);
    }

    private bool BeginDispose()
    {
        Interlocked.Increment(ref _closeAdmissions);
        var lockTaken = false;
        try
        {
            _lifetimeLock.EnterWriteLock();
            lockTaken = true;
            return Interlocked.CompareExchange(ref _disposed, 1, 0) == 0;
        }
        finally
        {
            if (lockTaken) _lifetimeLock.ExitWriteLock();
            Interlocked.Decrement(ref _closeAdmissions);
        }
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

    // Keep the source alive through the native call, and exclude a native close.
    internal T WithNativeOperation<T>(Func<IntPtr, T> call) => WithReadLock(call);

    // The token cancels only the wait for a pending close, before the call starts.
    internal Task<T> WithNativeOperationAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken = default)
    {
        _lifetimeLock.EnterReadLock();
        try
        {
            var ptr = GetNativePointerForCall();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is not null && !pending.IsCompleted)
                return RecreateAfterCloseAsync(pending, call, cancellationToken);
            if (cancellationToken.IsCancellationRequested)
                return Task.FromCanceled<T>(cancellationToken);
            // Native recreation retains the source before this call returns.
            return call(ptr);
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    private async Task<T> RecreateAfterCloseAsync<T>(Task pending, Func<IntPtr, Task<T>> call, CancellationToken cancellationToken)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch { /* run against the closed stream */ }
        return await WithNativeOperationAsync(call, cancellationToken).ConfigureAwait(false);
    }

    internal void ValidateNotDisposed() => ThrowIfDisposed();

    internal void ClaimRecreate()
    {
        _lifetimeLock.EnterReadLock();
        try
        {
            ThrowIfDisposed();
            if (Interlocked.CompareExchange(ref _recreateClaimed, 1, 0) != 0)
                throw new ZerobusException("The source stream is already claimed for recreation.",
                    isRetryable: false, ZerobusErrorCode.InvalidState, null);
            // Reserve the replacement's registration before disposal can release the source.
            AckCallbackRegistry.AddRef(AckKey);
        }
        finally { _lifetimeLock.ExitReadLock(); }
    }

    internal void ReleaseRecreate()
    {
        AckCallbackRegistry.Release(AckKey);
        Volatile.Write(ref _recreateClaimed, 0);
    }

    private void ReleaseNativeStream(IntPtr ptr)
    {
        AckCallbackRegistry.Release(AckKey);
        if (AckKey == 0)
            NativeMethods.StreamFree(ptr);
        else
            // A callback that outlived close must not block the finalizer or caller.
            ThreadPool.UnsafeQueueUserWorkItem(static p => NativeMethods.StreamFree(p), ptr, preferLocal: false);
    }

    /// <summary>
    /// Transfers this stream's native pointer to a new wrapper around
    /// <paramref name="newPtr"/>, disposing this one. The provider (when one is
    /// used) is owned by the FFI, not the stream, so only the pointer moves.
    /// Internal use only.
    /// </summary>
    internal ZerobusStream Recreate(IntPtr newPtr)
    {
        // Disposal owns the original handle once it has begun. Native has already
        // retained the source and the caller still owns the completed replacement.
        if (!BeginDispose()) return new ZerobusStream(newPtr, AckKey);
        var pending = Volatile.Read(ref _pendingClose);
        if (pending is not null)
        {
            try { pending.GetAwaiter().GetResult(); } catch { }
        }

        using var handle = WithWriteLock();

        var oldPtr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        var newStream = new ZerobusStream(newPtr, AckKey);

        // Free the old native stream (don't Close — it's already failed/closed)
        if (oldPtr != IntPtr.Zero)
            ReleaseNativeStream(oldPtr);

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
    /// State validation that runs before the cancellation check, so a disposed stream reports
    /// <see cref="ObjectDisposedException"/> at the call even when the caller passes an already-canceled
    /// token. The checks under the locks remain authoritative; this is an ordering guarantee only.
    /// </summary>
    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
    }

    /// <summary>
    /// Shared async body: throws at the call when disposed, starts no native work for a
    /// canceled token, and passes the token to the close wait and the result wait.
    /// </summary>
    private Task<T> RunCancelableAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<T>(cancellationToken);
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true);
    }

    /// <inheritdoc cref="RunCancelableAsync{T}(Func{IntPtr, Task{T}}, CancellationToken)"/>
    private Task RunCancelableAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        return WithReadLockAsync(call, cancellationToken, cancelResultWait: true);
    }

    /// <summary>
    /// Returns the task as-is when the token cannot cancel (the default hot path,
    /// zero extra allocation), or a wait that cancels with the token. The FFI has
    /// no cancel of native work, so cancellation stops the wait only.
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

    private IDisposable WithIngestLock()
    {
        CheckIngestAdmission();
        _lifetimeLock.EnterReadLock();
        try
        {
            CheckIngestAdmission();
            return new Disposable(() => _lifetimeLock.ExitReadLock());
        }
        catch { _lifetimeLock.ExitReadLock(); throw; }
    }

    private T WithIngestLock<T>(Func<IntPtr, T> call)
    {
        using var handle = WithIngestLock();
        return call(GetNativePointerForCall());
    }

    private Task<T> RunCancelableIngestAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<T>(cancellationToken);
        try
        {
            CheckIngestAdmission();
            _lifetimeLock.EnterReadLock();
            try
            {
                CheckIngestAdmission();
                var ptr = GetNativePointerForCall();
                BeginAsyncOperation();
                Task<T> pending;
                try { pending = CompleteAsyncOperation(call(ptr)); }
                catch { EndAsyncOperation(); throw; }
                return WithCancellation(pending, cancellationToken);
            }
            finally { _lifetimeLock.ExitReadLock(); }
        }
        catch (ZerobusException ex) { return Task.FromException<T>(ex); }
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
    private Task<T> WithReadLockAsync<T>(Func<IntPtr, Task<T>> call, CancellationToken cancellationToken = default,
        bool cancelResultWait = false)
    {
        _lifetimeLock.EnterReadLock();
        try
        {
            var ptr = GetNativePointerForCall();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is not null && !pending.IsCompleted)
                return AfterCloseAsync(pending, call, cancellationToken, cancelResultWait);
            // Checked under the lock, so a cancel during a close wait starts no native call.
            if (cancellationToken.IsCancellationRequested)
                return Task.FromCanceled<T>(cancellationToken);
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
    private Task WithReadLockAsync(Func<IntPtr, Task> call, CancellationToken cancellationToken = default,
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
        bool cancelResultWait)
    {
        try { await pending.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.ForceYielding); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch { /* run against the closed stream */ }
        return await WithReadLockAsync(call, cancellationToken, cancelResultWait).ConfigureAwait(false);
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
    private IDisposable WithReadLock()
    {
        while (true)
        {
            _lifetimeLock.EnterReadLock();
            var pending = Volatile.Read(ref _pendingClose);
            if (pending is null || pending.IsCompleted)
                return new Disposable(() => _lifetimeLock.ExitReadLock());
            _lifetimeLock.ExitReadLock();
            try { pending.GetAwaiter().GetResult(); } catch { /* run against the closed stream */ }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IDisposable WithWriteLock()
    {
        _lifetimeLock.EnterWriteLock();
        _asyncOperationsDrained.Wait();
        return new Disposable(() => _lifetimeLock.ExitWriteLock());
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

    private class Disposable(Action action) : IDisposable
    {
        public void Dispose() => action();
    }

}
