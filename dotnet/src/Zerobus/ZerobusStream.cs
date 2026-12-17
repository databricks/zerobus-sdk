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
/// multiple threads concurrently, just like the Go SDK supports goroutines.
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
[Obsolete("Use JsonZerobusStream or ProtoZerobusStream. The untyped stream will be removed in 2.0.0.", DiagnosticId = "ZB0001")]
public sealed partial class ZerobusStream : IDisposable, IAsyncDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    private readonly object _lifetimeLock = new();
    private readonly SemaphoreSlim _recreateGate = new(1, 1);
    private int _inflight;
    private TaskCompletionSource? _drained;
    private TaskCompletionSource<Exception?>? _close;

    private readonly long _ackKey;

    internal ZerobusStream(IntPtr ptr, long ackKey = 0)
    {
        _ackKey = ackKey;
        _ptr = ptr;
    }

    /// <summary>Reads local stream statistics without waiting for acknowledgements or clearing errors.</summary>
    public StreamStats GetStats()
    {
        using var operation = BeginOperation();
        return StreamStats.Read(operation.Pointer, arrow: false);
    }

    /// <summary>
    /// Returns whether the stream has been closed
    /// </summary>
    /// <exception cref="ObjectDisposedException"></exception>
    public bool IsClosed()
    {
        lock (_lifetimeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0 || _ptr == IntPtr.Zero, this);
            return _close is not null || NativeMethods.StreamIsClosed(_ptr);
        }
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
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestJsonRecord(operation.Pointer, payload);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public Task<long> IngestRecordAsync(string payload) => IngestRecordAsync(payload, CancellationToken.None);

    /// <summary>Queues the record or batch unless cancellation is requested before dispatch.</summary>
    public async Task<long> IngestRecordAsync(string payload, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        NativeString.Validate(payload);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestJsonRecordAsync(operation.Pointer, payload).ConfigureAwait(false);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestProtoRecord(operation.Pointer, payload);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    public Task<long> IngestRecordAsync(byte[] payload) => IngestRecordAsync(payload, CancellationToken.None);

    /// <summary>Queues the record or batch unless cancellation is requested before dispatch.</summary>
    public async Task<long> IngestRecordAsync(byte[] payload, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(payload);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestProtoRecordAsync(operation.Pointer, payload).ConfigureAwait(false);
    }

    /// <inheritdoc cref="IngestRecord(string)"/>
    public long IngestRecord(ReadOnlySpan<byte> payload)
    {
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestProtoRecord(operation.Pointer, payload);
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
    /// <returns>The offset representing the entire batch.</returns>
    /// <exception cref="ArgumentException">The batch is empty or contains a null record.</exception>
    /// <exception cref="ZerobusException">Thrown if ingestion fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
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
    public long IngestRecords(string[] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestJsonRecords(operation.Pointer, records);
    }

    /// <inheritdoc cref="IngestRecords(string[])"/>
    public Task<long> IngestRecordsAsync(string[] records) => IngestRecordsAsync(records, CancellationToken.None);

    /// <summary>Queues the record or batch unless cancellation is requested before dispatch.</summary>
    public async Task<long> IngestRecordsAsync(string[] records, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestJsonRecordsAsync(operation.Pointer, records).ConfigureAwait(false);
    }

    /// <summary>
    /// Ingests a batch of protobuf records and returns its assigned offset.
    /// </summary>
    /// <remarks>
    /// The batch succeeds or fails as a unit. All records must be serialized protobuf
    /// byte arrays. Prefer this API in hot paths to amortize the per-call interop overhead.
    /// </remarks>
    /// <param name="records">The protobuf record byte spans to ingest.</param>
    /// <returns>The offset representing the entire batch.</returns>
    /// <exception cref="ArgumentException">The batch is empty or contains a null record.</exception>
    /// <exception cref="ZerobusException">Thrown if ingestion fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public long IngestRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestProtoRecords(operation.Pointer, records);
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    public Task<long> IngestRecordsAsync(byte[][] records) => IngestRecordsAsync(records, CancellationToken.None);

    /// <summary>Queues the record or batch unless cancellation is requested before dispatch.</summary>
    public async Task<long> IngestRecordsAsync(byte[][] records, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestProtoRecordsAsync(operation.Pointer, records).ConfigureAwait(false);
    }

    // ── Avro ingestion (internal; Beta) ──────────────────────────────────
    // Only AvroZerobusStream exposes these; the generic create methods reject
    // RecordType.Avro, so an untyped Avro stream cannot exist.

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal long IngestAvroRecord(byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestAvroRecord(operation.Pointer, payload);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal async Task<long> IngestAvroRecordAsync(byte[] payload, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(payload);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestAvroRecordAsync(operation.Pointer, payload).ConfigureAwait(false);
    }

    /// <inheritdoc cref="IngestRecord(byte[])"/>
    internal long IngestAvroRecord(ReadOnlySpan<byte> payload)
    {
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestAvroRecord(operation.Pointer, payload);
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal long IngestAvroRecords(byte[][] records)
    {
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return NativeInterop.StreamIngestAvroRecords(operation.Pointer, records);
    }

    /// <inheritdoc cref="IngestRecords(byte[][])"/>
    internal async Task<long> IngestAvroRecordsAsync(byte[][] records, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(records);
        using var operation = BeginOperation(ingest: true);
        return await NativeInterop.StreamIngestAvroRecordsAsync(operation.Pointer, records).ConfigureAwait(false);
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
    /// <see cref="IngestRecords(string[])"/>.
    /// </param>
    /// <exception cref="ZerobusException">Thrown if the wait fails.</exception>
    /// <exception cref="ObjectDisposedException">Thrown if the stream has been disposed.</exception>
    public void WaitForOffset(long offset)
    {
        using var operation = BeginOperation();
        NativeInterop.StreamWaitForOffset(operation.Pointer, offset);
    }

    /// <inheritdoc cref="WaitForOffset(long)"/>
    public async Task WaitForOffsetAsync(long offset)
    {
        using var operation = BeginOperation();
        await NativeInterop.StreamWaitForOffsetAsync(operation.Pointer, offset).ConfigureAwait(false);
    }

    /// <summary>Cancels the managed wait. Work already submitted to the native stream continues.</summary>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested
            ? Task.FromCanceled(cancellationToken)
            : WaitForOffsetAsync(offset).WaitAsync(cancellationToken);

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
        using var operation = BeginOperation();
        NativeInterop.StreamFlush(operation.Pointer);
    }

    /// <inheritdoc cref="Flush"/>
    public async Task FlushAsync()
    {
        using var operation = BeginOperation();
        await NativeInterop.StreamFlushAsync(operation.Pointer).ConfigureAwait(false);
    }

    /// <summary>Cancels the managed wait. Work already submitted to the native stream continues.</summary>
    public Task FlushAsync(CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested
            ? Task.FromCanceled(cancellationToken)
            : FlushAsync().WaitAsync(cancellationToken);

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
        using var operation = BeginOperation();
        return NativeInterop.StreamGetUnackedRecords(operation.Pointer);
    }

    /// <inheritdoc cref="GetUnackedRecords"/>
    public async Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync()
    {
        using var operation = BeginOperation();
        return await NativeInterop.StreamGetUnackedRecordsAsync(operation.Pointer).ConfigureAwait(false);
    }

    /// <summary>Cancels the managed wait. Work already submitted to the native stream continues.</summary>
    public Task<ReadOnlyMemory<byte>[]> GetUnackedRecordsAsync(CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested
            ? Task.FromCanceled<ReadOnlyMemory<byte>[]>(cancellationToken)
            : GetUnackedRecordsAsync().WaitAsync(cancellationToken);

    // ── Close / Dispose ──────────────────────────────────────────────────

    /// <summary>
    /// Gracefully closes the stream after flushing all pending records.
    /// After close, ingestion APIs are no longer usable, but the stream remains
    /// readable for recovery paths (for example <see cref="GetUnackedRecords"/>).
    /// </summary>
    /// <remarks>
    /// Ingests fail immediately when closing starts. Concurrent calls share the close result.
    /// This method does not free native resources. Call <see cref="Dispose()"/>
    /// after you have finished any recovery operations.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// Thrown if flush or close fails.
    /// </exception>
    public void Close() => CloseCoreAsync(asynchronous: false).GetAwaiter().GetResult();

    /// <inheritdoc cref="Close"/>
    public Task CloseAsync() => CloseCoreAsync(asynchronous: true);

    /// <summary>Checks for cancellation before initiating close. Once started, close runs to completion.</summary>
    public Task CloseAsync(CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested ? Task.FromCanceled(cancellationToken) : CloseAsync();

    private async Task CloseCoreAsync(bool asynchronous, bool disposing = false)
    {
        TaskCompletionSource<Exception?> completion;
        bool owner;
        Task drained;
        lock (_lifetimeLock)
        {
            ObjectDisposedException.ThrowIf((!disposing && _disposed != 0) || _ptr == IntPtr.Zero, this);
            owner = _close is null;
            completion = _close ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            drained = WhenDrained();
        }

        if (owner)
        {
            try
            {
                await drained.ConfigureAwait(false);
                // Even a terminal stream may have unacknowledged data. Let the core
                // report that failure, including when IsClosed already returns true.
                if (asynchronous)
                    await NativeInterop.StreamCloseAsync(_ptr).ConfigureAwait(false);
                else
                    NativeInterop.StreamClose(_ptr);
                completion.SetResult(null);
            }
            catch (Exception error)
            {
                completion.SetResult(error);
            }
        }

        var failure = await completion.Task.ConfigureAwait(false);
        if (failure is not null)
        {
            if (!disposing)
                ExceptionDispatchInfo.Capture(failure).Throw();
            else if (owner)
                StreamDiagnostics.LogDisposeFailure(failure);
        }
    }

    /// <summary>
    /// Stops accepting records and releases the native stream. Close failures are logged.
    /// Call <see cref="Close"/> first to handle a failure or recover unacknowledged records.
    /// </summary>
    public void Dispose() => DisposeCoreAsync(asynchronous: false).GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously drains pending work, logs close failures and releases the native stream.
    /// Call <see cref="CloseAsync()"/> first to handle a failure or recover unacknowledged records.
    /// </summary>
    public ValueTask DisposeAsync() => DisposeCoreAsync(asynchronous: true);

    private async ValueTask DisposeCoreAsync(bool asynchronous)
    {
        Task drained;
        lock (_lifetimeLock)
        {
            if (_disposed != 0) return;
            _disposed = 1;
            if (_ptr == IntPtr.Zero) return;
            // Diagnostic reads may have started after an earlier explicit close.
            drained = WhenDrained();
        }

        await drained.ConfigureAwait(false);
        try
        {
            await CloseCoreAsync(asynchronous, disposing: true).ConfigureAwait(false);
        }
        finally
        {
            ReleaseNativeStream();
        }
    }

    private void ReleaseNativeStream()
    {
        var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr != IntPtr.Zero)
        {
            AckCallbackRegistry.Release(_ackKey);
            if (_ackKey == 0)
                NativeMethods.StreamFree(ptr);
            else
                FreeAfterCallbacks(ptr);
        }
        GC.SuppressFinalize(this);
    }

    // Every operation keeps this instance alive through completion. A leaked
    // wrapper needs no lock, flush or wait on the finalizer thread.
    /// <summary>Release a leaked native stream without flushing.</summary>
    ~ZerobusStream()
    {
        if (_ptr != IntPtr.Zero)
        {
            AckCallbackRegistry.Release(_ackKey);
            FreeAfterCallbacks(_ptr);
        }
    }

    // Native free may wait for a user callback that outlived the close budget.
    // Keep that wait off the finalizer and application threads.
    private static void FreeAfterCallbacks(IntPtr ptr) =>
        ThreadPool.UnsafeQueueUserWorkItem(static p => NativeMethods.StreamFree(p), ptr, preferLocal: false);

    // Only one recreation may replay the source's unacked records.
    internal ZerobusStream Recreate(Func<IntPtr, IntPtr> create)
    {
        _recreateGate.Wait();
        try
        {
            IntPtr replacement;
            using (var operation = BeginOperation())
            {
                replacement = create(operation.Pointer);
                AckCallbackRegistry.AddRef(_ackKey);
            }
            return CompleteRecreateAsync(replacement).GetAwaiter().GetResult();
        }
        finally
        {
            _recreateGate.Release();
        }
    }

    internal async Task<ZerobusStream> RecreateAsync(Func<IntPtr, Task<IntPtr>> create, CancellationToken cancellationToken = default)
    {
        await _recreateGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            IntPtr replacement;
            using (var operation = BeginOperation())
            {
                replacement = await create(operation.Pointer).ConfigureAwait(false);
                AckCallbackRegistry.AddRef(_ackKey);
            }
            return await CompleteRecreateAsync(replacement).ConfigureAwait(false);
        }
        finally
        {
            _recreateGate.Release();
        }
    }

    internal async ValueTask<ZerobusStream> CompleteRecreateAsync(IntPtr newPtr)
    {
        try
        {
            Task drained;
            Task? close;
            lock (_lifetimeLock)
            {
                // Disposal owns the source. The caller still owns the completed replay.
                if (_disposed != 0) return new ZerobusStream(newPtr, _ackKey);
                ObjectDisposedException.ThrowIf(_ptr == IntPtr.Zero, this);
                _disposed = 1;
                drained = WhenDrained();
                close = _close?.Task;
            }
            await drained.ConfigureAwait(false);
            if (close is not null) await close.ConfigureAwait(false);
            ReleaseNativeStream();
            return new ZerobusStream(newPtr, _ackKey);
        }
        catch
        {
            AckCallbackRegistry.Release(_ackKey);
            NativeMethods.StreamFree(newPtr);
            throw;
        }
    }

    // Register while holding the same lock that closes admission. No lock or
    // thread-affine resource is held across an FFI call or await.
    private Operation BeginOperation(bool ingest = false)
    {
        lock (_lifetimeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0 || _ptr == IntPtr.Zero, this);
            if (_close is not null && (ingest || !_close.Task.IsCompleted))
                throw new ZerobusException("The stream is closing or closed.", false, ZerobusErrorCode.InvalidState);
            _inflight++;
            return new Operation(this, _ptr);
        }
    }

    // Called with _lifetimeLock held after admission has stopped.
    private Task WhenDrained() => _inflight == 0
        ? Task.CompletedTask
        : (_drained ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

    private readonly struct Operation(ZerobusStream owner, IntPtr pointer) : IDisposable
    {
        public IntPtr Pointer { get; } = pointer;

        public void Dispose()
        {
            lock (owner._lifetimeLock)
            {
                if (--owner._inflight == 0)
                {
                    owner._drained?.SetResult();
                    owner._drained = null;
                }
            }
        }
    }
}
