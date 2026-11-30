using System.Diagnostics;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// The untyped core of a multiplexed stream: owns the native handle, and lets
/// calls run concurrently while Dispose waits for them.
/// </summary>
/// <remarks>
/// Every call takes the lifetime lock shared with <c>TryEnterReadLock(0)</c>.
/// Dispose, the only writer, takes it exclusive before it frees the handle, so
/// a call never waits on the lock: while Dispose holds or waits for it, the
/// call throws <see cref="ObjectDisposedException"/> at once. Close and
/// Dispose always call the native close: a mux is closed for ingestion after
/// one sub-stream fails, while the others still hold records. Close keeps the
/// handle, so GetUnackedRecords works after a failed Close; Dispose frees it.
/// </remarks>
internal sealed class ZerobusMultiplexedStream : IDisposable
{
    private IntPtr _ptr;
    private int _disposed;
    // Never disposed: a call that read _disposed == 0 just before Dispose ran
    // can still try the lock afterwards, and it holds nothing a finalizer misses.
    private readonly ReaderWriterLockSlim _lifetimeLock = new();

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
        }
    }

    public long IngestProtoRecord(ReadOnlySpan<byte> record)
    {
        // Not WithReadLock: a lambda cannot capture a ReadOnlySpan.
        EnterCall();
        try
        {
            return NativeInterop.MultiplexedIngestProtoRecord(Pointer(), record);
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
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

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    private void Dispose(bool disposing)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;
        // The write lock would wait for this thread's own read lock forever.
        if (disposing && _lifetimeLock.IsReadLockHeld)
            throw new InvalidOperationException("Dispose cannot be called from inside a call on the same stream.");
        if (Interlocked.CompareExchange(ref _disposed, 1, 0) != 0)
            return;
        var ptr = disposing ? TakePointerForDispose() : Interlocked.Exchange(ref _ptr, IntPtr.Zero);
        if (ptr == IntPtr.Zero)
            return;
        // The finalizer only frees: a native close does blocking I/O and can run
        // managed callbacks on Rust threads.
        try
        {
            if (disposing)
            {
                try
                {
                    NativeInterop.MultiplexedClose(ptr);
                }
                catch (Exception ex)
                {
                    Trace.TraceError($"Zerobus: multiplexed stream {ptr} close during Dispose failed: {ex}");
                }
            }
        }
        finally
        {
            // A throwing trace listener must not skip the free.
            NativeMethods.MultiplexedStreamFree(ptr);
        }
    }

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

    private T WithReadLock<T>(Func<IntPtr, T> call)
    {
        EnterCall();
        try
        {
            return call(Pointer());
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
        }
    }
}
