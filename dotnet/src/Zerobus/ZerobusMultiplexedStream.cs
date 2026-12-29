using System.Diagnostics;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

// The owner is constructed before native creation, so no managed allocation can
// leak a successfully created native handle.
internal sealed class ZerobusMultiplexedStream : IDisposable
{
    private readonly StreamLifetime _lifetime;

    internal ZerobusMultiplexedStream()
    {
        _lifetime = new StreamLifetime(this, IntPtr.Zero, NativeInterop.MultiplexedIsClosed,
            NativeInterop.MultiplexedClose, _ => throw new NotSupportedException(),
            NativeInterop.MultiplexedFree, closeAlreadyClosed: true);
    }

    internal void Initialize(IntPtr ptr) => _lifetime.Initialize(ptr);

    // Allowed from an SDK callback: it takes no lock and waits for no close, so it
    // cannot deadlock (see IsClosedNonBlocking).
    internal bool IsClosed() => _lifetime.IsClosedNonBlocking();

    internal long IngestProtoRecord(ReadOnlySpan<byte> record)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var handle = _lifetime.WithReadLock();
        return NativeInterop.MultiplexedIngestProtoRecord(_lifetime.GetNativePointerForCall(), record);
    }

    internal long IngestJsonRecord(string record)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        using var handle = _lifetime.WithReadLock();
        return NativeInterop.MultiplexedIngestJsonRecord(_lifetime.GetNativePointerForCall(), record);
    }
    internal long? IngestProtoRecords(byte[][] records)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        return _lifetime.WithReadLock(ptr => NativeInterop.MultiplexedIngestProtoRecords(ptr, records));
    }
    internal long? IngestJsonRecords(string[] records)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        return _lifetime.WithReadLock(ptr => NativeInterop.MultiplexedIngestJsonRecords(ptr, records));
    }
    internal void WaitForMessageId(long messageId)
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        _lifetime.WithReadLock(ptr => NativeInterop.MultiplexedWaitForMessageId(ptr, messageId));
    }
    internal void Flush()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        _lifetime.WithReadLock(NativeInterop.MultiplexedFlush);
    }
    internal void Close()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        _lifetime.Close();
    }
    internal ReadOnlyMemory<byte>[] GetUnackedRecords()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        return _lifetime.WithReadLock(NativeInterop.MultiplexedGetUnackedRecords);
    }
    // Dispose frees the handle and logs a close error instead of throwing it, so a
    // using block keeps the caller's exception. A close rejected because it ran from
    // an SDK callback is a misuse and still throws.
    public void Dispose()
    {
        MultiplexedCallbackScope.ThrowIfInCallback();
        try { _lifetime.Dispose(true); }
        catch (Exception ex) when (ex is not ZerobusException { ErrorCode: ZerobusErrorCode.BlockingInAckCallback })
        {
            TraceDisposeError("Dispose", ex);
        }
    }

    internal static void TraceDisposeError(string method, Exception ex)
    {
        try { Trace.TraceError($"Zerobus: multiplexed stream close during {method} failed: {ex}"); }
        catch { /* A trace listener must not make Dispose throw. */ }
    }
    ~ZerobusMultiplexedStream() => _lifetime?.Dispose(false);
}
