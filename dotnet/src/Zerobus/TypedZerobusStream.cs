#pragma warning disable ZEROBUS0001 // Internal implementation uses the deprecated untyped stream.
namespace Databricks.Zerobus;

/// <summary>
/// Common lifecycle and acknowledgment APIs shared by type-safe stream wrappers.
/// </summary>
/// <remarks>
/// <para>
/// Streams are thread-safe. You may ingest records from multiple threads concurrently, but stop
/// writers before closing: an ingest that starts during a close fails with a non-retryable
/// <c>InvalidState</c>. Ingest queues each record; the SDK tracks its acknowledgment in the background.
/// </para>
/// <para>
/// <see cref="Close()"/> performs a graceful close (flush + close) but keeps the
/// native stream alive. You can inspect unacknowledged records or recover with
/// <see cref="ZerobusSdk.RecreateStream(JsonZerobusStream)"/>,
/// <see cref="ZerobusSdk.RecreateStream(ProtoZerobusStream)"/> or
/// <see cref="ZerobusSdk.RecreateStream(AvroZerobusStream)"/>.
/// Call <see cref="Dispose()"/> when finished to free native resources.
/// </para>
/// <para>
/// A successful recreate disposes the original stream and returns a replacement.
/// <see cref="DisposeAsync()"/> asynchronously waits for canceled async native work and releases
/// the stream, enabling <c>await using</c>. It logs close failures instead of throwing them; call
/// <see cref="Close"/> or <see cref="CloseAsync"/> first to handle them.
/// </para>
/// </remarks>
public abstract class TypedZerobusStream : IDisposable, IAsyncDisposable
{
    private readonly ZerobusStream _innerStream;

    internal TypedZerobusStream(ZerobusStream innerStream)
    {
        _innerStream = innerStream ?? throw new ArgumentNullException(nameof(innerStream));
    }

    internal ZerobusStream InnerStream => _innerStream;

    /// <inheritdoc cref="ZerobusStream.IsClosed"/>
    public bool IsClosed()
    {
        return _innerStream.IsClosed();
    }

    /// <inheritdoc cref="ZerobusStream.GetStats"/>
    public StreamStats GetStats()
    {
        return _innerStream.GetStats();
    }

    /// <inheritdoc cref="ZerobusStream.WaitForOffset"/>
    public void WaitForOffset(long offset)
    {
        _innerStream.WaitForOffset(offset);
    }

    /// <inheritdoc cref="ZerobusStream.WaitForOffsetAsync" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task WaitForOffsetAsync(long offset, CancellationToken cancellationToken = default)
    {
        return _innerStream.WaitForOffsetAsync(offset, cancellationToken);
    }

    /// <inheritdoc cref="ZerobusStream.Flush"/>
    public void Flush()
    {
        _innerStream.Flush();
    }

    /// <inheritdoc cref="ZerobusStream.FlushAsync" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call, or by the task when it waits for a close.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        return _innerStream.FlushAsync(cancellationToken);
    }

    /// <inheritdoc cref="ZerobusStream.Close"/>
    public void Close()
    {
        _innerStream.Close();
    }

    /// <inheritdoc cref="ZerobusStream.CloseAsync" path="/*[not(self::exception)]"/>
    /// <exception cref="ZerobusException">The returned task reports an operation failure, as for <see cref="Close"/>.</exception>
    /// <exception cref="ObjectDisposedException">The stream is disposed; thrown at the call.</exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the native operation continues.</exception>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        return _innerStream.CloseAsync(cancellationToken);
    }

    /// <inheritdoc cref="ZerobusStream.Dispose()" />
    public void Dispose()
    {
        _innerStream.Dispose();
    }

    /// <inheritdoc cref="ZerobusStream.DisposeAsync()" />
    public ValueTask DisposeAsync()
    {
        return _innerStream.DisposeAsync();
    }
}
#pragma warning restore ZEROBUS0001
