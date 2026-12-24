using System.Buffers;

namespace Databricks.Zerobus;

internal sealed class PooledBufferStream : Stream
{
    private byte[]? _buffer = ArrayPool<byte>.Shared.Rent(4096);
    private int _length;

    internal ReadOnlyMemory<byte> WrittenMemory => _buffer.AsMemory(0, _length);
    internal ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _length);
    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => _buffer is not null;
    public override long Length => _length;
    public override long Position { get => _length; set => throw new NotSupportedException(); }

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> data)
    {
        ObjectDisposedException.ThrowIf(_buffer is null, this);
        int needed = checked(_length + data.Length);
        if (needed > _buffer.Length)
        {
            int capacity = (int)Math.Min(Array.MaxLength, Math.Max((long)needed, (long)_buffer.Length * 2));
            if (capacity < needed) throw new IOException("Arrow IPC batch is too large.");
            byte[] replacement = ArrayPool<byte>.Shared.Rent(capacity);
            _buffer.AsSpan(0, _length).CopyTo(replacement);
            ArrayPool<byte>.Shared.Return(_buffer, clearArray: true);
            _buffer = replacement;
        }
        data.CopyTo(_buffer.AsSpan(_length));
        _length = needed;
    }

    public override void Flush() { }
    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        var buffer = Interlocked.Exchange(ref _buffer, null);
        if (buffer is not null) ArrayPool<byte>.Shared.Return(buffer, clearArray: true);
        base.Dispose(disposing);
    }
}
