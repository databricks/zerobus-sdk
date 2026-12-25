using System.Buffers;

namespace Databricks.Zerobus;

// A write-only stream that owns one rented buffer until disposal.
internal sealed class PooledBufferStream : Stream
{
    private readonly ArrayPool<byte> _pool;
    private byte[]? _buffer;
    private int _length;

    internal PooledBufferStream(int capacity, ArrayPool<byte> pool)
    {
        _pool = pool;
        _buffer = pool.Rent(capacity);
    }

    internal ArraySegment<byte> WrittenBytes
    {
        get
        {
            ObjectDisposedException.ThrowIf(_buffer is null, this);
            return new ArraySegment<byte>(_buffer, 0, _length);
        }
    }

    // A failed writer must not put its buffer back in the pool.
    internal void Abandon() => _buffer = null;

    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => _buffer is not null;
    public override long Length => _length;
    public override long Position { get => _length; set => throw new NotSupportedException(); }

    public override void Flush() { }
    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> bytes)
    {
        ObjectDisposedException.ThrowIf(_buffer is null, this);
        var required = (long)_length + bytes.Length;
        if (required > Array.MaxLength) throw new OutOfMemoryException();
        if (required > _buffer.Length)
        {
            var size = (int)Math.Min(Array.MaxLength, Math.Max(required, (long)_buffer.Length * 2));
            var larger = _pool.Rent(size);
            _buffer.AsSpan(0, _length).CopyTo(larger);
            _pool.Return(_buffer);
            _buffer = larger;
        }
        bytes.CopyTo(_buffer.AsSpan(_length));
        _length = (int)required;
    }

    public override void WriteByte(byte value)
    {
        Span<byte> byteBuffer = stackalloc byte[1];
        byteBuffer[0] = value;
        Write(byteBuffer);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && _buffer is not null)
        {
            _pool.Return(_buffer);
            _buffer = null;
        }
        base.Dispose(disposing);
    }
}
