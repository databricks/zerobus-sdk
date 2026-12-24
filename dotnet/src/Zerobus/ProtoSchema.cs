using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// Builds a protobuf descriptor and encodes records from a Unity Catalog table schema.
/// </summary>
/// <remarks>
/// Encode calls can run concurrently. Dispose waits for active encode calls and prevents new ones.
/// </remarks>
public sealed class ProtoSchema : IDisposable
{
    private readonly ReaderWriterLockSlim _lifetimeLock = new();
    private IntPtr _ptr;
    private byte[] _descriptorProto = [];

    private ProtoSchema() { }

#if DEBUG
    // Test hooks: a call inside the EncodeJson read lock, and the number of
    // Dispose calls that wait for the write lock.
    internal static Action? InsideEncodeJsonForTest;
    internal int WaitingDisposeCountForTest => _lifetimeLock.WaitingWriteCount;
#endif

    /// <summary>
    /// Builds a schema from the JSON response for a Unity Catalog table.
    /// </summary>
    /// <param name="tableJson">The table metadata JSON.</param>
    /// <returns>A schema that owns native resources.</returns>
    /// <exception cref="ArgumentNullException">The JSON is null.</exception>
    /// <exception cref="ArgumentException">The JSON contains a NUL character.</exception>
    /// <exception cref="ZerobusException">The table JSON cannot be converted.</exception>
    public static ProtoSchema FromUnityCatalogJson(string tableJson)
    {
        ArgumentNullException.ThrowIfNull(tableJson);
        ThrowIfContainsNul(tableJson, nameof(tableJson));
        NativeMethods.EnsureFfiAbi();
        var result = CResult.Create();
        var ptr = NativeMethods.ProtoSchemaFromUcJson(tableJson, ref result);
        if (ptr == IntPtr.Zero)
        {
            var error = NativeInterop.ToException(ref result);
            throw error ?? new ZerobusException("Failed to build proto schema", isRetryable: false);
        }

        try
        {
            var bytes = NativeMethods.ProtoSchemaDescriptorBytes(ptr, out var length);
            if (bytes == IntPtr.Zero || length == 0)
                throw new ZerobusException("Failed to read proto schema descriptor", isRetryable: false);
            var descriptor = new byte[checked((int)length)];
            Marshal.Copy(bytes, descriptor, 0, descriptor.Length);
            return new ProtoSchema { _descriptorProto = descriptor, _ptr = ptr };
        }
        catch
        {
            NativeMethods.ProtoSchemaFree(ptr);
            throw;
        }
    }

    /// <summary>
    /// Gets the serialized descriptor. It remains valid after disposal.
    /// Every read returns the same memory. Do not change it.
    /// Pass it to <c>new TableProperties(table, schema.DescriptorProto)</c> for
    /// <see cref="ZerobusSdk.CreateProtoStream(TableProperties, StreamAuth, StreamConfigurationOptions?)"/>.
    /// </summary>
    public ReadOnlyMemory<byte> DescriptorProto => _descriptorProto;

    /// <summary>Encodes a JSON record to protobuf bytes.</summary>
    /// <remarks>
    /// Unknown keys are ignored, so a misspelled or extra key is dropped without an error.
    /// A <c>DATE</c> value is an integer count of days since 1970-01-01. A <c>TIMESTAMP</c>
    /// value is an integer count of microseconds since 1970-01-01 00:00:00 UTC. A
    /// <c>TIMESTAMP_NTZ</c> value is wall-clock time in microseconds since 1970-01-01 00:00:00,
    /// with no timezone offset applied. <see cref="DateOnly.DayNumber"/> counts from 0001-01-01,
    /// so subtract <c>new DateOnly(1970, 1, 1).DayNumber</c>. Decimal values use strings.
    /// A variant value is a string that holds the variant's JSON. Binary values use base64
    /// strings. Arrays are JSON arrays; maps and structs are JSON objects.
    /// Large integers above 2^53 must use strings to keep their precision.
    /// A missing non-nullable scalar or struct column fails locally, at any depth.
    /// An omitted non-nullable array or map encodes as empty.
    /// </remarks>
    /// <param name="recordJson">The JSON record.</param>
    /// <returns>The encoded record.</returns>
    /// <exception cref="ArgumentNullException">The JSON is null.</exception>
    /// <exception cref="ArgumentException">The JSON contains a NUL character.</exception>
    /// <exception cref="ObjectDisposedException">The schema is disposed.</exception>
    /// <exception cref="ZerobusException">The record cannot be encoded.</exception>
    public byte[] EncodeJson(string recordJson)
    {
        ArgumentNullException.ThrowIfNull(recordJson);
        ThrowIfContainsNul(recordJson, nameof(recordJson));
        _lifetimeLock.EnterReadLock();
        try
        {
            ObjectDisposedException.ThrowIf(_ptr == IntPtr.Zero, this);
#if DEBUG
            InsideEncodeJsonForTest?.Invoke();
#endif
            var result = CResult.Create();
            var success = NativeMethods.ProtoSchemaEncodeJson(_ptr, recordJson, out var data, out var length, ref result);
            try
            {
                if (!success)
                {
                    var error = NativeInterop.ToException(ref result);
                    throw error ?? new ZerobusException("Failed to encode JSON record", isRetryable: false);
                }
                var bytes = new byte[checked((int)length)];
                if (bytes.Length != 0)
                    Marshal.Copy(data, bytes, 0, bytes.Length);
                return bytes;
            }
            finally
            {
                NativeMethods.FreeProtoBytes(data, length);
            }
        }
        finally
        {
            _lifetimeLock.ExitReadLock();
            GC.KeepAlive(this);
        }
    }

    /// <summary>Waits for active encode calls and frees the native schema.</summary>
    public void Dispose()
    {
        DisposeCore();
        GC.SuppressFinalize(this);
    }

    private void DisposeCore()
    {
        _lifetimeLock.EnterWriteLock();
        try
        {
            var ptr = Interlocked.Exchange(ref _ptr, IntPtr.Zero);
            if (ptr != IntPtr.Zero)
                NativeMethods.ProtoSchemaFree(ptr);
        }
        finally
        {
            _lifetimeLock.ExitWriteLock();
        }
    }

    /// <summary>Frees the native schema if it was not disposed.</summary>
    ~ProtoSchema() => DisposeCore();

    private static void ThrowIfContainsNul(string value, string paramName)
    {
        if (value.Contains('\0'))
            throw new ArgumentException("The JSON contains a NUL character.", paramName);
    }
}
