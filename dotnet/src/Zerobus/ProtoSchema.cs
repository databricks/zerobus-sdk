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

    private static readonly TimeSpan MaxFetchTimeout = TimeSpan.FromTicks(uint.MaxValue * TimeSpan.TicksPerMillisecond);

    private ProtoSchema() { }

#if DEBUG
    // Test hooks: a call inside the EncodeJson read lock, and the number of
    // Dispose calls that wait for the write lock.
    internal static Action? InsideEncodeJsonForTest;
    internal int WaitingDisposeCountForTest => _lifetimeLock.WaitingWriteCount;
#endif

    /// <summary>
    /// Fetches the schema of a Unity Catalog table and builds its protobuf descriptor.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The workspace URL must use <c>https</c>. Plain <c>http</c> is accepted only for a loopback IP
    /// address, for tests. The SDK mints a workspace OAuth token with the client credentials.
    /// The principal needs <c>USE CATALOG</c> and <c>USE SCHEMA</c> on the parents and <c>SELECT</c> on the table.
    /// </para>
    /// <para>
    /// <see cref="SchemaFetchOptions.Timeout"/> applies to each HTTP request. The default is 30 seconds.
    /// The fetch sends two requests (token, then table), so it can take up to twice the timeout:
    /// 60 seconds by default.
    /// </para>
    /// <para>
    /// The fetch does not use <see cref="ZerobusSdkBuilder"/> settings. It uses the operating
    /// system's certificate store and the <c>HTTPS_PROXY</c>, <c>HTTP_PROXY</c> and <c>NO_PROXY</c>
    /// environment variables.
    /// </para>
    /// <para>
    /// Errors: <see cref="ZerobusErrorCode.InvalidTableName"/> means the name is not
    /// <c>catalog.schema.table</c>; it and <see cref="ZerobusErrorCode.InvalidUcEndpoint"/> are not
    /// retryable. <see cref="ZerobusErrorCode.TokenFetch"/> and
    /// <see cref="ZerobusErrorCode.TokenTemporarilyUnavailable"/> are retryable.
    /// <see cref="ZerobusErrorCode.InvalidUcToken"/> is not retryable.
    /// <see cref="ZerobusErrorCode.SchemaFetch"/> is retryable for network errors, timeouts, HTTP 408
    /// and 429, and HTTP 5xx except 501. A missing or unreadable table, a malformed response or a
    /// table with no columns gives a non-retryable <see cref="ZerobusErrorCode.SchemaFetch"/>.
    /// A column type the SDK cannot map gives a non-retryable <see cref="ZerobusErrorCode.InvalidArgument"/>.
    /// A panic in the native library gives <see cref="ZerobusErrorCode.Panic"/>.
    /// </para>
    /// <para>
    /// <c>FetchAsync</c> makes one attempt. If <see cref="ZerobusException.IsRetryable"/> is true,
    /// call it again.
    /// </para>
    /// <para>
    /// The fetch runs on an SDK runtime thread. Cancellation ends the task with
    /// <see cref="OperationCanceledException"/>, but does not stop the HTTP requests. A schema that
    /// the fetch delivers after cancellation is disposed.
    /// </para>
    /// </remarks>
    /// <param name="workspaceUrl">The workspace URL. See the connection URL table in the README.</param>
    /// <param name="tableName">The table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="clientId">OAuth 2.0 client ID.</param>
    /// <param name="clientSecret">OAuth 2.0 client secret.</param>
    /// <param name="options">Fetch options. Pass <c>null</c> to use the defaults.</param>
    /// <param name="cancellationToken">A token that cancels the wait only. The HTTP requests continue.</param>
    /// <returns>A task that returns a schema that owns native resources.</returns>
    /// <exception cref="ArgumentNullException">An argument is null; thrown at the call.</exception>
    /// <exception cref="ArgumentException">
    /// A string contains a NUL character, or <paramref name="clientId"/> or <paramref name="clientSecret"/> is empty; thrown at the call.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="SchemaFetchOptions.Timeout"/> is not greater than zero or exceeds 4,294,967,295 ms; thrown at the call.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// The returned task reports a fetch or conversion failure. Thrown at the call, not retryable,
    /// when the loaded native library fails the ABI version check, or passes it but has no fetch
    /// export (the message names zerobus-ffi 2.0.0).
    /// </exception>
    /// <exception cref="OperationCanceledException">The wait was canceled; the task is canceled and the HTTP requests continue.</exception>
    public static Task<ProtoSchema> FetchAsync(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        SchemaFetchOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workspaceUrl);
        ArgumentNullException.ThrowIfNull(tableName);
        ArgumentException.ThrowIfNullOrEmpty(clientId);
        ArgumentException.ThrowIfNullOrEmpty(clientSecret);
        ThrowIfContainsNul(workspaceUrl, nameof(workspaceUrl), "workspace URL");
        ThrowIfContainsNul(tableName, nameof(tableName), "table name");
        ThrowIfContainsNul(clientId, nameof(clientId), "client ID");
        ThrowIfContainsNul(clientSecret, nameof(clientSecret), "client secret");
        var timeoutMs = ToTimeoutMilliseconds(options?.Timeout);

        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<ProtoSchema>(cancellationToken);

        NativeMethods.EnsureFfiAbi();
        var fetchTask = NativeInterop.ProtoSchemaFetchAsync(
            workspaceUrl, tableName, clientId, clientSecret, timeoutMs, FromOwnedHandle);
        return AwaitFetchAsync(fetchTask, cancellationToken);
    }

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

        return FromOwnedHandle(ptr);
    }

    // Copies the descriptor and takes ownership of ptr. On failure, frees ptr before it rethrows.
    private static ProtoSchema FromOwnedHandle(IntPtr ptr)
    {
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

    // Maps the timeout to whole milliseconds, rounding up. The FFI reads 0 as the 30 s default,
    // so a positive value must never become 0.
    internal static uint ToTimeoutMilliseconds(TimeSpan? timeout)
    {
        if (timeout is not { } value)
            return 0;
        if (value <= TimeSpan.Zero || value > MaxFetchTimeout)
            throw new ArgumentOutOfRangeException(
                "options", value, "Timeout must be greater than zero and no more than 4294967295 milliseconds.");
        return (uint)((value.Ticks + TimeSpan.TicksPerMillisecond - 1) / TimeSpan.TicksPerMillisecond);
    }

    // A cancel only ends the wait. The continuation disposes a schema that the fetch delivers later.
    internal static Task<ProtoSchema> AwaitFetchAsync(Task<ProtoSchema> fetchTask, CancellationToken cancellationToken)
    {
        return cancellationToken.CanBeCanceled
            ? AwaitCancellableFetchAsync(fetchTask, cancellationToken)
            : fetchTask;
    }

    private static async Task<ProtoSchema> AwaitCancellableFetchAsync(
        Task<ProtoSchema> fetchTask,
        CancellationToken cancellationToken)
    {
        try
        {
            return await fetchTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            _ = fetchTask.ContinueWith(
                static t =>
                {
                    if (t.IsCompletedSuccessfully)
                        t.Result.Dispose();
                    else if (t.IsFaulted)
                        _ = t.Exception;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw;
        }
    }

    private static void ThrowIfContainsNul(string value, string paramName, string subject = "JSON")
    {
        if (value.Contains('\0'))
            throw new ArgumentException($"The {subject} contains a NUL character.", paramName);
    }
}
