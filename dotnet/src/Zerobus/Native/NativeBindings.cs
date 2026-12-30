// P/Invoke bindings to the Rust FFI layer (zerobus-ffi).
// This is the .NET equivalent of ffi.go in the Go SDK.

using System.Reflection;
using System.Runtime.InteropServices;
using Apache.Arrow.C;

namespace Databricks.Zerobus.Native;

/// <summary>
/// A single header key-value pair for C FFI.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CHeader
{
    public IntPtr Key;   // char*
    public IntPtr Value; // char*
}

/// <summary>
/// A collection of headers returned from a managed callback.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CHeaders
{
    public nuint StructSize;
    public IntPtr Headers;      // CHeader*
    public nuint Count;
    public IntPtr ErrorMessage; // char*
}

/// <summary>
/// Opaque SDK handle. We only ever hold pointers to this.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CZerobusSdk
{
    // Opaque - zero-sized in C, only used via pointer.
}

/// <summary>
/// Result struct returned by most FFI calls.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CResult
{
    public nuint StructSize;

    [MarshalAs(UnmanagedType.U1)]
    public bool Success;

    public IntPtr ErrorMessage; // char* — must be freed with zerobus_free_error_message

    [MarshalAs(UnmanagedType.U1)]
    public bool IsRetryable;

    public int ErrorCode;
    public int GrpcCode;

    private static readonly nuint Size = (nuint)Marshal.SizeOf<CResult>();

    public static CResult Create() => new() { StructSize = Size };
}

/// <summary>
/// Opaque stream handle.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CZerobusStream
{
    // Opaque.
}

/// <summary>
/// Stream configuration options passed to the native layer.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CStreamConfigurationOptions
{
    public nuint StructSize;
    public ulong MaxInflightRequests;

    [MarshalAs(UnmanagedType.U1)]
    public bool Recovery;

    public ulong RecoveryTimeoutMs;
    public ulong RecoveryBackoffMs;
    public uint RecoveryRetries;
    public ulong ServerLackOfAckTimeoutMs;
    public ulong FlushTimeoutMs;
    public int RecordType;
    public ulong StreamPausedMaxWaitTimeMs;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasStreamPausedMaxWaitTimeMs;

    public ulong CallbackMaxWaitTimeMs;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasCallbackMaxWaitTimeMs;

    // Optional ack callback function pointers and user data. Set by
    // AckCallbackRegistration.Attach when a callback is configured; null otherwise.
    // The field layout must match the Rust FFI.
    public IntPtr AckOnAck;
    public IntPtr AckOnError;
    public IntPtr AckUserData;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasMaxIngestPayloadBytes;

    public ulong MaxIngestPayloadBytes;

    // Not exposed in .NET yet; present so the mirror matches the native size that NativeAbiTests checks.
    [MarshalAs(UnmanagedType.U1)]
    public bool HasOffsetIdSeed;

    public long OffsetIdSeed;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasCreateRetries;

    public uint CreateRetries;
}

/// <summary>
/// Arrow Flight stream options. Matches <c>CArrowStreamConfigurationOptions</c> in zerobus.h
/// (120 bytes on 64-bit targets). Set <see cref="StructSize"/>, then fill the struct from
/// <c>zerobus_arrow_get_default_config</c>.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CArrowStreamConfigurationOptions
{
    public nuint StructSize;
    public ulong MaxInflightBatches;

    [MarshalAs(UnmanagedType.U1)]
    public bool Recovery;

    public ulong RecoveryTimeoutMs;
    public ulong RecoveryBackoffMs;
    public uint RecoveryRetries;
    public ulong ServerLackOfAckTimeoutMs;
    public ulong FlushTimeoutMs;
    public ulong ConnectionTimeoutMs;
    public int IpcCompression;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasStreamPausedMaxWaitTimeMs;

    public ulong StreamPausedMaxWaitTimeMs;
    public int DictionaryHandling;

    // Must be 0 (CArrowStreamConfigurationOptions.reserved0).
    public uint Reserved0;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasCreateRetries;

    public uint CreateRetries;

    // Optional stats callback (CStreamStatCallback) and its user data. Null
    // unless a metric instrument is enabled when the stream is created.
    public IntPtr StatsCallback;
    public IntPtr StatsUserData;
}

/// <summary>
/// Arrow stream statistic passed to the stats callback. Matches CStreamStat in
/// zerobus.h (56 bytes on 64-bit targets). Valid only during the callback. Read a
/// field only if <see cref="StructSize"/> covers its end.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CStreamStat
{
    public nuint StructSize;
    public int Kind;            // CStreamStatKind
    public int Reason;          // CReconnectReason, valid for a reconnect event
    public long Offset;
    public uint Attempt;
    public uint Reserved0;
    public ulong Records;
    public ulong ApproximateWireBytes;
    public ulong UncompressedBytes;
}

/// <summary>
/// Values of the <c>CStreamStatKind_*</c> defines in zerobus.h, by name.
/// </summary>
internal static class FfiStreamStatKind
{
    internal const int BatchSent = 1;
    internal const int BatchAcked = 2;
    internal const int Reconnected = 3;
}

/// <summary>
/// Values of the <c>CReconnectReason_*</c> defines in zerobus.h, by name.
/// </summary>
internal static class FfiReconnectReason
{
    internal const int None = 0;
    internal const int TransientFailure = 1;
    internal const int ServerRotation = 2;
}

/// <summary>
/// An array of Arrow IPC-encoded batches (<c>CArrowBatchArray</c>). Free it with
/// <c>zerobus_arrow_free_batch_array</c>.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CArrowBatchArray
{
    public IntPtr Batches; // uint8_t**
    public IntPtr Lengths; // uintptr_t*
    public nuint Count;
}

/// <summary>
/// Represents a Proto, JSON, or Avro record returned by get_unacked_records.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CRecord
{
    [MarshalAs(UnmanagedType.U1)]
    public bool IsJson;

    public IntPtr Data;    // uint8_t*
    public nuint DataLen;
}

/// <summary>
/// An array of records returned by get_unacked_records.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CRecordArray
{
    public IntPtr Records; // CRecord*
    public nuint Len;
}

[StructLayout(LayoutKind.Sequential)]
internal struct CZerobusToken
{
    public IntPtr AccessToken;    // freed by zerobus_free_token
    public ulong ExpiresAtUnixMs; // 0 if the server reported no lifetime
}

/// <summary>
/// Stream authentication for the create-with-auth calls. Zero it and set
/// StructSize to the full size; fields of other kinds stay zero.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CStreamAuth
{
    public nuint StructSize;
    public uint Kind;               // CStreamAuthKind
    public IntPtr HeadersCallback;  // HeadersProviderCallback
    public IntPtr UserData;
    public IntPtr FreeUserData;     // HeadersProviderFreeCallback
    public IntPtr ClientId;         // const char*
    public IntPtr ClientSecret;     // const char*
    public IntPtr Token;            // const char*
    public IntPtr IdpTokenCallback;
    public IntPtr CacheIdentity;    // const char*
}

/// <summary>
/// The CStreamAuthKind values this SDK sets. They must match zerobus.h.
/// </summary>
internal static class CStreamAuthKind
{
    internal const uint HeadersProvider = 1;
    internal const uint OAuth = 2;
    internal const uint PersonalAccessToken = 3;
    internal const uint Federated = 4;
}

/// <summary>
/// An identity-provider token result. Matches CIdpToken in zerobus.h. The SDK
/// zeroes the buffer and sets StructSize to its capacity; the callback writes
/// StructSize back, at most that capacity. The minimum is the end of
/// IsRetryable, and Reserved0 stays 0. Both strings come from
/// zerobus_alloc_cstring; the FFI frees them. An error message wins over a token.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct CIdpToken
{
    public nuint StructSize;
    public IntPtr Token;
    public IntPtr ErrorMessage;
    public byte IsRetryable;
    public fixed byte Reserved0[7];
}

/// <summary>
/// Callback signature for the federated identity-provider token supplier.
/// Matches: void (*IdpTokenSupplierCallback)(void* user_data, CIdpToken* out)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void IdpTokenSupplierCallback(IntPtr userData, IntPtr output);

/// <summary>
/// Bits of zerobus_ffi_features().
/// </summary>
internal static class FfiFeature
{
    internal const ulong PatAuth = 1UL << 0;
}

/// <summary>
/// Log severity values passed to <c>zerobus_set_log_callback</c> and carried in
/// <see cref="CLogRecord"/>. Lower values are more severe.
/// Matches the CLogLevel_* defines in zerobus.h.
/// </summary>
internal static class CLogLevel
{
    internal const int Error = 1;
    internal const int Warn = 2;
    internal const int Info = 3;
    internal const int Debug = 4;
    internal const int Trace = 5;
}

/// <summary>
/// A log record delivered to the log callback. The <c>target</c> and
/// <c>message</c> strings are valid only during the callback.
/// Matches: typedef struct CLogRecord { uintptr_t struct_size; CLogLevel level; const char* target; const char* message; }
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct CLogRecord
{
    public nuint StructSize;
    public int Level;
    public IntPtr Target;   // const char*
    public IntPtr Message;  // const char*
}

/// <summary>
/// Stream counters written by zerobus_stream_get_stats. Matches CStreamStats in
/// zerobus.h. Zero it and set StructSize to the full size before the call. The
/// caller frees a non-null LastErrorMessage with zerobus_free_error_message.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CStreamStats
{
    public nuint StructSize;
    public ulong RecordsInFlight;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasLastAckedOffset;

    public long LastAckedOffset;    // 0 when HasLastAckedOffset is false
    public ulong Reconnects;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasLastError;

    public int LastErrorCode;       // ZEROBUS_ERROR_*
    public int LastErrorGrpcCode;   // -1 when there is no error

    [MarshalAs(UnmanagedType.U1)]
    public bool LastErrorRetryable;

    public long LastErrorTimestampMs;
    public IntPtr LastErrorMessage; // char*, freed with zerobus_free_error_message
    public nuint Reserved0;
}

/// <summary>
/// Callback signature for the headers provider.
/// Matches: void (*HeadersProviderCallback)(void* user_data, CHeaders* out)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void HeadersProviderCallback(IntPtr userData, IntPtr output);

/// <summary>
/// Callback that releases the headers provider's user_data.
/// Matches: void (*HeadersProviderFreeCallback)(void* user_data)
/// </summary>
/// <remarks>
/// The FFI owns user_data and invokes this exactly once, after any in-flight
/// GetHeaders callback has returned — so it is safe to free the provider here.
/// May run on an internal SDK worker thread, so it must not throw across the
/// native boundary.
/// </remarks>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void HeadersProviderFreeCallback(IntPtr userData);

/// <summary>
/// Callback for async stream creation completion.
/// Matches: void (*CreateStreamAsyncCallback)(CZerobusStream* stream, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void CreateStreamAsyncCallback(IntPtr stream, IntPtr result, IntPtr userData);

/// <summary>
/// Callback for async offset-returning operations.
/// Matches: void (*OffsetAsyncCallback)(int64_t offset, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void OffsetAsyncCallback(long offset, IntPtr result, IntPtr userData);

/// <summary>
/// Callback for async bool-returning operations.
/// Matches: void (*BoolAsyncCallback)(bool value, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void BoolAsyncCallback([MarshalAs(UnmanagedType.U1)] bool value, IntPtr result, IntPtr userData);

/// <summary>
/// Callback for async record-array-returning operations.
/// Matches: void (*RecordArrayAsyncCallback)(CRecordArray records, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void RecordArrayAsyncCallback(CRecordArray records, IntPtr result, IntPtr userData);

/// <summary>
/// Callback for <c>zerobus_arrow_stream_get_unacked_batches_async</c>. The recipient owns
/// <paramref name="batches"/> and frees it; on failure it is empty.
/// Matches: void (*ArrowBatchArrayAsyncCallback)(CArrowBatchArray batches, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void ArrowBatchArrayAsyncCallback(CArrowBatchArray batches, IntPtr result, IntPtr userData);

/// <summary>
/// Values of the <c>ZEROBUS_ARROW_COMPRESSION_*</c> defines in zerobus.h, by name.
/// </summary>
internal static class FfiArrowCompression
{
    internal const int None = -1;
    internal const int Lz4Frame = 0;
    internal const int Zstd = 1;
}

/// <summary>
/// Values of the <c>ZEROBUS_ARROW_DICTIONARY_*</c> defines in zerobus.h, by name.
/// </summary>
internal static class FfiArrowDictionaryHandling
{
    internal const int Hydrate = 0;
    internal const int Resend = 1;
    internal const int Delta = 2;
}

/// <summary>
/// Callback for <c>zerobus_proto_schema_fetch_async</c>. The schema is owned by the callee
/// and is NULL on failure. The result is borrowed for the duration of the callback.
/// Matches: void (*ProtoSchemaFetchAsyncCallback)(CZerobusProtoSchema* schema, const CResult* result, void* user_data)
/// </summary>
[UnmanagedFunctionPointer(CallingConvention.Cdecl)]
internal delegate void ProtoSchemaFetchAsyncCallback(IntPtr schema, IntPtr result, IntPtr userData);

/// <summary>
/// Struct kinds accepted by zerobus_ffi_struct_size, for the structs this SDK
/// mirrors. The values must match the ZEROBUS_STRUCT_* defines in zerobus.h.
/// </summary>
internal static class FfiStructKind
{
    internal const int Result = 1;
    internal const int StreamConfigurationOptions = 2;
    internal const int Record = 3;
    internal const int RecordArray = 4;
    internal const int Header = 5;
    internal const int Headers = 6;
    internal const int Token = 9;
    internal const int IdpToken = 10;
    internal const int StreamAuth = 11;
    internal const int LogRecord = 12;
    internal const int ArrowStreamConfigurationOptions = 7;
    internal const int ArrowBatchArray = 8;
    internal const int SchemaFetchOptions = 13;
    internal const int StreamStat = 14;
    internal const int StreamStats = 15;
}

/// <summary>
/// Options for <c>zerobus_proto_schema_fetch_async</c>.
/// Matches: typedef struct CSchemaFetchOptions { uintptr_t struct_size; uint32_t timeout_ms; uint32_t reserved0; }
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CSchemaFetchOptions
{
    public nuint StructSize;

    /// <summary>Timeout for each HTTP request, in milliseconds. 0 uses the 30 s default.</summary>
    public uint TimeoutMs;

    /// <summary>Must be 0. Ends the struct at its last field, with no tail padding.</summary>
    public uint Reserved0;

    private static readonly nuint Size = (nuint)Marshal.SizeOf<CSchemaFetchOptions>();

    public static CSchemaFetchOptions Create(uint timeoutMs) => new() { StructSize = Size, TimeoutMs = timeoutMs };
}

/// <summary>
/// Checks the loaded library once after a successful ABI query. Failed checks
/// are retried on the next call, including concurrent calls.
/// </summary>
internal sealed class FfiAbiGuard
{
    private readonly Func<uint> _queryVersion;
    private readonly object _sync = new();
    private volatile bool _checked;

    internal FfiAbiGuard(Func<uint> queryVersion) => _queryVersion = queryVersion;

    internal void Ensure()
    {
        if (_checked)
            return;

        lock (_sync)
        {
            if (_checked)
                return;

            uint actual;
            try
            {
                actual = _queryVersion();
            }
            catch (EntryPointNotFoundException)
            {
                // Libraries released before the ABI query have no such export.
                throw new ZerobusException(
                    $"The loaded zerobus_ffi native library is incompatible: expected ABI version {NativeMethods.ExpectedFfiAbiVersion}, found a library without an ABI version (older than this SDK). Install the native library that matches this SDK version.",
                    isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
            }

            NativeMethods.CheckAbiVersion(actual);
            _checked = true;
        }
    }
}

/// <summary>
/// P/Invoke declarations for the zerobus_ffi native library.
/// </summary>
internal static partial class NativeMethods
{
    private const string LibName = "zerobus_ffi";

    /// <summary>
    /// ABI version this SDK is built against. Must match the
    /// ZEROBUS_FFI_ABI_VERSION define in zerobus.h.
    /// </summary>
    internal const uint ExpectedFfiAbiVersion = 5;

    /// <summary>
    /// The FFI version that added the exports this SDK names in its
    /// EntryPointNotFound messages, such as zerobus_set_log_callback and
    /// zerobus_stream_get_stats.
    /// </summary>
    internal const string RequiredFfiVersion = "2.0.0";

    /// <summary>
    /// Maps a missing export (an older native library on the search path) to a
    /// non-retryable <see cref="ZerobusException"/> that names the export, the
    /// feature that needs it and <see cref="RequiredFfiVersion"/>. Same pattern
    /// as <see cref="CheckAbiVersion"/>.
    /// </summary>
    internal static ZerobusException RequiresNewerFfi(
        string export, string feature, EntryPointNotFoundException exception) =>
        new(
            $"The loaded zerobus_ffi native library does not export {export}: {exception.Message}. {feature} needs zerobus-ffi {RequiredFfiVersion} or later. Install the native library that matches this SDK version.",
            isRetryable: false,
            ZerobusErrorCode.InvalidArgument,
            grpcCode: null,
            innerException: exception);

    private static readonly FfiAbiGuard AbiGuard = new(FfiAbiVersion);

    static NativeMethods()
    {
        NativeLibrary.SetDllImportResolver(typeof(NativeMethods).Assembly, ResolveLibrary);
    }

    /// <summary>
    /// Rejects an incompatible native library before calling another FFI entry
    /// point. Only a successful check is cached.
    /// </summary>
    internal static void EnsureFfiAbi() => AbiGuard.Ensure();

    /// <summary>
    /// Throws a non-retryable <see cref="ZerobusException"/> naming both
    /// versions when <paramref name="actual"/> differs from
    /// <see cref="ExpectedFfiAbiVersion"/>.
    /// </summary>
    internal static void CheckAbiVersion(uint actual)
    {
        if (actual != ExpectedFfiAbiVersion)
        {
            throw new ZerobusException(
                $"The loaded zerobus_ffi native library is incompatible: expected ABI version {ExpectedFfiAbiVersion}, found {actual}. Install the native library that matches this SDK version.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }
    }

    private static IntPtr ResolveLibrary(
        string libraryName,
        Assembly assembly,
        DllImportSearchPath? searchPath)
    {
        if (!string.Equals(libraryName, LibName, StringComparison.Ordinal))
        {
            return IntPtr.Zero;
        }

        var fileName = GetLibraryFileName();

        if (NativeLibrary.TryLoad(fileName, assembly, searchPath, out var handle))
        {
            return handle;
        }

        var baseDir = AppContext.BaseDirectory;
        var rid = RuntimeInformation.RuntimeIdentifier;
        var candidate = Path.Combine(baseDir, "runtimes", rid, "native", fileName);

        return NativeLibrary.TryLoad(candidate, out handle) ? handle : IntPtr.Zero;
    }

    private static string GetLibraryFileName()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
        {
            return "zerobus_ffi.dll";
        }

        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
        {
            return "libzerobus_ffi.dylib";
        }

        return "libzerobus_ffi.so";
    }

    // --- SDK lifecycle ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_free")]
    public static extern void SdkFree(IntPtr sdk);

    // --- Stream creation ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream")]
    public static extern unsafe IntPtr SdkCreateStream(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_headers_provider")]
    public static extern unsafe IntPtr SdkCreateStreamWithHeadersProvider(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        HeadersProviderCallback headersCallback,
        IntPtr userData,
        HeadersProviderFreeCallback? freeUserData,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_headers_provider_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateStreamWithHeadersProviderAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        HeadersProviderCallback headersCallback,
        IntPtr userData,
        HeadersProviderFreeCallback? freeUserData,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr callbackUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_auth")]
    public static extern unsafe IntPtr SdkCreateStreamWithAuth(
        IntPtr sdk,
        IntPtr tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_auth_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateStreamWithAuthAsync(
        IntPtr sdk,
        IntPtr tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr callbackUserData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateStreamAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_pat")]
    public static extern unsafe IntPtr SdkCreateStreamWithPersonalAccessToken(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string token,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_stream_with_pat_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateStreamWithPersonalAccessTokenAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        byte* descriptorProtoBytes,
        nuint descriptorProtoLen,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string token,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_recreate_stream_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkRecreateStreamAsync(
        IntPtr sdk,
        IntPtr stream,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_is_closed")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamIsClosed(IntPtr stream);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_get_stats")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamGetStats(IntPtr stream, ref CStreamStats output, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_free")]
    public static extern void StreamFree(IntPtr stream);

    // --- Record ingestion ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_proto_record")]
    public static extern unsafe long StreamIngestProtoRecord(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_proto_record_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool StreamIngestProtoRecordAsync(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_json_record")]
    public static extern long StreamIngestJsonRecord(
        IntPtr stream,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string jsonData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_json_record_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamIngestJsonRecordAsync(
        IntPtr stream,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string jsonData,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_proto_records")]
    public static extern unsafe long StreamIngestProtoRecords(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_proto_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool StreamIngestProtoRecordsAsync(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_json_records")]
    public static extern unsafe long StreamIngestJsonRecords(
        IntPtr stream,
        byte** jsonRecords,
        nuint numRecords,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_json_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool StreamIngestJsonRecordsAsync(
        IntPtr stream,
        byte** jsonRecords,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Avro record format (Beta); exported only by an FFI built with the `avro` feature ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_avro_stream_with_auth")]
    public static extern IntPtr SdkCreateAvroStreamWithAuth(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string avroSchemaJson,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_avro_stream_with_auth_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkCreateAvroStreamWithAuthAsync(
        IntPtr sdk,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string avroSchemaJson,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_avro_record")]
    public static extern unsafe long StreamIngestAvroRecord(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_avro_record_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool StreamIngestAvroRecordAsync(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_avro_records")]
    public static extern unsafe long StreamIngestAvroRecords(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_ingest_avro_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool StreamIngestAvroRecordsAsync(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Acknowledgment / flush ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_wait_for_offset")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamWaitForOffset(
        IntPtr stream,
        long offset,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_wait_for_offset_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamWaitForOffsetAsync(
        IntPtr stream,
        long offset,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_flush")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamFlush(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_flush_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamFlushAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_get_unacked_records")]
    public static extern CRecordArray StreamGetUnackedRecords(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_get_unacked_records_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamGetUnackedRecordsAsync(
        IntPtr stream,
        RecordArrayAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_free_record_array")]
    public static extern void FreeRecordArray(CRecordArray array);

    // --- Stream close ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_close")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamClose(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_stream_close_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool StreamCloseAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Arrow Flight streams ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_get_default_config")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowGetDefaultConfig(ref CArrowStreamConfigurationOptions options);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth")]
    public static extern unsafe IntPtr SdkCreateArrowStreamWithAuth(
        IntPtr sdk,
        IntPtr tableName,
        byte* schemaIpcBytes,
        nuint schemaIpcLen,
        ref CStreamAuth auth,
        ref CArrowStreamConfigurationOptions options,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_create_arrow_stream_with_auth_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool SdkCreateArrowStreamWithAuthAsync(
        IntPtr sdk,
        IntPtr tableName,
        byte* schemaIpcBytes,
        nuint schemaIpcLen,
        ref CStreamAuth auth,
        ref CArrowStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_recreate_arrow_stream_with_copy")]
    public static extern IntPtr SdkRecreateArrowStreamWithCopy(IntPtr sdk, IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_recreate_arrow_stream_with_copy_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkRecreateArrowStreamWithCopyAsync(
        IntPtr sdk, IntPtr stream, CreateStreamAsyncCallback callback, IntPtr userData, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_batch")]
    public static extern unsafe long ArrowStreamIngestBatch(
        IntPtr stream,
        byte* ipcBytes,
        nuint ipcLen,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_batch_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool ArrowStreamIngestBatchAsync(
        IntPtr stream,
        byte* ipcBytes,
        nuint ipcLen,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_c_data")]
    public static extern unsafe long ArrowStreamIngestCData(
        IntPtr stream,
        CArrowArray* array,
        CArrowSchema* schema,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_ingest_c_data_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern unsafe bool ArrowStreamIngestCDataAsync(
        IntPtr stream,
        CArrowArray* array,
        CArrowSchema* schema,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_wait_for_offset")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamWaitForOffset(IntPtr stream, long offset, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_wait_for_offset_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamWaitForOffsetAsync(
        IntPtr stream,
        long offset,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_flush")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamFlush(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_flush_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamFlushAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_close")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamClose(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_close_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamCloseAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_get_unacked_batches")]
    public static extern CArrowBatchArray ArrowStreamGetUnackedBatches(IntPtr stream, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_get_unacked_batches_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamGetUnackedBatchesAsync(
        IntPtr stream,
        ArrowBatchArrayAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_free_batch_array")]
    public static extern void ArrowFreeBatchArray(CArrowBatchArray array);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_is_closed")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamIsClosed(IntPtr stream);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_get_stats")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool ArrowStreamGetStats(IntPtr stream, ref CStreamStats output, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_arrow_stream_free")]
    public static extern void ArrowStreamFree(IntPtr stream);

    // --- Memory management ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_free_error_message")]
    public static extern void FreeErrorMessage(IntPtr message);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_alloc_header_array")]
    public static extern IntPtr AllocHeaderArray(nuint count);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_alloc_cstring")]
    public static extern unsafe IntPtr AllocCString(byte* data, nuint len);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_alloc_retryable_error_message")]
    public static extern unsafe IntPtr AllocRetryableErrorMessage(byte* data, nuint len);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_free_headers")]
    public static extern void FreeHeaders(ref CHeaders headers);

    // --- Configuration ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_get_default_config")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool GetDefaultConfig(ref CStreamConfigurationOptions options);

    // --- SDK builder ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_new")]
    public static extern IntPtr SdkBuilderNew();

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_endpoint")]
    public static extern void SdkBuilderEndpoint(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_unity_catalog_url")]
    public static extern void SdkBuilderUnityCatalogUrl(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_sdk_identifier")]
    public static extern void SdkBuilderSdkIdentifier(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_application_name")]
    public static extern void SdkBuilderApplicationName(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_producer_id")]
    public static extern void SdkBuilderProducerId(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_connection_per_stream")]
    public static extern void SdkBuilderConnectionPerStream(
        IntPtr builder,
        [MarshalAs(UnmanagedType.I1)] bool enabled);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_token_cache_enabled")]
    public static extern void SdkBuilderTokenCacheEnabled(
        IntPtr builder,
        [MarshalAs(UnmanagedType.I1)] bool enabled);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_token_refresh_buffer_ms")]
    public static extern void SdkBuilderTokenRefreshBufferMs(
        IntPtr builder,
        ulong bufferMs);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_disable_tls")]
    public static extern void SdkBuilderDisableTls(IntPtr builder);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_pem")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsCaCertificatePem(
        IntPtr builder, byte[] pem, nuint pemLength, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_file")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsCaCertificateFile(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string path,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_client_identity_pem")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsClientIdentityPem(
        IntPtr builder, byte[] cert, nuint certLength, byte[] key, nuint keyLength, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_client_identity_files")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsClientIdentityFiles(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string certPath,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string keyPath,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_domain_name")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsDomainName(
        IntPtr builder,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string domainName,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_tls_without_native_roots")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool SdkBuilderTlsWithoutNativeRoots(IntPtr builder, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_build")]
    public static extern IntPtr SdkBuilderBuild(IntPtr builder, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_sdk_builder_free")]
    public static extern void SdkBuilderFree(IntPtr builder);

    // --- Dynamic protobuf schema ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_proto_schema_from_uc_json")]
    internal static extern IntPtr ProtoSchemaFromUcJson(
        [MarshalAs(UnmanagedType.LPUTF8Str)] string json, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_proto_schema_descriptor_bytes")]
    internal static extern IntPtr ProtoSchemaDescriptorBytes(IntPtr schema, out nuint length);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_proto_schema_encode_json")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ProtoSchemaEncodeJson(IntPtr schema,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string json, out IntPtr data, out nuint length, ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_free_proto_bytes")]
    internal static extern void FreeProtoBytes(IntPtr data, nuint length);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_proto_schema_free")]
    internal static extern void ProtoSchemaFree(IntPtr schema);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_proto_schema_fetch_async")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool ProtoSchemaFetchAsync(
        [MarshalAs(UnmanagedType.LPUTF8Str)] string workspaceUrl,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        in CSchemaFetchOptions options,
        ProtoSchemaFetchAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- OAuth token ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_get_token")]
    [return: MarshalAs(UnmanagedType.U1)]
    public static extern bool GetToken(
        [MarshalAs(UnmanagedType.LPUTF8Str)] string workspaceUrl,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string tableName,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientId,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string clientSecret,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string workspaceId,
        ref CZerobusToken token,
        ref CResult result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_free_token")]
    public static extern void FreeToken(ref CZerobusToken token);

    // --- Logging ---

    /// <summary>
    /// Sets or clears the process-wide log callback. <paramref name="minLevel"/>
    /// must be a CLogLevel value (1-5) when <paramref name="callback"/> is non-NULL;
    /// clearing ignores it. <paramref name="freeUserData"/> is a <c>void (*)(void*)</c> hook
    /// for <paramref name="userData"/>, or NULL when the caller keeps it.
    /// Returns false and fills <paramref name="result"/> on failure.
    /// </summary>
    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_set_log_callback")]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool SetLogCallback(
        IntPtr callback,
        int minLevel,
        IntPtr userData,
        IntPtr freeUserData,
        ref CResult result);

    // --- Library version and ABI ---

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_ffi_abi_version")]
    internal static extern uint FfiAbiVersion();

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_ffi_struct_size")]
    internal static extern nuint FfiStructSize(int kind);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl, EntryPoint = "zerobus_ffi_features")]
    internal static extern ulong FfiFeatures();
}
