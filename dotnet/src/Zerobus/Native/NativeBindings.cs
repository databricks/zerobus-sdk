// P/Invoke bindings to the Rust FFI layer (zerobus-ffi).
// This is the .NET equivalent of ffi.go in the Go SDK.

using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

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

internal enum CStreamAuthKind : uint
{
    HeadersProvider = 1,
    OAuth = 2,
    Pat = 3,
    Federated = 4,
}

[StructLayout(LayoutKind.Sequential)]
internal struct CStreamAuth
{
    public nuint StructSize;
    public CStreamAuthKind Kind;
    public IntPtr HeadersCallback;
    public IntPtr UserData;
    public IntPtr FreeUserData;
    public IntPtr ClientId;
    public IntPtr ClientSecret;
    public IntPtr Token;
    public IntPtr IdpTokenCallback;
    public IntPtr CacheIdentity;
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
    // AckCallbackRegistry.Apply when the options carry an IAckCallback.
    public IntPtr AckOnAck;
    public IntPtr AckOnError;
    public IntPtr AckUserData;

    [MarshalAs(UnmanagedType.U1)]
    public bool HasMaxIngestPayloadBytes;

    public ulong MaxIngestPayloadBytes;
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
    internal const int ArrowStreamConfigurationOptions = 7;
    internal const int ArrowBatchArray = 8;
    internal const int Token = 9;
    internal const int IdpToken = 10;
    internal const int StreamAuth = 11;
    internal const int StreamStats = 12;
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
                    isRetryable: false);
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
                isRetryable: false);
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

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkFree(IntPtr sdk);

    // --- Stream creation ---

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_stream_with_auth", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial IntPtr SdkCreateStreamWithAuth(
        IntPtr sdk, string tableName,
        byte* descriptorProtoBytes, nuint descriptorProtoLen, ref CStreamAuth auth,
        ref CStreamConfigurationOptions options, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_stream_with_auth_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool SdkCreateStreamWithAuthAsync(
        IntPtr sdk, string tableName,
        byte* descriptorProtoBytes, nuint descriptorProtoLen, ref CStreamAuth auth,
        ref CStreamConfigurationOptions options, CreateStreamAsyncCallback callback,
        IntPtr callbackUserData, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_recreate_stream")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial IntPtr SdkRecreateStream(
        IntPtr sdk,
        IntPtr stream,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_recreate_stream_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool SdkRecreateStreamAsync(
        IntPtr sdk,
        IntPtr stream,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_is_closed")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamIsClosed(IntPtr stream);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void StreamFree(IntPtr stream);

    // --- Record ingestion ---

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_proto_record")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long StreamIngestProtoRecord(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_proto_record_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool StreamIngestProtoRecordAsync(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_json_record", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial long StreamIngestJsonRecord(
        IntPtr stream,
        string jsonData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_json_record_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamIngestJsonRecordAsync(
        IntPtr stream,
        string jsonData,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_proto_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long StreamIngestProtoRecords(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_proto_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool StreamIngestProtoRecordsAsync(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_json_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long StreamIngestJsonRecords(
        IntPtr stream,
        byte** jsonRecords,
        nuint numRecords,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_json_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool StreamIngestJsonRecordsAsync(
        IntPtr stream,
        byte** jsonRecords,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Avro record format (Beta); exported only by an FFI built with the `avro` feature ---

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_avro_stream_with_auth", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial IntPtr SdkCreateAvroStreamWithAuth(
        IntPtr sdk,
        string tableName,
        string avroSchemaJson,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_create_avro_stream_with_auth_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool SdkCreateAvroStreamWithAuthAsync(
        IntPtr sdk,
        string tableName,
        string avroSchemaJson,
        ref CStreamAuth auth,
        ref CStreamConfigurationOptions options,
        CreateStreamAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_avro_record")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long StreamIngestAvroRecord(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_avro_record_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool StreamIngestAvroRecordAsync(
        IntPtr stream,
        byte* data,
        nuint dataLen,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_avro_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial long StreamIngestAvroRecords(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_ingest_avro_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static unsafe partial bool StreamIngestAvroRecordsAsync(
        IntPtr stream,
        byte** records,
        nuint* recordLens,
        nuint numRecords,
        OffsetAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Acknowledgment / flush ---

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_wait_for_offset")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamWaitForOffset(
        IntPtr stream,
        long offset,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_wait_for_offset_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamWaitForOffsetAsync(
        IntPtr stream,
        long offset,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_flush")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamFlush(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_flush_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamFlushAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_get_unacked_records")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial CRecordArray StreamGetUnackedRecords(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_get_unacked_records_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamGetUnackedRecordsAsync(
        IntPtr stream,
        RecordArrayAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_free_record_array")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void FreeRecordArray(CRecordArray array);

    // --- Stream close ---

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_close")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamClose(IntPtr stream, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_stream_close_async")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool StreamCloseAsync(
        IntPtr stream,
        BoolAsyncCallback callback,
        IntPtr userData,
        ref CResult result);

    // --- Memory management ---

    [LibraryImport(LibName, EntryPoint = "zerobus_free_error_message")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void FreeErrorMessage(IntPtr message);

    [LibraryImport(LibName, EntryPoint = "zerobus_alloc_header_array")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial IntPtr AllocHeaderArray(nuint count);

    [LibraryImport(LibName, EntryPoint = "zerobus_alloc_cstring")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial IntPtr AllocCString(byte* data, nuint len);

    [LibraryImport(LibName, EntryPoint = "zerobus_alloc_retryable_error_message")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static unsafe partial IntPtr AllocRetryableErrorMessage(byte* data, nuint len);

    [LibraryImport(LibName, EntryPoint = "zerobus_free_headers")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void FreeHeaders(ref CHeaders headers);

    // --- Configuration ---

    [LibraryImport(LibName, EntryPoint = "zerobus_get_default_config")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool GetDefaultConfig(ref CStreamConfigurationOptions options);

    // --- SDK builder ---

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_new")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial IntPtr SdkBuilderNew();

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_endpoint", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderEndpoint(
        IntPtr builder,
        string value);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_unity_catalog_url", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderUnityCatalogUrl(
        IntPtr builder,
        string value);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_sdk_identifier", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderSdkIdentifier(
        IntPtr builder,
        string value);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_application_name", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderApplicationName(
        IntPtr builder,
        string value);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_connection_per_stream")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderConnectionPerStream(
        IntPtr builder,
        [MarshalAs(UnmanagedType.I1)] bool enabled);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_disable_tls")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderDisableTls(IntPtr builder);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_build")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial IntPtr SdkBuilderBuild(IntPtr builder, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void SdkBuilderFree(IntPtr builder);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_token_cache_enabled")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void SdkBuilderTokenCacheEnabled(IntPtr builder, [MarshalAs(UnmanagedType.U1)] bool enabled);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_token_refresh_buffer_ms")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void SdkBuilderTokenRefreshBufferMs(IntPtr builder, ulong bufferMs);

    // --- OAuth token ---

    [LibraryImport(LibName, EntryPoint = "zerobus_get_token", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    public static partial bool GetToken(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        string workspaceId,
        ref CZerobusToken token,
        ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_free_token")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    public static partial void FreeToken(ref CZerobusToken token);

    // --- Library version and ABI ---

    [LibraryImport(LibName, EntryPoint = "zerobus_ffi_features")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial ulong FfiFeatures();

    [LibraryImport(LibName, EntryPoint = "zerobus_ffi_abi_version")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial uint FfiAbiVersion();

    [LibraryImport(LibName, EntryPoint = "zerobus_ffi_struct_size")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial nuint FfiStructSize(int kind);
}
