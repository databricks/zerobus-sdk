// High-level safe wrappers around P/Invoke calls.
// Handles marshalling, error conversion, and memory management.
// This is the .NET equivalent of the unexported ffi* functions in ffi.go.

using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Provides safe, managed wrappers around the raw P/Invoke layer.
/// All methods convert <see cref="CResult"/> errors into <see cref="ZerobusException"/>.
/// </summary>
internal static partial class NativeInterop
{
    private const int StackAllocThresholdBytes = 4096;
    private const string MissingPatFeatureMessage = "The native Zerobus library was built without the 'pat-auth' feature. Rebuild it with --features pat-auth to use personal access token authentication.";
    internal const string MissingAvroFeatureMessage = "The native Zerobus library was built without the 'avro' feature. Rebuild it with --features avro to use Avro streams.";

    private static readonly ulong MaxUnixTimeMs = (ulong)DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

#if DEBUG
    // Runs inside each async operation's scheduling try, just before the P/Invoke.
    internal static Action? BeforeAsyncScheduleForTest;
    // Gets the callback handle after ScheduleThrew frees it, so a test can check the free.
    internal static Action<GCHandle>? AfterScheduleThrewForTest;
#endif

    // A scheduling call threw, so the callback never runs: free its handle and name a missing export.
    internal static void ScheduleThrew(GCHandle handle, string export, string feature, Exception exception)
    {
        handle.Free();
#if DEBUG
        AfterScheduleThrewForTest?.Invoke(handle);
#endif
        if (exception is EntryPointNotFoundException missing)
            throw NativeMethods.RequiresNewerFfi(export, feature, missing);
    }

    private static unsafe void ApplyResult(TaskCompletionSource tcs, CResult* result)
    {
        if (result->Success)
            tcs.TrySetResult();
        else
            tcs.TrySetException(ToException(result));
    }

    private static unsafe void ApplyResult<T>(TaskCompletionSource<T> tcs, CResult* result, T successValue)
    {
        if (result->Success)
            tcs.TrySetResult(successValue);
        else
            tcs.TrySetException(ToException(result));
    }

    private static ReadOnlyMemory<byte>[] ConvertRecordArrayAndFree(CRecordArray cArray)
    {
        if ((int)cArray.Len == 0 || cArray.Records == IntPtr.Zero)
            return [];

        try
        {
            var records = new ReadOnlyMemory<byte>[(int)cArray.Len];
            var recordSize = Marshal.SizeOf<CRecord>();

            for (var i = 0; i < (int)cArray.Len; i++)
            {
                var cRecord = Marshal.PtrToStructure<CRecord>(cArray.Records + (nint)i * recordSize);
                var data = new byte[(int)cRecord.DataLen];
                Marshal.Copy(cRecord.Data, data, 0, data.Length);
                records[i] = data;
            }

            return records;
        }
        finally
        {
            NativeMethods.FreeRecordArray(cArray);
        }
    }

    /// <summary>
    /// Converts a transient <see cref="CResult"/> pointer (valid only for the duration of
    /// a native callback) to a <see cref="ZerobusException"/>.
    /// Unlike <see cref="ToException(ref CResult)"/>, this overload does <b>not</b> free
    /// the error message — Rust owns and frees it after the callback returns.
    /// </summary>
    internal static unsafe ZerobusException ToException(CResult* result)
    {
        var message = result->ErrorMessage != IntPtr.Zero
            ? Marshal.PtrToStringUTF8(result->ErrorMessage) ?? "unknown error"
            : "unknown error";
        return CreateException(message, result->IsRetryable, result->ErrorCode, result->GrpcCode);
    }

    /// <summary>
    /// Converts a <see cref="CResult"/> to a <see cref="ZerobusException"/> (or null on success).
    /// Frees the native error message string.
    /// </summary>
    internal static ZerobusException? ToException(ref CResult result)
    {
        if (result.Success)
            return null;

        string message;
        if (result.ErrorMessage != IntPtr.Zero)
        {
            message = Marshal.PtrToStringUTF8(result.ErrorMessage) ?? "unknown error";
            NativeMethods.FreeErrorMessage(result.ErrorMessage);
            result.ErrorMessage = IntPtr.Zero;
        }
        else
        {
            message = "unknown error";
        }

        return CreateException(message, result.IsRetryable, result.ErrorCode, result.GrpcCode);
    }

    // A rejected result struct can leave both fields at zero. Do not report
    // that unwritten gRPC value as OK on a failed call.
    private static ZerobusException CreateException(string message, bool isRetryable, int errorCode, int grpcCode)
    {
        return new ZerobusException(message, isRetryable, ToErrorCode(errorCode), errorCode == 0 ? null : grpcCode);
    }

    private static ZerobusErrorCode ToErrorCode(int errorCode)
    {
        // Native code values come from ZEROBUS_ERROR_* in rust/ffi/zerobus.h.
        return errorCode switch
        {
            1 => ZerobusErrorCode.ChannelCreation,
            2 => ZerobusErrorCode.CreateStream,
            3 => ZerobusErrorCode.TlsConnection,
            4 => ZerobusErrorCode.InvalidZerobusEndpoint,
            5 => ZerobusErrorCode.InvalidTableName,
            6 => ZerobusErrorCode.InvalidUcEndpoint,
            7 => ZerobusErrorCode.InvalidUcToken,
            8 => ZerobusErrorCode.StreamClosed,
            9 => ZerobusErrorCode.InvalidArgument,
            10 => ZerobusErrorCode.InvalidSchema,
            11 => ZerobusErrorCode.UnexpectedStreamResponse,
            12 => ZerobusErrorCode.InvalidState,
            13 => ZerobusErrorCode.ConnectionTimeout,
            14 => ZerobusErrorCode.TokenFetch,
            15 => ZerobusErrorCode.TokenTemporarilyUnavailable,
            16 => ZerobusErrorCode.SchemaFetch,
            17 => ZerobusErrorCode.UnaryIngest,
            18 => ZerobusErrorCode.InvalidPointer,
            19 => ZerobusErrorCode.Panic,
            20 => ZerobusErrorCode.ConcurrentHeadersCallback,
            21 => ZerobusErrorCode.BlockingInAckCallback,
            22 => ZerobusErrorCode.Unknown,
            _ => ZerobusErrorCode.Unknown,
        };
    }

    /// <summary>
    /// Throws if the <see cref="CResult"/> indicates failure.
    /// </summary>
    internal static void ThrowIfFailed(ref CResult result)
    {
        var ex = ToException(ref result);
        if (ex is not null)
            throw ex;
    }

    /// <summary>
    /// Creates a stream with OAuth credentials.
    /// </summary>
    public static unsafe IntPtr SdkCreateStream(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        string clientId,
        string clientSecret,
        ref CStreamConfigurationOptions options)
    {
        var result = CResult.Create();
        IntPtr ptr;

        fixed (byte* descPtr = descriptorProto)
        {
            ptr = NativeMethods.SdkCreateStream(
                sdkPtr,
                tableName,
                descPtr,
                (nuint)descriptorProto.Length,
                clientId,
                clientSecret,
                ref options,
                ref result);
        }

        if (ptr == IntPtr.Zero)
        {
            var ex = ToException(ref result);
            throw ex ?? new ZerobusException("Failed to create stream", isRetryable: false);
        }

        return ptr;
    }

    /// <summary>
    /// Fetches a protobuf schema from Unity Catalog asynchronously. The callback runs on an SDK
    /// runtime thread and passes the owned native schema to <paramref name="fromHandle"/>, which
    /// must free it on failure. A failed schedule or native error faults the returned task.
    /// A native library without the export throws at the call.
    /// </summary>
    /// <remarks>
    /// The inputs are copied by Rust before this method returns. The callback frees its GCHandle once.
    /// </remarks>
    public static unsafe Task<T> ProtoSchemaFetchAsync<T>(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        uint timeoutMs,
        Func<IntPtr, T> fromHandle)
    {
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callbackHandle = default(GCHandle);

        ProtoSchemaFetchAsyncCallback callbackDelegate = (schema, result, _) =>
        {
            try
            {
                if (!((CResult*)result)->Success)
                    tcs.TrySetException(ToException((CResult*)result));
                else if (schema == IntPtr.Zero)
                    tcs.TrySetException(new ZerobusException("Schema fetch returned no schema", isRetryable: false));
                else
                    tcs.TrySetResult(fromHandle(schema));
            }
            catch (Exception ex)
            {
                tcs.TrySetException(ex);
            }
            finally
            {
                if (callbackHandle.IsAllocated)
                    callbackHandle.Free();
            }
        };

        callbackHandle = GCHandle.Alloc(callbackDelegate);

        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeProtoSchemaFetchForTest?.Invoke();
#endif
            scheduled = NativeMethods.ProtoSchemaFetchAsync(
                workspaceUrl,
                tableName,
                clientId,
                clientSecret,
                CSchemaFetchOptions.Create(timeoutMs),
                callbackDelegate,
                IntPtr.Zero,
                ref result);
        }
        catch (Exception e)
        {
            // The call did not reach the native code, so the callback never runs.
            callbackHandle.Free();
            if (e is EntryPointNotFoundException missing)
                throw NativeMethods.RequiresNewerFfi(
                    "zerobus_proto_schema_fetch_async", "FetchAsync", missing);
            throw;
        }

        if (!scheduled)
        {
            // The callback does not run when scheduling fails, so this path owns the handle.
            var ex = ToException(ref result)
                     ?? new ZerobusException("Failed to schedule schema fetch", isRetryable: false);
            tcs.TrySetException(ex);
            callbackHandle.Free();
        }

        return tcs.Task;
    }

#if DEBUG
    // Runs inside the fetch scheduling try, just before the P/Invoke.
    internal static Action? BeforeProtoSchemaFetchForTest;
#endif

    /// <summary>
    /// Creates a stream with OAuth credentials asynchronously.
    /// Returns immediately; the returned <see cref="Task{IntPtr}"/> completes on the Tokio
    /// thread when stream creation succeeds or fails.
    /// </summary>
    /// <remarks>
    /// <paramref name="descriptorProto"/> is copied by Rust before this method returns, so
    /// the span does not need to remain valid after the call.
    /// </remarks>
    public static unsafe Task<IntPtr> SdkCreateStreamAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        string clientId,
        string clientSecret,
        ref CStreamConfigurationOptions options)
    {
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback callbackDelegate = (stream, result, _) =>
        {
            ApplyResult(tcs, (CResult*)result, stream);
        };

        var handle = GCHandle.Alloc(callbackDelegate);

        var result = CResult.Create();
        bool scheduled;
        try
        {
            fixed (byte* descPtr = descriptorProto)
            {
#if DEBUG
                BeforeAsyncScheduleForTest?.Invoke();
#endif
                scheduled = NativeMethods.SdkCreateStreamAsync(
                    sdkPtr,
                    tableName,
                    descPtr,
                    (nuint)descriptorProto.Length,
                    clientId,
                    clientSecret,
                    ref options,
                    callbackDelegate,
                    IntPtr.Zero,
                    ref result);
            }
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_sdk_create_stream_async", "CreateStreamAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref result)
                     ?? new ZerobusException("Failed to schedule async stream creation", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    internal static IntPtr SdkCreateAvroStreamWithAuth(
        IntPtr sdkPtr, string tableName, string schema, StreamAuth auth,
        ref CStreamConfigurationOptions options)
    {
        using var nativeAuth = NativeStreamAuth.Create(auth);
        CheckPatSupport(auth);
        var result = CResult.Create();
        IntPtr ptr;
        try
        {
            ptr = NativeMethods.SdkCreateAvroStreamWithAuth(
                sdkPtr, tableName, schema, ref nativeAuth.Value, ref options, ref result);
            nativeAuth.TransferOwnership();
        }
        catch (EntryPointNotFoundException)
        {
            throw new ZerobusException(MissingAvroFeatureMessage, isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }
        if (ptr == IntPtr.Zero)
            throw ToException(ref result) ?? new ZerobusException("Failed to create Avro stream", isRetryable: false);
        return ptr;
    }

    internal static unsafe Task<IntPtr> SdkCreateAvroStreamWithAuthAsync(
        IntPtr sdkPtr, string tableName, string schema, StreamAuth auth,
        ref CStreamConfigurationOptions options)
    {
        using var nativeAuth = NativeStreamAuth.Create(auth);
        CheckPatSupport(auth);
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        CreateStreamAsyncCallback callback = (stream, result, _) => ApplyResult(tcs, (CResult*)result, stream);
        var callbackHandle = GCHandle.Alloc(callback);
        try
        {
            var result = CResult.Create();
            bool scheduled;
            try
            {
                scheduled = NativeMethods.SdkCreateAvroStreamWithAuthAsync(
                    sdkPtr, tableName, schema, ref nativeAuth.Value, ref options, callback, IntPtr.Zero, ref result);
                nativeAuth.TransferOwnership();
            }
            catch (EntryPointNotFoundException)
            {
                throw new ZerobusException(MissingAvroFeatureMessage, isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
            }
            if (!scheduled)
                tcs.TrySetException(ToException(ref result)
                    ?? new ZerobusException("Failed to schedule async Avro stream creation", isRetryable: false));
        }
        catch
        {
            callbackHandle.Free();
            throw;
        }
        _ = tcs.Task.ContinueWith(
            _ => callbackHandle.Free(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return tcs.Task;
    }

    /// <summary>
    /// Creates a stream with a personal access token.
    /// </summary>
    public static unsafe IntPtr SdkCreateStreamWithPersonalAccessToken(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        string token,
        ref CStreamConfigurationOptions options)
    {
        var result = CResult.Create();
        IntPtr ptr;

        try
        {
            fixed (byte* descPtr = descriptorProto)
            {
                ptr = NativeMethods.SdkCreateStreamWithPersonalAccessToken(
                    sdkPtr,
                    tableName,
                    descPtr,
                    (nuint)descriptorProto.Length,
                    token,
                    ref options,
                    ref result);
            }
        }
        catch (EntryPointNotFoundException)
        {
            throw new ZerobusException(MissingPatFeatureMessage, isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }

        if (ptr == IntPtr.Zero)
        {
            var ex = ToException(ref result);
            throw ex ?? new ZerobusException("Failed to create stream with personal access token", isRetryable: false);
        }

        return ptr;
    }

    /// <summary>
    /// Creates a stream with a personal access token asynchronously.
    /// Returns immediately; the returned <see cref="Task{IntPtr}"/> completes on the Tokio
    /// thread when stream creation succeeds or fails.
    /// </summary>
    /// <remarks>
    /// <paramref name="descriptorProto"/> and <paramref name="token"/> are copied by Rust
    /// before this method returns, so neither needs to remain valid after the call.
    /// </remarks>
    public static unsafe Task<IntPtr> SdkCreateStreamWithPersonalAccessTokenAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        string token,
        ref CStreamConfigurationOptions options)
    {
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback callbackDelegate = (stream, result, _) =>
        {
            ApplyResult(tcs, (CResult*)result, stream);
        };

        var handle = GCHandle.Alloc(callbackDelegate);

        try
        {
            fixed (byte* descPtr = descriptorProto)
            {
                var result = CResult.Create();
                bool scheduled;
                try
                {
                    scheduled = NativeMethods.SdkCreateStreamWithPersonalAccessTokenAsync(
                        sdkPtr,
                        tableName,
                        descPtr,
                        (nuint)descriptorProto.Length,
                        token,
                        ref options,
                        callbackDelegate,
                        IntPtr.Zero,
                        ref result);
                }
                catch (EntryPointNotFoundException)
                {
                    throw new ZerobusException(MissingPatFeatureMessage, isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
                }

                if (!scheduled)
                {
                    var ex = ToException(ref result)
                             ?? new ZerobusException("Failed to schedule async stream creation with personal access token", isRetryable: false);
                    tcs.TrySetException(ex);
                }
            }
        }
        catch
        {
            // The completion continuation has not been registered yet.
            handle.Free();
            throw;
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Creates a stream with a custom headers provider callback.
    /// </summary>
    public static unsafe IntPtr SdkCreateStreamWithHeadersProvider(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        HeadersProviderCallback callback,
        IntPtr userData,
        HeadersProviderFreeCallback freeUserData,
        ref CStreamConfigurationOptions options)
    {
        var result = CResult.Create();
        IntPtr ptr;

        fixed (byte* descPtr = descriptorProto)
        {
            ptr = NativeMethods.SdkCreateStreamWithHeadersProvider(
                sdkPtr,
                tableName,
                descPtr,
                (nuint)descriptorProto.Length,
                callback,
                userData,
                freeUserData,
                ref options,
                ref result);
        }

        if (ptr == IntPtr.Zero)
        {
            var ex = ToException(ref result);
            throw ex ?? new ZerobusException("Failed to create stream with headers provider", isRetryable: false);
        }

        return ptr;
    }

    /// <summary>
    /// Creates a stream with a custom headers provider callback asynchronously.
    /// </summary>
    public static unsafe Task<IntPtr> SdkCreateStreamWithHeadersProviderAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        HeadersProviderCallback headersCallback,
        IntPtr userData,
        HeadersProviderFreeCallback? freeUserData,
        CStreamConfigurationOptions options)
    {
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback completionCallback = (stream, result, _) =>
        {
            ApplyResult(tcs, (CResult*)result, stream);
        };

        var callbackHandle = GCHandle.Alloc(completionCallback);

        var result = CResult.Create();
        bool scheduled;
        try
        {
            fixed (byte* descPtr = descriptorProto)
            {
#if DEBUG
                BeforeAsyncScheduleForTest?.Invoke();
#endif
                scheduled = NativeMethods.SdkCreateStreamWithHeadersProviderAsync(
                    sdkPtr,
                    tableName,
                    descPtr,
                    (nuint)descriptorProto.Length,
                    headersCallback,
                    userData,
                    freeUserData,
                    ref options,
                    completionCallback,
                    IntPtr.Zero,
                    ref result);
            }
        }
        catch (Exception e)
        {
            if (NotEntered(entered: true, e))
                HeadersProviderBridge.NativeFree(userData);
            ScheduleThrew(callbackHandle, "zerobus_sdk_create_stream_with_headers_provider_async", "CreateStreamWithHeadersProviderAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref result)
                     ?? new ZerobusException("Failed to schedule async stream creation with headers provider", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (callbackHandle.IsAllocated)
                    callbackHandle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    private static readonly nuint StreamAuthSize = (nuint)Marshal.SizeOf<CStreamAuth>();

    // Read once: the native size cannot change while the library is loaded.
    private static readonly Lazy<nuint> NativeStreamAuthSize =
        new(() => NativeMethods.FfiStructSize(FfiStructKind.StreamAuth));

#if DEBUG
    // Test hooks for the StreamAuth creates: a throw right before the native
    // call, and a native size that replaces the queried one.
    internal static Action? BeforeStreamAuthCreateCallForTest;
    internal static Action? BeforeDefaultConfigCallForTest;
    internal static Action? AfterStreamAuthCreateEntryForTest;
    internal static nuint? StreamAuthSizeOverrideForTest;

    // Completion handles of the async StreamAuth create not yet freed; tests
    // read it to check that each is freed exactly once.
    internal static int LiveStreamAuthCompletionHandles;
#endif

    /// <summary>
    /// Creates a stream with a <see cref="StreamAuth"/>.
    /// </summary>
    public static unsafe IntPtr SdkCreateStreamWithAuth(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        StreamAuth auth,
        ref CStreamConfigurationOptions options)
    {
        CheckStreamAuthSize();
        CheckPatSupport(auth);
        var result = CResult.Create();
        var nativeAuth = default(CStreamAuth);
        var tableNamePtr = IntPtr.Zero;
        var entered = false;
        IntPtr ptr;
        try
        {
            nativeAuth = ToNativeStreamAuth(auth);
            // Marshaled here, not in the stub, so a failure comes before entry
            // and the bridge handle is freed.
            tableNamePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            fixed (byte* descPtr = descriptorProto)
            {
#if DEBUG
                BeforeStreamAuthCreateCallForTest?.Invoke();
#endif
                // From here the FFI owns nativeAuth.UserData, also on failure.
                entered = true;
#if DEBUG
                AfterStreamAuthCreateEntryForTest?.Invoke();
#endif
                ptr = NativeMethods.SdkCreateStreamWithAuth(
                    sdkPtr,
                    tableNamePtr,
                    descPtr,
                    (nuint)descriptorProto.Length,
                    ref nativeAuth,
                    ref options,
                    ref result);
            }
        }
        catch (Exception e) when (NotEntered(entered, e))
        {
            FreeUserDataBeforeEntry(in nativeAuth);
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tableNamePtr);
            FreeStreamAuthStrings(in nativeAuth);
        }

        if (ptr == IntPtr.Zero)
        {
            var ex = ToException(ref result);
            throw ex ?? new ZerobusException("Failed to create stream with auth", isRetryable: false);
        }

        return ptr;
    }

    /// <summary>
    /// Creates a stream with a <see cref="StreamAuth"/> asynchronously.
    /// </summary>
    public static unsafe Task<IntPtr> SdkCreateStreamWithAuthAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> descriptorProto,
        StreamAuth auth,
        ref CStreamConfigurationOptions options)
    {
        CheckStreamAuthSize();
        CheckPatSupport(auth);
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback completionCallback = (stream, result, _) =>
        {
            ApplyResult(tcs, (CResult*)result, stream);
        };

        var callbackHandle = GCHandle.Alloc(completionCallback);
#if DEBUG
        Interlocked.Increment(ref LiveStreamAuthCompletionHandles);
#endif
        var nativeAuth = default(CStreamAuth);
        var tableNamePtr = IntPtr.Zero;
        var entered = false;
        var result = CResult.Create();
        bool scheduled;
        try
        {
            nativeAuth = ToNativeStreamAuth(auth);
            // Marshaled here, not in the stub, so a failure comes before entry
            // and the bridge handle is freed.
            tableNamePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            fixed (byte* descPtr = descriptorProto)
            {
#if DEBUG
                BeforeStreamAuthCreateCallForTest?.Invoke();
#endif
                // From here the FFI owns nativeAuth.UserData, also on failure.
                entered = true;
#if DEBUG
                AfterStreamAuthCreateEntryForTest?.Invoke();
#endif
                scheduled = NativeMethods.SdkCreateStreamWithAuthAsync(
                        sdkPtr,
                        tableNamePtr,
                        descPtr,
                        (nuint)descriptorProto.Length,
                        ref nativeAuth,
                        ref options,
                        completionCallback,
                        IntPtr.Zero,
                        ref result);
            }
        }
        catch (Exception e) when (NotEntered(entered, e))
        {
            FreeUserDataBeforeEntry(in nativeAuth);
            callbackHandle.Free();
#if DEBUG
            Interlocked.Decrement(ref LiveStreamAuthCompletionHandles);
#endif
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tableNamePtr);
            FreeStreamAuthStrings(in nativeAuth);
        }

        if (!scheduled)
        {
            try
            {
                var ex = ToException(ref result)
                         ?? new ZerobusException("Failed to schedule async stream creation with auth", isRetryable: false);
                tcs.TrySetException(ex);
            }
            catch
            {
                callbackHandle.Free();
#if DEBUG
                Interlocked.Decrement(ref LiveStreamAuthCompletionHandles);
#endif
                throw;
            }
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (callbackHandle.IsAllocated)
                {
                    callbackHandle.Free();
#if DEBUG
                    Interlocked.Decrement(ref LiveStreamAuthCompletionHandles);
#endif
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    // Read once: the native features cannot change while the library is loaded.
    private static readonly Lazy<ulong> NativeFfiFeatures = new(() => NativeMethods.FfiFeatures());

#if DEBUG
    // A feature bit set that replaces the queried one.
    internal static ulong? FfiFeaturesOverrideForTest;
#endif

    // The NuGet native library is always built with pat-auth; a library from
    // another source may not be.
    private static void CheckPatSupport(StreamAuth auth)
    {
        if (auth is not StreamAuth.PersonalAccessTokenAuth)
        {
            return;
        }

#if DEBUG
        var features = FfiFeaturesOverrideForTest ?? NativeFfiFeatures.Value;
#else
        var features = NativeFfiFeatures.Value;
#endif
        if ((features & FfiFeature.PatAuth) == 0)
        {
            throw new ZerobusException(MissingPatFeatureMessage, isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }
    }

    // Before native entry .NET owns user_data: free it with the bridge that made it.
    internal static void FreeUserDataBeforeEntry(in CStreamAuth native)
    {
        switch (native.Kind)
        {
            case CStreamAuthKind.HeadersProvider:
                HeadersProviderBridge.NativeFree(native.UserData);
                break;
            case CStreamAuthKind.Federated:
                IdpTokenBridge.NativeFree(native.UserData);
                break;
        }
    }

    // A library without CStreamAuth, or with a smaller one, cannot read every
    // field this SDK sets. A larger one reads the fields it adds as zero.
    internal static void CheckStreamAuthSize()
    {
#if DEBUG
        var nativeSize = StreamAuthSizeOverrideForTest ?? NativeStreamAuthSize.Value;
#else
        var nativeSize = NativeStreamAuthSize.Value;
#endif
        if (nativeSize < StreamAuthSize)
        {
            var found = nativeSize == 0
                ? "it has no CStreamAuth"
                : $"expected CStreamAuth size of at least {StreamAuthSize}, found {nativeSize}";
            throw new ZerobusException(
                $"The loaded zerobus_ffi native library is incompatible: {found}. Install the native library that matches this SDK version.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }
    }

    // A missing export or library fails at binding, before the native call
    // starts, so the FFI has not taken user_data.
    internal static bool NotEntered(bool entered, Exception e) =>
        !entered || e is EntryPointNotFoundException or DllNotFoundException;

    // Frees its own allocations if it throws. On success the caller frees the
    // strings with FreeStreamAuthStrings and owns UserData until the FFI call.
    // Only the multiplexed create passes mux: true, so its headers provider runs
    // in mux callback scope.
    internal static CStreamAuth ToNativeStreamAuth(StreamAuth auth, bool mux = false)
    {
        var native = new CStreamAuth { StructSize = StreamAuthSize };
        try
        {
            switch (auth)
            {
                case StreamAuth.OAuthCredentials oauth:
                    native.Kind = CStreamAuthKind.OAuth;
                    native.ClientId = Marshal.StringToCoTaskMemUTF8(oauth.ClientId);
                    native.ClientSecret = Marshal.StringToCoTaskMemUTF8(oauth.ClientSecret);
                    break;
                case StreamAuth.HeadersProviderAuth headers:
                    // The handle roots the bridge, and with it both delegates,
                    // until the FFI calls FreeUserData.
                    var bridge = new HeadersProviderBridge(headers.Provider, mux);
                    native.Kind = CStreamAuthKind.HeadersProvider;
                    native.HeadersCallback = Marshal.GetFunctionPointerForDelegate(bridge.Callback);
                    native.FreeUserData = Marshal.GetFunctionPointerForDelegate(bridge.FreeCallback);
                    native.UserData = HeadersProviderBridge.AllocHandle(bridge);
                    break;
                case StreamAuth.PersonalAccessTokenAuth pat:
                    native.Kind = CStreamAuthKind.PersonalAccessToken;
                    native.Token = Marshal.StringToCoTaskMemUTF8(pat.Token);
                    break;
                case StreamAuth.FederatedAuth federated:
                    native.Kind = CStreamAuthKind.Federated;
                    native.IdpTokenCallback = Marshal.GetFunctionPointerForDelegate(IdpTokenBridge.Callback);
                    native.FreeUserData = Marshal.GetFunctionPointerForDelegate(IdpTokenBridge.FreeCallback);
                    if (federated.ClientId is not null)
                    {
                        native.ClientId = Marshal.StringToCoTaskMemUTF8(federated.ClientId);
                    }

                    native.CacheIdentity = Marshal.StringToCoTaskMemUTF8(federated.CacheIdentity);
                    // Last: nothing after it can fail, so the handle is not leaked.
                    native.UserData = IdpTokenBridge.AllocHandle(
                        new IdpTokenBridge(federated.IdpTokenSupplier));
                    break;
                default:
                    throw new ArgumentException($"Unsupported StreamAuth: {auth}", nameof(auth));
            }
        }
        catch
        {
            FreeStreamAuthStrings(in native);
            throw;
        }

        return native;
    }

    internal static void FreeStreamAuthStrings(in CStreamAuth native)
    {
        Marshal.FreeCoTaskMem(native.ClientId);
        Marshal.ZeroFreeCoTaskMemUTF8(native.ClientSecret);
        Marshal.ZeroFreeCoTaskMemUTF8(native.Token);
        Marshal.FreeCoTaskMem(native.CacheIdentity);
    }

    /// <summary>
    /// Recreates a stream from an existing stream asynchronously.
    /// </summary>
    public static Task<IntPtr> SdkRecreateStreamAsync(
        IntPtr sdkPtr,
        IntPtr streamPtr)
    {
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback callbackDelegate = (stream, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result, stream); }
        };

        var handle = GCHandle.Alloc(callbackDelegate);
        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.SdkRecreateStreamAsync(
                sdkPtr,
                streamPtr,
                callbackDelegate,
                IntPtr.Zero,
                ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_sdk_recreate_stream_async", "RecreateStreamAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async stream recreation", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Ingests a single protobuf record and returns the offset.
    /// </summary>
    public static unsafe long StreamIngestProtoRecord(IntPtr streamPtr, ReadOnlySpan<byte> data)
    {
        var result = CResult.Create();
        long offset;

        // An empty record is valid (an all-default proto message encodes to zero bytes), as Go,
        // C++ and the .NET batch path accept. `fixed` yields a null pointer for empty data, which
        // the FFI rejects, so pass a non-null pointer with length 0 for the empty case.
        byte sentinel = 0;
        fixed (byte* dataPtr = data)
        {
            offset = NativeMethods.StreamIngestProtoRecord(
                streamPtr,
                data.IsEmpty ? &sentinel : dataPtr,
                (nuint)data.Length,
                ref result);
        }

        if (offset < 0)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Ingest failed with unknown error", isRetryable: false);
        }

        return offset;
    }

    /// <summary>
    /// Ingests a single protobuf record asynchronously and returns the offset.
    /// </summary>
    public static Task<long> StreamIngestProtoRecordAsync(
        IntPtr streamPtr,
        byte[] data)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        OffsetAsyncCallback callback = (offset, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result, offset); }
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            unsafe
            {
                // An empty record is valid; `fixed` yields a null pointer for it, which the FFI
                // rejects, so pass a non-null pointer with length 0 for the empty case (see the
                // sync StreamIngestProtoRecord). The FFI copies the bytes before it returns.
                byte sentinel = 0;
                fixed (byte* dataPtr = data)
                {
#if DEBUG
                    BeforeAsyncScheduleForTest?.Invoke();
#endif
                    scheduled = NativeMethods.StreamIngestProtoRecordAsync(
                        streamPtr,
                        data.Length == 0 ? &sentinel : dataPtr,
                        (nuint)data.Length,
                        callback,
                        IntPtr.Zero,
                        ref scheduleResult);
                }
            }
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_ingest_proto_record_async", "IngestRecordAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async ingest", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Ingests a single JSON record and returns the offset.
    /// </summary>
    public static long StreamIngestJsonRecord(IntPtr streamPtr, string jsonData)
    {
        var result = CResult.Create();
        var offset = NativeMethods.StreamIngestJsonRecord(streamPtr, jsonData, ref result);

        if (offset < 0)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Ingest failed with unknown error", isRetryable: false);
        }

        return offset;
    }

    /// <summary>
    /// Ingests a single JSON record asynchronously and returns the offset.
    /// </summary>
    public static Task<long> StreamIngestJsonRecordAsync(
        IntPtr streamPtr,
        string jsonData)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        OffsetAsyncCallback callback = (offset, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result, offset); }
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.StreamIngestJsonRecordAsync(
                streamPtr,
                jsonData,
                callback,
                IntPtr.Zero,
                ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_ingest_json_record_async", "IngestRecordAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async ingest", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Ingests a batch of protobuf records and returns the batch offset (or null if empty).
    /// </summary>
    public static unsafe long? StreamIngestProtoRecords(IntPtr streamPtr, byte[][] records)
    {
        if (records.Length == 0)
            return null;

        var result = CResult.Create();
        var numRecords = (nuint)records.Length;

        // Pin all record buffers and collect pointers.
        // Use stackalloc for small batches, heap array for large ones.
        var handles = new GCHandle[records.Length];
        var ptrs = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc IntPtr[records.Length]
            : new IntPtr[records.Length];
        var lens = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc nuint[records.Length]
            : new nuint[records.Length];

        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }

            fixed (IntPtr* pointers = ptrs)
            fixed (nuint* lengths = lens)
            {
                var offset = NativeMethods.StreamIngestProtoRecords(
                    streamPtr,
                    (byte**)pointers,
                    lengths,
                    numRecords,
                    ref result);

                if (offset == -2) return null; // empty batch
                if (offset < 0)
                {
                    ThrowIfFailed(ref result);
                    throw new ZerobusException("Batch ingest failed with unknown error", isRetryable: false);
                }

                return offset;
            }
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }
    }

    /// <summary>
    /// Ingests a batch of protobuf records asynchronously and returns the batch offset (or null if empty).
    /// </summary>
    public static Task<long?> StreamIngestProtoRecordsAsync(
        IntPtr streamPtr,
        byte[][] records)
    {
        if (records.Length == 0)
            return Task.FromResult<long?>(null);

        var tcs = new TaskCompletionSource<long?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var numRecords = (nuint)records.Length;
        var handles = new GCHandle[records.Length];

        var callback = new OffsetAsyncCallback((offset, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result, offset == -2 ? (long?)null : offset); }
        });
        var callbackHandle = default(GCHandle);

        var ptrs = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc IntPtr[records.Length]
            : new IntPtr[records.Length];
        var lens = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc nuint[records.Length]
            : new nuint[records.Length];

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Checked again here: a call deferred behind a pending close runs later.
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }

            callbackHandle = GCHandle.Alloc(callback);
            try
            {
                unsafe
                {
                    fixed (IntPtr* pointers = ptrs)
                    fixed (nuint* lengths = lens)
                    {
#if DEBUG
                        BeforeAsyncScheduleForTest?.Invoke();
#endif
                        scheduled = NativeMethods.StreamIngestProtoRecordsAsync(
                            streamPtr,
                            (byte**)pointers,
                            lengths,
                            numRecords,
                            callback,
                            IntPtr.Zero,
                            ref scheduleResult);
                    }
                }
            }
            catch (Exception e)
            {
                ScheduleThrew(callbackHandle, "zerobus_stream_ingest_proto_records_async", "IngestRecordsAsync", e);
                throw;
            }
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async batch ingest", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (callbackHandle.IsAllocated)
                    callbackHandle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Ingests a batch of JSON records and returns the batch offset (or null if empty).
    /// </summary>
    public static unsafe long? StreamIngestJsonRecords(IntPtr streamPtr, string[] records)
    {
        if (records.Length == 0)
            return null;

        var result = CResult.Create();
        var numRecords = (nuint)records.Length;

        // Encode each string as null-terminated UTF-8 and pin.
        // Use stackalloc for small batches, heap array for large ones.
        var handles = new GCHandle[records.Length];
        var ptrs = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc IntPtr[records.Length]
            : new IntPtr[records.Length];

        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Encode with null terminator
                var record = records[i] ?? throw NullBatchRecord(i);
                var byteCount = Encoding.UTF8.GetByteCount(record);
                var utf8 = new byte[byteCount + 1];
                Encoding.UTF8.GetBytes(record, utf8);
                handles[i] = GCHandle.Alloc(utf8, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
            }

            fixed (IntPtr* pointers = ptrs)
            {
                var offset = NativeMethods.StreamIngestJsonRecords(
                    streamPtr,
                    (byte**)pointers,
                    numRecords,
                    ref result);

                if (offset == -2) return null; // empty batch
                if (offset < 0)
                {
                    ThrowIfFailed(ref result);
                    throw new ZerobusException("Batch ingest failed with unknown error", isRetryable: false);
                }

                return offset;
            }
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }
    }

    /// <summary>
    /// Ingests a batch of JSON records asynchronously and returns the batch offset (or null if empty).
    /// </summary>
    public static Task<long?> StreamIngestJsonRecordsAsync(
        IntPtr streamPtr,
        string[] records)
    {
        if (records.Length == 0)
            return Task.FromResult<long?>(null);

        var tcs = new TaskCompletionSource<long?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var numRecords = (nuint)records.Length;
        var handles = new GCHandle[records.Length];

        var callback = new OffsetAsyncCallback((offset, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result, offset == -2 ? (long?)null : offset); }
        });
        var callbackHandle = default(GCHandle);

        var ptrs = records.Length * IntPtr.Size <= StackAllocThresholdBytes
            ? stackalloc IntPtr[records.Length]
            : new IntPtr[records.Length];

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Checked again here: a call deferred behind a pending close runs later.
                var record = records[i] ?? throw NullBatchRecord(i);
                var byteCount = Encoding.UTF8.GetByteCount(record);
                var utf8 = new byte[byteCount + 1];
                Encoding.UTF8.GetBytes(record, utf8);
                handles[i] = GCHandle.Alloc(utf8, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
            }

            callbackHandle = GCHandle.Alloc(callback);
            try
            {
                unsafe
                {
                    fixed (IntPtr* pointers = ptrs)
                    {
#if DEBUG
                        BeforeAsyncScheduleForTest?.Invoke();
#endif
                        scheduled = NativeMethods.StreamIngestJsonRecordsAsync(
                            streamPtr,
                            (byte**)pointers,
                            numRecords,
                            callback,
                            IntPtr.Zero,
                            ref scheduleResult);
                    }
                }
            }
            catch (Exception e)
            {
                ScheduleThrew(callbackHandle, "zerobus_stream_ingest_json_records_async", "IngestRecordsAsync", e);
                throw;
            }
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async batch ingest", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (callbackHandle.IsAllocated)
                    callbackHandle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    private static ArgumentNullException NullBatchRecord(int index) =>
        new ArgumentNullException("records", $"Batch record at index {index} is null.");

    /// <summary>Throws at the call for the first null record; the async batch marshals check again when they run.</summary>
    internal static void ThrowIfNullRecord<T>(T[] records) where T : class
    {
        for (var i = 0; i < records.Length; i++)
            if (records[i] is null) throw NullBatchRecord(i);
    }

    // --- Avro ingestion (Beta) ---

    private static readonly OffsetAsyncCallback AvroIngestCallback = CompleteAvroIngest;

    private static readonly OffsetAsyncCallback AvroBatchIngestCallback = CompleteAvroBatchIngest;

    private static unsafe void CompleteAvroIngest(long offset, IntPtr result, IntPtr userData)
    {
        var handle = GCHandle.FromIntPtr(userData);
        var completion = (TaskCompletionSource<long>)handle.Target!;
        handle.Free();
        ApplyResult(completion, (CResult*)result, offset);
    }

    private static unsafe void CompleteAvroBatchIngest(long offset, IntPtr result, IntPtr userData)
    {
        var handle = GCHandle.FromIntPtr(userData);
        var completion = (TaskCompletionSource<long?>)handle.Target!;
        handle.Free();
        ApplyResult(completion, (CResult*)result, offset == -2 ? (long?)null : offset);
    }

    /// <summary>
    /// Ingests a single pre-encoded Avro datum and returns the offset (Beta).
    /// </summary>
    public static unsafe long StreamIngestAvroRecord(IntPtr streamPtr, ReadOnlySpan<byte> data)
    {
        var result = CResult.Create();
        long offset;

        // An empty record schema encodes to zero bytes. The FFI requires a non-null
        // pointer even in this case, and `fixed` would supply a null pointer.
        byte sentinel = 0;
        fixed (byte* dataPtr = data)
        {
            offset = NativeMethods.StreamIngestAvroRecord(
                streamPtr,
                data.IsEmpty ? &sentinel : dataPtr,
                (nuint)data.Length,
                ref result);
        }

        if (offset < 0)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Ingest failed with unknown error", isRetryable: false);
        }

        return offset;
    }

    /// <summary>
    /// Ingests a single pre-encoded Avro datum asynchronously and returns the offset (Beta).
    /// </summary>
    public static Task<long> StreamIngestAvroRecordAsync(
        IntPtr streamPtr,
        byte[] data)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        var callbackHandle = GCHandle.Alloc(tcs);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            unsafe
            {
                // Pass a non-null pointer for a zero-byte datum, as in StreamIngestAvroRecord.
                // The FFI copies the bytes before it returns.
                byte sentinel = 0;
                fixed (byte* dataPtr = data)
                {
#if DEBUG
                    BeforeAsyncScheduleForTest?.Invoke();
#endif
                    scheduled = NativeMethods.StreamIngestAvroRecordAsync(
                        streamPtr,
                        data.Length == 0 ? &sentinel : dataPtr,
                        (nuint)data.Length,
                        AvroIngestCallback,
                        GCHandle.ToIntPtr(callbackHandle),
                        ref scheduleResult);
                }
            }
        }
        catch (Exception e)
        {
            ScheduleThrew(callbackHandle, "zerobus_stream_ingest_avro_record_async", "IngestRecordAsync", e);
            throw;
        }

        if (!scheduled)
        {
            // Native rejected the submission and will not invoke the callback.
            callbackHandle.Free();
            var error = ToException(ref scheduleResult)
                        ?? new ZerobusException("Failed to schedule async ingest", isRetryable: false);
            tcs.TrySetException(error);
        }
        return tcs.Task;
    }

    /// <summary>
    /// Ingests a batch of pre-encoded Avro datums and returns the batch offset (or null if empty).
    /// </summary>
    public static unsafe long? StreamIngestAvroRecords(IntPtr streamPtr, byte[][] records)
    {
        if (records.Length == 0)
            return null;

        var result = CResult.Create();
        var numRecords = (nuint)records.Length;

        // Pin all record buffers and collect pointers.
        // Use stackalloc for small batches, heap array for large ones.
        // Compare by length: Length * IntPtr.Size can overflow int.
        var useStack = records.Length <= StackAllocThresholdBytes / IntPtr.Size;
        var handles = new GCHandle[records.Length];
        var ptrs = useStack ? stackalloc IntPtr[records.Length] : new IntPtr[records.Length];
        var lens = useStack ? stackalloc nuint[records.Length] : new nuint[records.Length];

        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Read the slot once: a second read could see a replacement array.
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }

            fixed (IntPtr* pointers = ptrs)
            fixed (nuint* lengths = lens)
            {
                var offset = NativeMethods.StreamIngestAvroRecords(
                    streamPtr,
                    (byte**)pointers,
                    lengths,
                    numRecords,
                    ref result);

                if (offset == -2) return null; // empty batch
                if (offset < 0)
                {
                    ThrowIfFailed(ref result);
                    throw new ZerobusException("Batch ingest failed with unknown error", isRetryable: false);
                }

                return offset;
            }
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }
    }

    /// <summary>
    /// Ingests a batch of pre-encoded Avro datums asynchronously and returns the batch
    /// offset (or null if empty).
    /// </summary>
    public static Task<long?> StreamIngestAvroRecordsAsync(
        IntPtr streamPtr,
        byte[][] records)
    {
        if (records.Length == 0)
            return Task.FromResult<long?>(null);

        var tcs = new TaskCompletionSource<long?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var numRecords = (nuint)records.Length;
        var handles = new GCHandle[records.Length];

        // Compare by length: Length * IntPtr.Size can overflow int.
        var useStack = records.Length <= StackAllocThresholdBytes / IntPtr.Size;
        var ptrs = useStack ? stackalloc IntPtr[records.Length] : new IntPtr[records.Length];
        var lens = useStack ? stackalloc nuint[records.Length] : new nuint[records.Length];
        var callbackHandle = GCHandle.Alloc(tcs);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
            for (var i = 0; i < records.Length; i++)
            {
                // Checked again here: a call deferred behind a pending close runs later.
                // Read the slot once: a second read could see a replacement array.
                var record = records[i] ?? throw NullBatchRecord(i);
                handles[i] = GCHandle.Alloc(record, GCHandleType.Pinned);
                ptrs[i] = handles[i].AddrOfPinnedObject();
                lens[i] = (nuint)record.Length;
            }

            unsafe
            {
                fixed (IntPtr* pointers = ptrs)
                fixed (nuint* lengths = lens)
                {
#if DEBUG
                    BeforeAsyncScheduleForTest?.Invoke();
#endif
                    scheduled = NativeMethods.StreamIngestAvroRecordsAsync(
                        streamPtr,
                        (byte**)pointers,
                        lengths,
                        numRecords,
                        AvroBatchIngestCallback,
                        GCHandle.ToIntPtr(callbackHandle),
                        ref scheduleResult);
                }
            }
        }
        catch (Exception e)
        {
            ScheduleThrew(callbackHandle, "zerobus_stream_ingest_avro_records_async", "IngestRecordsAsync", e);
            throw;
        }
        finally
        {
            for (var i = 0; i < handles.Length; i++)
            {
                if (handles[i].IsAllocated)
                    handles[i].Free();
            }
        }

        if (!scheduled)
        {
            // Native rejected the submission and will not invoke the callback.
            callbackHandle.Free();
            var error = ToException(ref scheduleResult)
                        ?? new ZerobusException("Failed to schedule async batch ingest", isRetryable: false);
            tcs.TrySetException(error);
        }
        return tcs.Task;
    }

    /// <summary>
    /// Waits for a specific offset to be acknowledged.
    /// </summary>
    public static void StreamWaitForOffset(IntPtr streamPtr, long offset)
    {
        var result = CResult.Create();
        var success = NativeMethods.StreamWaitForOffset(streamPtr, offset, ref result);

        if (!success)
            ThrowIfFailed(ref result);
    }

    /// <summary>
    /// Waits for a specific offset to be acknowledged asynchronously.
    /// </summary>
    public static Task StreamWaitForOffsetAsync(
        IntPtr streamPtr,
        long offset)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        BoolAsyncCallback callback = (_, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result); }
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.StreamWaitForOffsetAsync(
                streamPtr,
                offset,
                callback,
                IntPtr.Zero,
                ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_wait_for_offset_async", "WaitForOffsetAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async wait_for_offset", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Flushes all pending records.
    /// </summary>
    public static void StreamFlush(IntPtr streamPtr)
    {
        var result = CResult.Create();
        var success = NativeMethods.StreamFlush(streamPtr, ref result);

        if (!success)
            ThrowIfFailed(ref result);
    }

    /// <summary>
    /// Flushes all pending records asynchronously.
    /// </summary>
    public static Task StreamFlushAsync(IntPtr streamPtr)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        BoolAsyncCallback callback = (_, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result); }
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.StreamFlushAsync(
                streamPtr,
                callback,
                IntPtr.Zero,
                ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_flush_async", "FlushAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async flush", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    private static readonly nuint StreamStatsSize = (nuint)Marshal.SizeOf<CStreamStats>();

    /// <summary>
    /// Reads a snapshot of the stream counters. Frees the native error message.
    /// </summary>
    public static StreamStats StreamGetStats(IntPtr streamPtr)
    {
        var result = CResult.Create();
        var native = new CStreamStats { StructSize = StreamStatsSize };
        bool success;
        try
        {
            success = NativeMethods.StreamGetStats(streamPtr, ref native, ref result);
        }
        catch (EntryPointNotFoundException ex)
        {
            throw NativeMethods.RequiresNewerFfi("zerobus_stream_get_stats", "GetStats", ex);
        }
        if (!success)
            ThrowIfFailed(ref result);

        return ToStreamStats(ref native);
    }

    // Frees LastErrorMessage and clears it, so the struct holds no native memory after the call.
    internal static StreamStats ToStreamStats(ref CStreamStats native)
    {
        string? message = null;
        if (native.LastErrorMessage != IntPtr.Zero)
        {
            try
            {
                message = Marshal.PtrToStringUTF8(native.LastErrorMessage);
            }
            finally
            {
                NativeMethods.FreeErrorMessage(native.LastErrorMessage);
                native.LastErrorMessage = IntPtr.Zero;
            }
        }

        LastStreamError? lastError = null;
        if (native.HasLastError)
        {
            lastError = new LastStreamError(
                message ?? string.Empty,
                native.LastErrorRetryable,
                DateTimeOffset.FromUnixTimeMilliseconds(Math.Min(native.LastErrorTimestampMs, (long)MaxUnixTimeMs)),
                ToErrorCode(native.LastErrorCode),
                native.LastErrorGrpcCode < 0 ? null : native.LastErrorGrpcCode);
        }

        return new StreamStats(
            native.RecordsInFlight,
            native.HasLastAckedOffset ? native.LastAckedOffset : null,
            native.Reconnects,
            lastError);
    }

    /// <summary>
    /// Retrieves all unacknowledged records from a closed/failed stream.
    /// </summary>
    public static ReadOnlyMemory<byte>[] StreamGetUnackedRecords(IntPtr streamPtr)
    {
        var result = CResult.Create();
        var cArray = NativeMethods.StreamGetUnackedRecords(streamPtr, ref result);

        if (cArray.Records == IntPtr.Zero)
        {
            if ((int)cArray.Len == 0)
            {
                var ex = ToException(ref result);
                if (ex is not null) throw ex;
                return [];
            }

            ThrowIfFailed(ref result);
            return [];
        }

        if ((int)cArray.Len == 0)
            return [];

        try
        {
            var records = new ReadOnlyMemory<byte>[(int)cArray.Len];
            var recordSize = Marshal.SizeOf<CRecord>();

            for (var i = 0; i < (int)cArray.Len; i++)
            {
                var cRecord = Marshal.PtrToStructure<CRecord>(cArray.Records + (nint)i * recordSize);
                var data = new byte[(int)cRecord.DataLen];
                Marshal.Copy(cRecord.Data, data, 0, data.Length);

                records[i] = data;
            }

            return records;
        }
        finally
        {
            NativeMethods.FreeRecordArray(cArray);
        }
    }

    /// <summary>
    /// Retrieves all unacknowledged records from a closed/failed stream asynchronously.
    /// </summary>
    public static Task<ReadOnlyMemory<byte>[]> StreamGetUnackedRecordsAsync(
        IntPtr streamPtr)
    {
        var tcs = new TaskCompletionSource<ReadOnlyMemory<byte>[]>(TaskCreationOptions.RunContinuationsAsynchronously);

        RecordArrayAsyncCallback callback = (records, result, _) =>
        {
            unsafe
            {
                var cResult = (CResult*)result;
                if (!cResult->Success)
                {
                    tcs.TrySetException(ToException(cResult));
                    return;
                }
            }

            tcs.TrySetResult(ConvertRecordArrayAndFree(records));
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.StreamGetUnackedRecordsAsync(
                streamPtr,
                callback,
                IntPtr.Zero,
                ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_get_unacked_records_async", "GetUnackedRecordsAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async get_unacked_records", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

#if DEBUG
    internal static Func<IntPtr, CResult>? StreamCloseForTest;
    internal static Func<IntPtr, CResult>? StreamCloseAsyncForTest;
    internal static Func<IntPtr, bool>? StreamIsClosedForTest;
    internal static Action<IntPtr>? StreamFreeForTest;
#endif

    internal static bool StreamIsClosed(IntPtr stream)
    {
#if DEBUG
        if (StreamIsClosedForTest is { } test) return test(stream);
#endif
        return NativeMethods.StreamIsClosed(stream);
    }

    internal static void StreamFree(IntPtr stream)
    {
#if DEBUG
        if (StreamFreeForTest is { } test) { test(stream); return; }
#endif
        NativeMethods.StreamFree(stream);
    }

    /// <summary>
    /// Closes the stream gracefully.
    /// </summary>
    public static void StreamClose(IntPtr streamPtr)
    {
        var result = CResult.Create();
        bool success;
#if DEBUG
        if (StreamCloseForTest is { } test) { result = test(streamPtr); success = result.Success; }
        else
#endif
            success = NativeMethods.StreamClose(streamPtr, ref result);

        if (!success)
            ThrowIfFailed(ref result);
    }

    /// <summary>
    /// Closes the stream gracefully asynchronously.
    /// </summary>
    public static Task StreamCloseAsync(IntPtr streamPtr)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        BoolAsyncCallback callback = (_, result, _) =>
        {
            unsafe { ApplyResult(tcs, (CResult*)result); }
        };

        var handle = GCHandle.Alloc(callback);

        var scheduleResult = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
            if (StreamCloseAsyncForTest is { } test)
            {
                var result = test(streamPtr);
                // This callback runs before CloseAsync returns; it does not test a suspended await.
                unsafe { callback(result.Success, (IntPtr)(&result), IntPtr.Zero); }
                scheduled = true;
            }
            else
#endif
                scheduled = NativeMethods.StreamCloseAsync(streamPtr, callback, IntPtr.Zero, ref scheduleResult);
        }
        catch (Exception e)
        {
            ScheduleThrew(handle, "zerobus_stream_close_async", "CloseAsync", e);
            throw;
        }

        if (!scheduled)
        {
            var ex = ToException(ref scheduleResult)
                     ?? new ZerobusException("Failed to schedule async close", isRetryable: false);
            tcs.TrySetException(ex);
        }

        _ = tcs.Task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return tcs.Task;
    }

    /// <summary>
    /// Returns the native default stream options.
    /// </summary>
    public static CStreamConfigurationOptions DefaultConfig()
    {
#if DEBUG
        BeforeDefaultConfigCallForTest?.Invoke();
#endif
        var config = new CStreamConfigurationOptions
        {
            StructSize = (nuint)Marshal.SizeOf<CStreamConfigurationOptions>(),
        };
        if (!NativeMethods.GetDefaultConfig(ref config))
            throw new ZerobusException(
                $"zerobus_get_default_config rejected struct_size {config.StructSize}. Install the native library that matches this SDK version.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        return config;
    }

    /// <summary>
    /// Converts managed <see cref="StreamConfigurationOptions"/> to the native struct,
    /// applying defaults for unset values.
    /// </summary>
    public static CStreamConfigurationOptions ConvertConfig(StreamConfigurationOptions? options)
    {
        if (options is null)
            return DefaultConfig();

        var config = DefaultConfig();

        config.MaxInflightRequests = options.MaxInflightRequests ?? config.MaxInflightRequests;
        config.Recovery = options.Recovery;
        config.RecoveryTimeoutMs = ToMilliseconds(options.RecoveryTimeout) ?? config.RecoveryTimeoutMs;
        config.RecoveryBackoffMs = ToMilliseconds(options.RecoveryBackoff) ?? config.RecoveryBackoffMs;
        config.RecoveryRetries = options.RecoveryRetries ?? config.RecoveryRetries;
        config.HasCreateRetries = options.CreateRetries.HasValue;
        config.CreateRetries = options.CreateRetries.GetValueOrDefault();
        config.ServerLackOfAckTimeoutMs = ToMilliseconds(options.ServerLackOfAckTimeout) ?? config.ServerLackOfAckTimeoutMs;
        config.FlushTimeoutMs = ToMilliseconds(options.FlushTimeout) ?? config.FlushTimeoutMs;
#pragma warning disable ZEROBUS0001 // Preserve the record type for legacy untyped creates.
        if (options.RecordType != RecordType.Unspecified)
            config.RecordType = ToNativeRecordType(options.RecordType);
#pragma warning restore ZEROBUS0001

        if (options.StreamPausedMaxWaitTime.HasValue)
        {
            config.StreamPausedMaxWaitTimeMs = ToMilliseconds(options.StreamPausedMaxWaitTime)!.Value;
            config.HasStreamPausedMaxWaitTimeMs = true;
        }

        // Null keeps the native default (5 s, has flag set). The core treats an unset flag as
        // "wait forever", so an infinite timeout clears the flag instead of setting a value.
        if (options.CallbackMaxWaitTime is { } callbackWait)
        {
            if (callbackWait == Timeout.InfiniteTimeSpan)
            {
                config.HasCallbackMaxWaitTimeMs = false;
            }
            else
            {
                config.CallbackMaxWaitTimeMs = ToMilliseconds(callbackWait)!.Value;
                config.HasCallbackMaxWaitTimeMs = true;
            }
        }

        return config;
    }

    internal static ulong? ToMilliseconds(TimeSpan? value) => value.HasValue
        ? checked((ulong)(value.Value.Ticks / TimeSpan.TicksPerMillisecond))
        : null;

    /// <summary>
    /// Maps a <see cref="RecordType"/> to the FFI's <c>record_type</c> code. Each member
    /// is mapped by name rather than by casting, so a numbering mismatch cannot send a
    /// record through the wrong ingest path. The values match the wire schema, where
    /// <c>3</c> is reserved and Avro is <c>4</c>.
    /// </summary>
    private static int ToNativeRecordType(RecordType recordType) => recordType switch
    {
        RecordType.Proto => 1,  // CRecordType::Proto
        RecordType.Json => 2,   // CRecordType::Json
        RecordType.Avro => 4,   // CRecordType::Avro
        // Unknown values pass through unchanged; the FFI rejects them with a
        // non-retryable "Unknown record_type" error.
        _ => (int)recordType,
    };

    /// <summary>
    /// Allocates a new native SDK builder. Must be terminated with
    /// <see cref="SdkBuilderBuild"/> or <see cref="NativeMethods.SdkBuilderFree"/>.
    /// </summary>
    public static IntPtr SdkBuilderNew()
    {
        NativeMethods.EnsureFfiAbi();
        var ptr = NativeMethods.SdkBuilderNew();
        if (ptr == IntPtr.Zero)
            throw new ZerobusException("Failed to allocate SDK builder", isRetryable: false);
        return ptr;
    }

    /// <summary>
    /// Consumes the builder and returns a native SDK pointer.
    /// The builder pointer must not be used after this call.
    /// </summary>
    public static IntPtr SdkBuilderBuild(IntPtr builder)
    {
        var result = CResult.Create();
        var ptr = NativeMethods.SdkBuilderBuild(builder, ref result);

        if (ptr == IntPtr.Zero)
        {
            var ex = ToException(ref result);
            throw ex ?? new ZerobusException("Failed to build SDK", isRetryable: false);
        }

        return ptr;
    }

    public static OAuthToken GetToken(
        string workspaceUrl,
        string tableName,
        string clientId,
        string clientSecret,
        string workspaceId)
    {
        NativeMethods.EnsureFfiAbi();
        var token = new CZerobusToken();
        var result = CResult.Create();
        var success = NativeMethods.GetToken(
            workspaceUrl,
            tableName,
            clientId,
            clientSecret,
            workspaceId,
            ref token,
            ref result);

        try
        {
            if (!success)
            {
                var ex = ToException(ref result);
                throw ex ?? new ZerobusException("Failed to get token", isRetryable: false);
            }

            var accessToken = Marshal.PtrToStringUTF8(token.AccessToken) ?? string.Empty;
            DateTimeOffset? expiresAt = token.ExpiresAtUnixMs == 0
                ? null
                : DateTimeOffset.FromUnixTimeMilliseconds((long)Math.Min(token.ExpiresAtUnixMs, MaxUnixTimeMs));

            return new OAuthToken(accessToken, expiresAt);
        }
        finally
        {
            NativeMethods.FreeToken(ref token);
        }
    }
}
