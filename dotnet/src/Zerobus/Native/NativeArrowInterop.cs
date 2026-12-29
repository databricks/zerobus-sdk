// Managed wrappers for the Arrow Flight entry points. Follows NativeInterop: native errors
// become ZerobusException, async callbacks complete a TaskCompletionSource, and the GCHandle
// that keeps a callback alive is freed when its task completes. IPC bytes and C Data structs cross the boundary.

using System.Runtime.InteropServices;
using Apache.Arrow.C;

namespace Databricks.Zerobus.Native;

internal static class NativeArrowInterop
{
    private static readonly nuint OptionsSize = (nuint)Marshal.SizeOf<CArrowStreamConfigurationOptions>();

    // Read once: the native struct size cannot change while the library is loaded.
    private static readonly Lazy<nuint> NativeOptionsSize =
        new(() => NativeMethods.FfiStructSize(FfiStructKind.ArrowStreamConfigurationOptions));

    // Reject a missing or smaller native options struct.
    internal static CArrowStreamConfigurationOptions DefaultConfig()
    {
        var nativeSize = NativeOptionsSize.Value;
        if (nativeSize < OptionsSize)
        {
            var found = nativeSize == 0
                ? "it has no CArrowStreamConfigurationOptions"
                : $"expected CArrowStreamConfigurationOptions size of at least {OptionsSize}, found {nativeSize}";
            throw new ZerobusException(
                $"The loaded zerobus_ffi native library is incompatible: {found}. Install the native library that matches this SDK version.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        }

        var config = new CArrowStreamConfigurationOptions { StructSize = OptionsSize };
        if (!NativeMethods.ArrowGetDefaultConfig(ref config))
            throw new ZerobusException(
                $"zerobus_arrow_get_default_config rejected struct_size {OptionsSize}. Install the native library that matches this SDK version.",
                isRetryable: false, ZerobusErrorCode.InvalidArgument, null);
        return config;
    }

    // A null field keeps the native default.
    internal static CArrowStreamConfigurationOptions ConvertConfig(ArrowStreamConfigurationOptions? options)
    {
        var config = DefaultConfig();
        if (options is null)
            return config;

        config.MaxInflightBatches = options.MaxInflightBatches ?? config.MaxInflightBatches;
        config.Recovery = options.Recovery ?? config.Recovery;
        config.RecoveryTimeoutMs = NativeInterop.ToMilliseconds(options.RecoveryTimeout) ?? config.RecoveryTimeoutMs;
        config.RecoveryBackoffMs = NativeInterop.ToMilliseconds(options.RecoveryBackoff) ?? config.RecoveryBackoffMs;
        config.RecoveryRetries = options.RecoveryRetries ?? config.RecoveryRetries;
        config.ServerLackOfAckTimeoutMs = NativeInterop.ToMilliseconds(options.ServerLackOfAckTimeout) ?? config.ServerLackOfAckTimeoutMs;
        config.FlushTimeoutMs = NativeInterop.ToMilliseconds(options.FlushTimeout) ?? config.FlushTimeoutMs;
        config.ConnectionTimeoutMs = NativeInterop.ToMilliseconds(options.ConnectionTimeout) ?? config.ConnectionTimeoutMs;
        config.IpcCompression = options.IpcCompression is { } compression
            ? ToNativeCompression(compression)
            : config.IpcCompression;
        config.DictionaryHandling = options.DictionaryHandling is { } dictionary
            ? ToNativeDictionaryHandling(dictionary)
            : config.DictionaryHandling;

        if (options.StreamPausedMaxWaitTime is { } paused)
        {
            config.StreamPausedMaxWaitTimeMs = NativeInterop.ToMilliseconds(paused)!.Value;
            config.HasStreamPausedMaxWaitTimeMs = true;
        }

        if (options.CreateRetries is { } createRetries)
        {
            config.CreateRetries = createRetries;
            config.HasCreateRetries = true;
        }

        return config;
    }

    // Registers the stats callback only for a recorder, so a stream without one keeps null fields.
    internal static unsafe void AttachStats(ref CArrowStreamConfigurationOptions config, StreamStatRecorder? stats)
    {
        if (stats is null)
            return;
        config.StatsCallback = (IntPtr)NativeStreamStatBridge.NativeCallback;
        config.StatsUserData = stats.UserData;
    }

    internal static int ToNativeCompression(ArrowIpcCompression compression) => compression switch
    {
        ArrowIpcCompression.None => FfiArrowCompression.None,
        ArrowIpcCompression.Lz4Frame => FfiArrowCompression.Lz4Frame,
        ArrowIpcCompression.Zstd => FfiArrowCompression.Zstd,
        _ => throw new ArgumentOutOfRangeException(nameof(compression), compression, "Unknown IPC compression."),
    };

    internal static int ToNativeDictionaryHandling(ArrowDictionaryHandling handling) => handling switch
    {
        ArrowDictionaryHandling.Hydrate => FfiArrowDictionaryHandling.Hydrate,
        ArrowDictionaryHandling.Resend => FfiArrowDictionaryHandling.Resend,
        ArrowDictionaryHandling.Delta => FfiArrowDictionaryHandling.Delta,
        _ => throw new ArgumentOutOfRangeException(nameof(handling), handling, "Unknown dictionary handling."),
    };

#if DEBUG
    // Runs inside each async operation's scheduling try, just before the P/Invoke.
    internal static Action? BeforeAsyncScheduleForTest;
    internal unsafe delegate long CDataIngestForTest(IntPtr stream, CArrowArray* array, CArrowSchema* schema, ref CResult result);
    internal static CDataIngestForTest? IngestCDataForTest;
    // Runs on the async C Data path before BeforeAsyncScheduleForTest, with the export to schedule.
    internal static Action<ArrowCDataExport>? BeforeCDataAsyncScheduleForTest;
#endif

    // feature is the .NET method that needs the export, so the caller sees the method it called.
    private static ZerobusException RequiresNewerFfi(string export, string feature, EntryPointNotFoundException exception) =>
        NativeMethods.RequiresNewerFfi(export, feature, exception);

    internal static unsafe IntPtr CreateStreamWithAuth(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> schemaIpc,
        StreamAuth auth,
        ref CArrowStreamConfigurationOptions options)
    {
        NativeInterop.CheckStreamAuthSize();
        var result = CResult.Create();
        var nativeAuth = default(CStreamAuth);
        var tableNamePtr = IntPtr.Zero;
        var entered = false;
        IntPtr ptr;
        try
        {
            nativeAuth = NativeInterop.ToNativeStreamAuth(auth);
            tableNamePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            fixed (byte* schemaPtr = schemaIpc)
            {
                // From here the FFI owns nativeAuth.UserData, also on failure.
                entered = true;
#if DEBUG
                NativeInterop.AfterStreamAuthCreateEntryForTest?.Invoke();
#endif
                ptr = NativeMethods.SdkCreateArrowStreamWithAuth(
                    sdkPtr,
                    tableNamePtr,
                    schemaPtr,
                    (nuint)schemaIpc.Length,
                    ref nativeAuth,
                    ref options,
                    ref result);
            }
        }
        catch (Exception e) when (NativeInterop.NotEntered(entered, e))
        {
            NativeInterop.FreeUserDataBeforeEntry(in nativeAuth);
            if (e is EntryPointNotFoundException missing)
                throw RequiresNewerFfi("zerobus_sdk_create_arrow_stream_with_auth", "CreateArrowStream", missing);
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tableNamePtr);
            NativeInterop.FreeStreamAuthStrings(in nativeAuth);
        }

        if (ptr == IntPtr.Zero)
        {
            var ex = NativeInterop.ToException(ref result);
            throw ex ?? new ZerobusException("Failed to create Arrow stream with auth", isRetryable: false);
        }

        return ptr;
    }

    // Copies unacknowledged C Data batches into SDK-owned buffers; IPC batches replay as they are.
    internal static IntPtr RecreateStream(IntPtr sdk, IntPtr source)
    {
        var result = CResult.Create();
        IntPtr ptr;
        try { ptr = NativeMethods.SdkRecreateArrowStreamWithCopy(sdk, source, ref result); }
        catch (EntryPointNotFoundException ex)
        {
            throw RequiresNewerFfi("zerobus_sdk_recreate_arrow_stream_with_copy", "RecreateStream", ex);
        }
        if (ptr == IntPtr.Zero)
            throw NativeInterop.ToException(ref result)
                ?? new ZerobusException("Failed to recreate Arrow stream", isRetryable: false);
        return ptr;
    }

    internal static unsafe Task<IntPtr> RecreateStreamAsync(IntPtr sdk, IntPtr source)
    {
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        CreateStreamAsyncCallback callback = (created, callResult, _) =>
        {
            try
            {
                var result = (CResult*)callResult;
                if (result->Success && created != IntPtr.Zero)
                {
                    if (tcs.TrySetResult(created)) created = IntPtr.Zero;
                }
                else if (result->Success)
                    tcs.TrySetException(new ZerobusException("Recreate returned a null Arrow stream", isRetryable: false));
                else
                    tcs.TrySetException(NativeInterop.ToException(result)
                        ?? new ZerobusException("Failed to recreate Arrow stream", isRetryable: false));
            }
            catch (Exception ex)
            {
                // Never let a managed exception unwind through the native callback.
                tcs.TrySetException(ex);
            }
            finally
            {
                try { if (created != IntPtr.Zero) FreeStream(created); }
                catch (Exception ex) { tcs.TrySetException(ex); }
            }
        };
        var handle = GCHandle.Alloc(callback);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.SdkRecreateArrowStreamWithCopyAsync(sdk, source, callback, IntPtr.Zero, ref result);
        }
        catch (Exception ex)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_sdk_recreate_arrow_stream_with_copy_async", "RecreateStreamAsync", ex);
            throw;
        }
        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async Arrow stream recreation");
    }

    // The caller owns the returned stream handle.
    internal static unsafe Task<IntPtr> CreateStreamWithAuthAsync(
        IntPtr sdkPtr,
        string tableName,
        ReadOnlySpan<byte> schemaIpc,
        StreamAuth auth,
        ref CArrowStreamConfigurationOptions options)
    {
        NativeInterop.CheckStreamAuthSize();
        var tcs = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);

        CreateStreamAsyncCallback callback = (created, callResult, _) => Resolve(tcs, callResult, created);
        var handle = GCHandle.Alloc(callback);

        var nativeAuth = default(CStreamAuth);
        var tableNamePtr = IntPtr.Zero;
        var entered = false;
        var result = CResult.Create();
        bool scheduled;
        try
        {
            nativeAuth = NativeInterop.ToNativeStreamAuth(auth);
            tableNamePtr = Marshal.StringToCoTaskMemUTF8(tableName);
            fixed (byte* schemaPtr = schemaIpc)
            {
                entered = true;
#if DEBUG
                NativeInterop.AfterStreamAuthCreateEntryForTest?.Invoke();
#endif
                scheduled = NativeMethods.SdkCreateArrowStreamWithAuthAsync(
                    sdkPtr,
                    tableNamePtr,
                    schemaPtr,
                    (nuint)schemaIpc.Length,
                    ref nativeAuth,
                    ref options,
                    callback,
                    IntPtr.Zero,
                    ref result);
            }
        }
        catch (Exception e) when (NativeInterop.NotEntered(entered, e))
        {
            NativeInterop.FreeUserDataBeforeEntry(in nativeAuth);
            handle.Free();
            if (e is EntryPointNotFoundException missing)
                throw RequiresNewerFfi("zerobus_sdk_create_arrow_stream_with_auth_async", "CreateArrowStreamAsync", missing);
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(tableNamePtr);
            NativeInterop.FreeStreamAuthStrings(in nativeAuth);
        }

        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async Arrow stream creation with auth");
    }

    internal static unsafe long IngestBatch(IntPtr stream, ReadOnlySpan<byte> ipc)
    {
        var result = CResult.Create();
        byte sentinel = 0;
        long offset;
        fixed (byte* ipcPtr = ipc)
        {
            // An empty span has a null pointer; pass a non-null one so the FFI reports the empty input.
            offset = NativeMethods.ArrowStreamIngestBatch(
                stream,
                ipc.IsEmpty ? &sentinel : ipcPtr,
                (nuint)ipc.Length,
                ref result);
        }

        if (offset < 0)
        {
            NativeInterop.ThrowIfFailed(ref result);
            throw new ZerobusException("Ingest failed with unknown error", isRetryable: false);
        }

        return offset;
    }

    internal static unsafe Task<long> IngestBatchAsync(IntPtr stream, ReadOnlyMemory<byte> ipc, string feature)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        OffsetAsyncCallback callback = (offset, callResult, _) => Resolve(tcs, callResult, offset);
        var handle = GCHandle.Alloc(callback);

        byte sentinel = 0;
        var result = CResult.Create();
        bool scheduled;
        try
        {
            // The FFI decodes before it returns. A pin does not root a MemoryManager, so keep it alive.
            fixed (byte* ipcPtr = ipc.Span)
            {
#if DEBUG
                BeforeAsyncScheduleForTest?.Invoke();
#endif
                scheduled = NativeMethods.ArrowStreamIngestBatchAsync(
                    stream, ipc.IsEmpty ? &sentinel : ipcPtr, (nuint)ipc.Length, callback, IntPtr.Zero, ref result);
            }
            MemoryMarshal.TryGetMemoryManager(ipc, out System.Buffers.MemoryManager<byte>? manager);
            GC.KeepAlive(manager);
        }
        catch (Exception e)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_ingest_batch_async", feature, e);
            throw;
        }

        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async ingest");
    }

    internal static unsafe long IngestCDataBatch(IntPtr stream, ArrowCDataExport export)
    {
        try
        {
            var result = CResult.Create();
            long offset;
            try
            {
#if DEBUG
                offset = IngestCDataForTest is { } test
                    ? test(stream, export.Array, export.Schema, ref result)
                    : NativeMethods.ArrowStreamIngestCData(stream, export.Array, export.Schema, ref result);
#else
                offset = NativeMethods.ArrowStreamIngestCData(stream, export.Array, export.Schema, ref result);
#endif
            }
            catch (EntryPointNotFoundException missing)
            {
                throw RequiresNewerFfi("zerobus_arrow_stream_ingest_c_data", "IngestCDataBatch", missing);
            }

            if (offset < 0)
            {
                NativeInterop.ThrowIfFailed(ref result);
                throw new ZerobusException("Arrow C Data ingest failed with unknown error", isRetryable: false);
            }

            return offset;
        }
        finally { export.Dispose(); }
    }

    internal static unsafe Task<long> IngestCDataBatchAsync(IntPtr stream, ArrowCDataExport export, string feature)
    {
        try
        {
            var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            OffsetAsyncCallback callback = (offset, callResult, _) => Resolve(tcs, callResult, offset);
            var handle = GCHandle.Alloc(callback);
            var result = CResult.Create();
            bool scheduled;
            try
            {
#if DEBUG
                BeforeCDataAsyncScheduleForTest?.Invoke(export);
                BeforeAsyncScheduleForTest?.Invoke();
#endif
                scheduled = NativeMethods.ArrowStreamIngestCDataAsync(
                    stream, export.Array, export.Schema, callback, IntPtr.Zero, ref result);
            }
            catch (Exception e)
            {
                NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_ingest_c_data_async", feature, e);
                throw;
            }

            return Track(tcs, handle, scheduled, ref result, "Failed to schedule async C Data ingest");
        }
        finally { export.Dispose(); }
    }

    internal static void WaitForOffset(IntPtr stream, long offset)
    {
        var result = CResult.Create();
        if (!NativeMethods.ArrowStreamWaitForOffset(stream, offset, ref result))
            NativeInterop.ThrowIfFailed(ref result);
    }

    internal static Task WaitForOffsetAsync(IntPtr stream, long offset)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        BoolAsyncCallback callback = (value, callResult, _) => Resolve(tcs, callResult, value);
        var handle = GCHandle.Alloc(callback);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.ArrowStreamWaitForOffsetAsync(stream, offset, callback, IntPtr.Zero, ref result);
        }
        catch (Exception e)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_wait_for_offset_async", "WaitForOffsetAsync", e);
            throw;
        }
        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async wait_for_offset");
    }

    internal static void Flush(IntPtr stream)
    {
        var result = CResult.Create();
        if (!NativeMethods.ArrowStreamFlush(stream, ref result))
            NativeInterop.ThrowIfFailed(ref result);
    }

    internal static Task FlushAsync(IntPtr stream)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        BoolAsyncCallback callback = (value, callResult, _) => Resolve(tcs, callResult, value);
        var handle = GCHandle.Alloc(callback);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.ArrowStreamFlushAsync(stream, callback, IntPtr.Zero, ref result);
        }
        catch (Exception e)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_flush_async", "FlushAsync", e);
            throw;
        }
        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async flush");
    }

#if DEBUG
    internal static Func<IntPtr, CResult>? CloseForTest;
    internal static Func<IntPtr, CResult>? CloseAsyncForTest;
    internal static Func<IntPtr, bool>? IsClosedForTest;
    internal static Action<IntPtr>? FreeStreamForTest;
#endif

    internal static void Close(IntPtr stream)
    {
        var result = CResult.Create();
        bool success;
#if DEBUG
        if (CloseForTest is { } test) { result = test(stream); success = result.Success; }
        else
#endif
            success = NativeMethods.ArrowStreamClose(stream, ref result);
        if (!success) NativeInterop.ThrowIfFailed(ref result);
    }

    internal static Task CloseAsync(IntPtr stream)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        BoolAsyncCallback callback = (value, callResult, _) => Resolve(tcs, callResult, value);
        var handle = GCHandle.Alloc(callback);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
            if (CloseAsyncForTest is { } test)
            {
                var testResult = test(stream);
                // This callback runs before CloseAsync returns; it does not test a suspended await.
                unsafe { callback(testResult.Success, (IntPtr)(&testResult), IntPtr.Zero); }
                scheduled = true;
            }
            else
#endif
                scheduled = NativeMethods.ArrowStreamCloseAsync(stream, callback, IntPtr.Zero, ref result);
        }
        catch (Exception e)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_close_async", "CloseAsync", e);
            throw;
        }
        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async close");
    }

    internal static byte[][] GetUnackedBatches(IntPtr stream)
    {
        var result = CResult.Create();
        var batches = CopyAndFree(NativeMethods.ArrowStreamGetUnackedBatches(stream, ref result));
        NativeInterop.ThrowIfFailed(ref result);
        return batches;
    }

    internal static Task<byte[][]> GetUnackedBatchesAsync(IntPtr stream, string feature)
    {
        var tcs = new TaskCompletionSource<byte[][]>(TaskCreationOptions.RunContinuationsAsynchronously);
        ArrowBatchArrayAsyncCallback callback = (batches, callResult, _) =>
        {
            // Copy and free on every path; an exception faults the task, not native code.
            try { Resolve(tcs, callResult, CopyAndFree(batches)); }
            catch (Exception e) { tcs.TrySetException(e); }
        };
        var handle = GCHandle.Alloc(callback);
        var result = CResult.Create();
        bool scheduled;
        try
        {
#if DEBUG
            BeforeAsyncScheduleForTest?.Invoke();
#endif
            scheduled = NativeMethods.ArrowStreamGetUnackedBatchesAsync(stream, callback, IntPtr.Zero, ref result);
        }
        catch (Exception e)
        {
            NativeInterop.ScheduleThrew(handle, "zerobus_arrow_stream_get_unacked_batches_async", feature, e);
            throw;
        }
        return Track(tcs, handle, scheduled, ref result, "Failed to schedule async get_unacked_batches");
    }

    internal static bool IsClosed(IntPtr stream)
    {
#if DEBUG
        if (IsClosedForTest is { } test) return test(stream);
#endif
        return NativeMethods.ArrowStreamIsClosed(stream);
    }

#if DEBUG
    // Runs inside the GetStats try, just before the P/Invoke.
    internal static Action? BeforeGetStatsForTest;
#endif

    private static readonly nuint StreamStatsSize = (nuint)Marshal.SizeOf<CStreamStats>();

    // Reads a snapshot of the Arrow stream counters. Frees the native error message.
    internal static StreamStats GetStats(IntPtr stream)
    {
        var result = CResult.Create();
        var native = new CStreamStats { StructSize = StreamStatsSize };
        bool success;
        try
        {
#if DEBUG
            BeforeGetStatsForTest?.Invoke();
#endif
            success = NativeMethods.ArrowStreamGetStats(stream, ref native, ref result);
        }
        catch (EntryPointNotFoundException ex)
        {
            throw RequiresNewerFfi("zerobus_arrow_stream_get_stats", "GetStats", ex);
        }
        if (!success)
            NativeInterop.ThrowIfFailed(ref result);

        return NativeInterop.ToStreamStats(ref native);
    }

    internal static void FreeStream(IntPtr stream)
    {
#if DEBUG
        if (FreeStreamForTest is { } test) { test(stream); return; }
#endif
        NativeMethods.ArrowStreamFree(stream);
    }

    // Copies each batch into a managed array. Frees the native array on every path.
    private static byte[][] CopyAndFree(CArrowBatchArray array)
    {
        try
        {
            if (array.Count == 0 || array.Batches == IntPtr.Zero)
                return [];

            var count = checked((int)array.Count);
            var batches = new byte[count][];
            for (var i = 0; i < count; i++)
            {
                var source = Marshal.ReadIntPtr(array.Batches, i * IntPtr.Size);
                var length = checked((int)Marshal.ReadIntPtr(array.Lengths, i * IntPtr.Size));
                var bytes = new byte[length];
                Marshal.Copy(source, bytes, 0, length);
                batches[i] = bytes;
            }

            return batches;
        }
        finally
        {
            NativeMethods.ArrowFreeBatchArray(array);
        }
    }

    // Completes tcs from a callback. The result pointer is valid only during the callback.
    private static unsafe void Resolve<T>(TaskCompletionSource<T> tcs, IntPtr result, T value)
    {
        var cResult = (CResult*)result;
        if (cResult->Success)
            tcs.TrySetResult(value);
        else
            tcs.TrySetException(NativeInterop.ToException(cResult));
    }

    // Fails tcs when scheduling was refused, and frees the callback handle once tcs completes.
    private static Task<T> Track<T>(
        TaskCompletionSource<T> tcs,
        GCHandle handle,
        bool scheduled,
        ref CResult scheduleResult,
        string scheduleFailure)
    {
        if (!scheduled)
            tcs.TrySetException(NativeInterop.ToException(ref scheduleResult)
                                ?? new ZerobusException(scheduleFailure, isRetryable: false));
        FreeWhenDone(tcs.Task, handle);
        return tcs.Task;
    }

    private static void FreeWhenDone(Task task, GCHandle handle) =>
        _ = task.ContinueWith(
            _ =>
            {
                if (handle.IsAllocated)
                    handle.Free();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
}
