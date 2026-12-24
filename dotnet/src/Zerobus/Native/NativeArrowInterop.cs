using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeInterop
{
    private delegate bool ArrowSchedule<TCallback>(TCallback callback, ref CResult result)
        where TCallback : Delegate;

    private static Task<T> StartArrowAsync<T, TCallback>(
        Func<TaskCompletionSource<T>, TCallback> makeCallback, ArrowSchedule<TCallback> schedule)
        where TCallback : Delegate
    {
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callback = makeCallback(tcs);
        var handle = GCHandle.Alloc(callback);
        try
        {
            var result = CResult.Create();
            if (!schedule(callback, ref result))
                tcs.TrySetException(ToException(ref result)
                    ?? new ZerobusException("Failed to schedule Arrow operation", isRetryable: false));
        }
        catch
        {
            handle.Free();
            throw;
        }
        _ = tcs.Task.ContinueWith(_ => handle.Free(), CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return tcs.Task;
    }

    private static unsafe void CompleteArrow<T>(TaskCompletionSource<T> tcs, IntPtr result, T value)
    {
        try { ApplyResult(tcs, (CResult*)result, value); }
        catch (Exception ex) { tcs.TrySetException(ex); }
    }

    internal static CArrowStreamConfigurationOptions ArrowDefaultConfig()
    {
        NativeMethods.EnsureFfiAbi();
        var options = new CArrowStreamConfigurationOptions
        {
            StructSize = (nuint)Marshal.SizeOf<CArrowStreamConfigurationOptions>(),
        };
        if (!NativeMethods.ArrowGetDefaultConfig(ref options))
            throw new ZerobusException("Native Arrow default configuration rejected struct size", isRetryable: false);
        return options;
    }

    internal static unsafe IntPtr SdkCreateArrowStream(IntPtr sdk, string table, ReadOnlySpan<byte> schema,
        StreamAuth auth, ref CArrowStreamConfigurationOptions options)
    {
        using var nativeAuth = NativeStreamAuth.Create(auth);
        var result = CResult.Create();
        IntPtr stream;
        fixed (byte* bytes = schema)
        {
            stream = NativeMethods.SdkCreateArrowStreamWithAuth(sdk, table, bytes, (nuint)schema.Length,
                ref nativeAuth.Value, ref options, ref result);
            nativeAuth.TransferOwnership();
        }
        if (stream == IntPtr.Zero)
            throw ToException(ref result) ?? new ZerobusException("Failed to create Arrow stream", isRetryable: false);
        return stream;
    }

    internal static unsafe Task<IntPtr> SdkCreateArrowStreamAsync(IntPtr sdk, string table, ReadOnlyMemory<byte> schema,
        StreamAuth auth, CArrowStreamConfigurationOptions options)
    {
        using var nativeAuth = NativeStreamAuth.Create(auth);
        return StartArrowAsync<IntPtr, CreateArrowStreamAsyncCallback>(
            tcs => (stream, result, _) => CompleteArrow(tcs, result, stream),
            (CreateArrowStreamAsyncCallback callback, ref CResult result) =>
            {
                fixed (byte* bytes = schema.Span)
                {
                    bool scheduled = NativeMethods.SdkCreateArrowStreamWithAuthAsync(sdk, table, bytes,
                        (nuint)schema.Length, ref nativeAuth.Value, ref options, callback, IntPtr.Zero, ref result);
                    nativeAuth.TransferOwnership();
                    return scheduled;
                }
            });
    }

    internal static IntPtr SdkRecreateArrowStream(IntPtr sdk, IntPtr stream)
    {
        var result = CResult.Create();
        var recreated = NativeMethods.SdkRecreateArrowStream(sdk, stream, ref result);
        if (recreated == IntPtr.Zero)
            throw ToException(ref result) ?? new ZerobusException("Failed to recreate Arrow stream", isRetryable: false);
        return recreated;
    }

    internal static Task<IntPtr> SdkRecreateArrowStreamAsync(IntPtr sdk, IntPtr stream) =>
        StartArrowAsync<IntPtr, CreateArrowStreamAsyncCallback>(
            tcs => (created, result, _) => CompleteArrow(tcs, result, created),
            (CreateArrowStreamAsyncCallback callback, ref CResult result) =>
                NativeMethods.SdkRecreateArrowStreamAsync(sdk, stream, callback, IntPtr.Zero, ref result));

    internal static unsafe long ArrowIngestIpc(IntPtr stream, ReadOnlySpan<byte> data)
    {
        var result = CResult.Create();
        long offset;
        fixed (byte* bytes = data)
            offset = NativeMethods.ArrowStreamIngestBatch(stream, bytes, (nuint)data.Length, ref result);
        if (offset < 0)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Arrow ingest failed", isRetryable: false);
        }
        return offset;
    }

    internal static unsafe Task<long> ArrowIngestIpcAsync(IntPtr stream, ReadOnlyMemory<byte> data) =>
        StartArrowAsync<long, OffsetAsyncCallback>(
            tcs => (offset, result, _) => CompleteArrow(tcs, result, offset),
            (OffsetAsyncCallback callback, ref CResult result) =>
            {
                fixed (byte* bytes = data.Span)
                    return NativeMethods.ArrowStreamIngestBatchAsync(stream, bytes, (nuint)data.Length,
                        callback, IntPtr.Zero, ref result);
            });

    // When both pointers are non-null the native call consumes their contents even on failure.
    internal static long ArrowIngestCData(IntPtr stream, IntPtr array, IntPtr schema)
    {
        var result = CResult.Create();
        long offset = NativeMethods.ArrowStreamIngestCData(stream, array, schema, ref result);
        if (offset < 0)
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Arrow C Data ingest failed", isRetryable: false);
        }
        return offset;
    }

    // Both non-null pointers transfer ownership when the native call is made.
    internal static Task<long> ArrowIngestCDataAsync(IntPtr stream, IntPtr array, IntPtr schema) =>
        StartArrowAsync<long, OffsetAsyncCallback>(
            tcs => (offset, result, _) => CompleteArrow(tcs, result, offset),
            (OffsetAsyncCallback callback, ref CResult result) =>
                NativeMethods.ArrowStreamIngestCDataAsync(stream, array, schema, callback, IntPtr.Zero, ref result));

    private delegate bool ArrowBoolCall(IntPtr stream, ref CResult result);

    private static void ArrowBool(IntPtr stream, ArrowBoolCall call)
    {
        var result = CResult.Create();
        if (!call(stream, ref result))
        {
            ThrowIfFailed(ref result);
            throw new ZerobusException("Arrow operation failed", isRetryable: false);
        }
    }

    internal static void ArrowWaitForOffset(IntPtr stream, long offset) =>
        ArrowBool(stream, (IntPtr ptr, ref CResult result) => NativeMethods.ArrowStreamWaitForOffset(ptr, offset, ref result));

    internal static void ArrowFlush(IntPtr stream) => ArrowBool(stream, NativeMethods.ArrowStreamFlush);
    internal static void ArrowClose(IntPtr stream) => ArrowBool(stream, NativeMethods.ArrowStreamClose);
    internal static bool ArrowIsClosed(IntPtr stream) => NativeMethods.ArrowStreamIsClosed(stream);
    internal static void ArrowFree(IntPtr stream) => NativeMethods.ArrowStreamFree(stream);

    private static Task<bool> ArrowBoolAsync(ArrowSchedule<BoolAsyncCallback> schedule) =>
        StartArrowAsync<bool, BoolAsyncCallback>(
            tcs => (value, result, _) => CompleteArrow(tcs, result, value), schedule);

    internal static Task<bool> ArrowWaitForOffsetAsync(IntPtr stream, long offset) =>
        ArrowBoolAsync((BoolAsyncCallback callback, ref CResult result) =>
            NativeMethods.ArrowStreamWaitForOffsetAsync(stream, offset, callback, IntPtr.Zero, ref result));

    internal static Task<bool> ArrowFlushAsync(IntPtr stream) =>
        ArrowBoolAsync((BoolAsyncCallback callback, ref CResult result) =>
            NativeMethods.ArrowStreamFlushAsync(stream, callback, IntPtr.Zero, ref result));

    internal static Task<bool> ArrowCloseAsync(IntPtr stream) =>
        ArrowBoolAsync((BoolAsyncCallback callback, ref CResult result) =>
            NativeMethods.ArrowStreamCloseAsync(stream, callback, IntPtr.Zero, ref result));

    private static byte[][] CopyArrowBatches(CArrowBatchArray batches)
    {
        int count = checked((int)batches.Count);
        var output = new byte[count][];
        for (int i = 0; i < count; i++)
        {
            IntPtr data = Marshal.ReadIntPtr(batches.Batches, checked(i * IntPtr.Size));
            nuint len = unchecked((nuint)Marshal.ReadIntPtr(batches.Lengths, checked(i * IntPtr.Size)));
            output[i] = new byte[checked((int)len)];
            Marshal.Copy(data, output[i], 0, output[i].Length);
        }
        return output;
    }

    internal static byte[][] ArrowGetUnackedBatches(IntPtr stream)
    {
        var result = CResult.Create();
        var batches = NativeMethods.ArrowStreamGetUnackedBatches(stream, ref result);
        try
        {
            ThrowIfFailed(ref result);
            return CopyArrowBatches(batches);
        }
        finally { NativeMethods.ArrowFreeBatchArray(batches); }
    }

    internal static unsafe Task<byte[][]> ArrowGetUnackedBatchesAsync(IntPtr stream) =>
        StartArrowAsync<byte[][], ArrowBatchArrayAsyncCallback>(
            tcs => (batches, result, _) =>
            {
                try
                {
                    if (!((CResult*)result)->Success)
                        tcs.TrySetException(ToException((CResult*)result));
                    else
                        tcs.TrySetResult(CopyArrowBatches(batches));
                }
                catch (Exception ex) { tcs.TrySetException(ex); }
                finally { NativeMethods.ArrowFreeBatchArray(batches); }
            },
            (ArrowBatchArrayAsyncCallback callback, ref CResult result) =>
                NativeMethods.ArrowStreamGetUnackedBatchesAsync(stream, callback, IntPtr.Zero, ref result));
}
