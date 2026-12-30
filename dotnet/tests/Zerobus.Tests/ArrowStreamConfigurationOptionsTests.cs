using System.Reflection;
using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ArrowStreamConfigurationOptionsTests
{
    private static readonly byte[] SchemaBytes = [0x01, 0x02, 0x03];

    private static ArrowTableProperties ValidTable() => new("catalog.schema.table", SchemaBytes);

    [Test]
    public void NegativeDuration_ThrowsAtCall(
        [Values(nameof(ArrowStreamConfigurationOptions.RecoveryTimeout),
            nameof(ArrowStreamConfigurationOptions.RecoveryBackoff),
            nameof(ArrowStreamConfigurationOptions.ServerLackOfAckTimeout),
            nameof(ArrowStreamConfigurationOptions.FlushTimeout),
            nameof(ArrowStreamConfigurationOptions.ConnectionTimeout),
            nameof(ArrowStreamConfigurationOptions.StreamPausedMaxWaitTime))] string property,
        [Values] bool useAsync)
    {
        var options = OptionsWithNegative(property);
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            if (useAsync) _ = sdk.CreateArrowStreamAsync(ValidTable(), auth, options);
            else _ = sdk.CreateArrowStream(ValidTable(), auth, options);
        });
        Assert.That(ex!.ParamName, Is.EqualTo("options"));
        Assert.That(ex.Message, Does.StartWith($"{property} must be non-negative."));
    }

#if DEBUG
    [Test]
    public void Create_MissingExport_ReportsRequiredFfiAndFreesAuth([Values] bool useAsync)
    {
        var provider = NSubstitute.Substitute.For<IHeadersProvider>();
        var options = NativeArrowInterop.ConvertConfig(null);
        try
        {
            NativeInterop.AfterStreamAuthCreateEntryForTest = () => throw new EntryPointNotFoundException();
            var ex = Assert.Throws<ZerobusException>(() =>
            {
                if (useAsync)
                    _ = NativeArrowInterop.CreateStreamWithAuthAsync(
                        IntPtr.Zero, "table", SchemaBytes, StreamAuth.Headers(provider), ref options);
                else
                    _ = NativeArrowInterop.CreateStreamWithAuth(
                        IntPtr.Zero, "table", SchemaBytes, StreamAuth.Headers(provider), ref options);
            });
            AssertRequiresNewerFfi(ex!, useAsync
                ? "zerobus_sdk_create_arrow_stream_with_auth_async"
                : "zerobus_sdk_create_arrow_stream_with_auth",
                useAsync ? "CreateArrowStreamAsync" : "CreateArrowStream");
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        }
        finally
        {
            NativeInterop.AfterStreamAuthCreateEntryForTest = null;
        }
    }

    [Test]
    public void AsyncOperation_MissingExport_ReportsRequiredFfi(
        [Values("wait_for_offset", "flush", "close", "recreate")] string operation)
    {
        try
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException();
            var ex = Assert.Throws<ZerobusException>(() => _ = operation switch
            {
                "wait_for_offset" => NativeArrowInterop.WaitForOffsetAsync(IntPtr.Zero, 0),
                "flush" => NativeArrowInterop.FlushAsync(IntPtr.Zero),
                "close" => NativeArrowInterop.CloseAsync(IntPtr.Zero),
                _ => NativeArrowInterop.RecreateStreamAsync(IntPtr.Zero, IntPtr.Zero),
            });
            var method = operation switch
            {
                "wait_for_offset" => "WaitForOffsetAsync",
                "flush" => "FlushAsync",
                "close" => "CloseAsync",
                _ => "RecreateStreamAsync",
            };
            AssertRequiresNewerFfi(ex!, operation == "recreate"
                ? "zerobus_sdk_recreate_arrow_stream_with_copy_async"
                : $"zerobus_arrow_stream_{operation}_async", method);
        }
        finally
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
        }
    }

    // These methods pass their own name to a shared interop call, so the test goes through the
    // public method to catch a call site that names a sibling method.
    [Test]
    public void PublicAsyncMethod_MissingExport_NamesTheCalledMethod(
        [Values(nameof(ZerobusArrowStream.IngestBatchAsync), nameof(ZerobusArrowStream.IngestIpcBatchAsync),
            nameof(ZerobusArrowStream.GetUnackedBatchesAsync), nameof(ZerobusArrowStream.GetUnackedIpcBatchesAsync))]
        string method)
    {
        using var stream = new ZerobusArrowStream(new IntPtr(1));
        using var batch = ArrowBatchTests.TestBatch();
        try
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException();
            var ex = Assert.ThrowsAsync<ZerobusException>(async () => _ = method switch
            {
                nameof(ZerobusArrowStream.IngestBatchAsync) => await stream.IngestBatchAsync(batch),
                nameof(ZerobusArrowStream.IngestIpcBatchAsync) => await stream.IngestIpcBatchAsync(SchemaBytes),
                nameof(ZerobusArrowStream.GetUnackedBatchesAsync) => (object)await stream.GetUnackedBatchesAsync(),
                _ => await stream.GetUnackedIpcBatchesAsync(),
            });
            AssertRequiresNewerFfi(ex!, method.StartsWith("Ingest", StringComparison.Ordinal)
                ? "zerobus_arrow_stream_ingest_batch_async"
                : "zerobus_arrow_stream_get_unacked_batches_async", method);
        }
        finally
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
            ClearNativeHandle(stream); // This test has no native handle.
        }
    }

    [Test]
    public void GetStats_MissingExport_ReportsRequiredFfi()
    {
        using var stream = new ZerobusArrowStream(new IntPtr(1));
        try
        {
            NativeArrowInterop.BeforeGetStatsForTest = () => throw new EntryPointNotFoundException("missing");
            var ex = Assert.Throws<ZerobusException>(() => stream.GetStats());
            AssertRequiresNewerFfi(ex!, "zerobus_arrow_stream_get_stats", "GetStats");
        }
        finally
        {
            NativeArrowInterop.BeforeGetStatsForTest = null;
            ClearNativeHandle(stream); // This test has no native handle.
        }
    }

    private static void ClearNativeHandle(ZerobusArrowStream stream)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var lifetime = typeof(ZerobusArrowStream).GetField("_lifetime", flags)!.GetValue(stream)!;
        typeof(StreamLifetime).GetField("_ptr", flags)!.SetValue(lifetime, IntPtr.Zero);
    }

    private static void AssertRequiresNewerFfi(ZerobusException ex, string export, string method)
    {
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.GrpcCode, Is.Null);
        Assert.That(ex.Message, Does.Contain($"does not export {export}:")
            .And.Contain($"{method} needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
        Assert.That(ex.InnerException, Is.TypeOf<EntryPointNotFoundException>());
    }
#endif

    [Test]
    public void GetStats_NullStream_ThrowsInvalidPointer()
    {
        var ex = Assert.Throws<ZerobusException>(() => NativeArrowInterop.GetStats(IntPtr.Zero));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [Test]
    public void InvalidCreateInput_ThrowsAtCall(
        [Values("table", "name", "nul", "auth", "schema", "compression", "dictionary")] string invalid,
        [Values] bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        ArrowTableProperties? table = invalid == "table" ? null : new(
            invalid == "name" ? null! : invalid == "nul" ? "catalog.schema.table\0x" : "catalog.schema.table",
            invalid == "schema" ? ReadOnlyMemory<byte>.Empty : SchemaBytes);
        var auth = invalid == "auth" ? null : StreamAuth.OAuth("id", "secret");
        var options = invalid switch
        {
            "compression" => new ArrowStreamConfigurationOptions { IpcCompression = (ArrowIpcCompression)99 },
            "dictionary" => new ArrowStreamConfigurationOptions { DictionaryHandling = (ArrowDictionaryHandling)(-1) },
            _ => null,
        };
        Assert.That(() =>
        {
            if (useAsync) _ = sdk.CreateArrowStreamAsync(table!, auth!, options);
            else _ = sdk.CreateArrowStream(table!, auth!, options);
        }, invalid switch
        {
            "table" or "name" or "auth" => Throws.TypeOf<ArgumentNullException>(),
            "schema" => Throws.TypeOf<ArgumentException>().With.Message.StartsWith("Arrow streams require a non-empty SchemaIpc."),
            "nul" => Throws.TypeOf<ArgumentException>().With.Message.StartsWith("TableName must not contain a NUL character."),
            _ => Throws.TypeOf<ArgumentOutOfRangeException>(),
        });
    }

    [Test]
    public void EnumMapping_MatchesNativeValues()
    {
        Assert.That(new[] { ArrowIpcCompression.None, ArrowIpcCompression.Lz4Frame, ArrowIpcCompression.Zstd }
                .Select(NativeArrowInterop.ToNativeCompression),
            Is.EqualTo(new[] { -1, 0, 1 }));
        Assert.That(new[] { ArrowDictionaryHandling.Hydrate, ArrowDictionaryHandling.Resend, ArrowDictionaryHandling.Delta }
                .Select(NativeArrowInterop.ToNativeDictionaryHandling),
            Is.EqualTo(new[] { 0, 1, 2 }));
    }

    [Test]
    public void ConvertConfig_NullOrEmpty_KeepsNativeDefaults([Values] bool empty)
    {
        var config = NativeArrowInterop.ConvertConfig(empty ? new ArrowStreamConfigurationOptions() : null);
        Assert.That(config, Is.EqualTo(NativeArrowInterop.DefaultConfig()));
        Assert.That(config.HasStreamPausedMaxWaitTimeMs || config.HasCreateRetries, Is.False);
    }

    [Test]
    public void ConvertConfig_ExplicitValues_AreCopied([Values(0U, 2U)] uint createRetries)
    {
        var options = new ArrowStreamConfigurationOptions
        {
            MaxInflightBatches = 42,
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromMilliseconds(1_500),
            RecoveryBackoff = TimeSpan.FromMilliseconds(250),
            RecoveryRetries = 7,
            ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(9_000),
            FlushTimeout = TimeSpan.FromMilliseconds(8_000),
            ConnectionTimeout = TimeSpan.FromMilliseconds(7_000),
            IpcCompression = ArrowIpcCompression.Lz4Frame,
            DictionaryHandling = ArrowDictionaryHandling.Delta,
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(createRetries * 2_500),
            CreateRetries = createRetries,
        };

        var config = NativeArrowInterop.ConvertConfig(options);

        Assert.That(config.MaxInflightBatches, Is.EqualTo(42UL));
        Assert.That(config.Recovery, Is.False);
        Assert.That(config.RecoveryTimeoutMs, Is.EqualTo(1_500UL));
        Assert.That(config.RecoveryBackoffMs, Is.EqualTo(250UL));
        Assert.That(config.RecoveryRetries, Is.EqualTo(7U));
        Assert.That(config.ServerLackOfAckTimeoutMs, Is.EqualTo(9_000UL));
        Assert.That(config.FlushTimeoutMs, Is.EqualTo(8_000UL));
        Assert.That(config.ConnectionTimeoutMs, Is.EqualTo(7_000UL));
        Assert.That(config.IpcCompression, Is.EqualTo(0));
        Assert.That(config.DictionaryHandling, Is.EqualTo(2));
        Assert.That(config.HasStreamPausedMaxWaitTimeMs, Is.True);
        Assert.That(config.StreamPausedMaxWaitTimeMs, Is.EqualTo((ulong)createRetries * 2_500));
        Assert.That(config.HasCreateRetries, Is.True);
        Assert.That(config.CreateRetries, Is.EqualTo(createRetries));
    }

    [Test]
    public void DisposedStream_OperationsThrowObjectDisposed()
    {
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        stream.Dispose();

        Assert.Throws<ObjectDisposedException>(() => stream.IngestIpcBatch(SchemaBytes));
        Assert.Throws<ObjectDisposedException>(() => stream.Flush());
        Assert.Throws<ObjectDisposedException>(() => stream.WaitForOffset(0));
        Assert.Throws<ObjectDisposedException>(() => stream.Close());
        Assert.Throws<ObjectDisposedException>(() => stream.GetUnackedIpcBatches());
        Assert.Throws<ObjectDisposedException>(() => stream.IsClosed());
        Assert.Throws<ObjectDisposedException>(() => stream.GetStats());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestIpcBatchAsync(SchemaBytes));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.FlushAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.WaitForOffsetAsync(0));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.CloseAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.GetUnackedIpcBatchesAsync());
        // Disposal is checked before the batch argument, so a null batch still reports disposal.
        Assert.Throws<ObjectDisposedException>(() => stream.IngestBatch(null!));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestBatchAsync(null!));
        Assert.Throws<ObjectDisposedException>(() => stream.GetUnackedBatches());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.GetUnackedBatchesAsync());
        Assert.DoesNotThrow(stream.Dispose);
    }

    [Test]
    public void IngestAsync_PreCanceledToken_CancelsWithoutNativeCall()
    {
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Assert.ThrowsAsync<TaskCanceledException>(async () =>
            await stream.IngestIpcBatchAsync(SchemaBytes, cts.Token));
        // Cancellation wins over serialization: the unwritable batch would fail with ZerobusException otherwise.
        Assert.ThrowsAsync<TaskCanceledException>(async () =>
            await stream.IngestBatchAsync(ArrowBatchTests.UnwritableBatch(), cts.Token));
    }

    [Test]
    public async Task Dispose_WaitsForCanceledNativeOperation([Values] bool useAsync)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var lifetime = (StreamLifetime)typeof(ZerobusArrowStream).GetField("_lifetime", flags)!.GetValue(stream)!;
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var disposed = typeof(StreamLifetime).GetField("_disposed", flags)!;
        var operation = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        try
        {
            var wait = lifetime.RunCancelableAsync(_ => operation.Task, cts.Token);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await wait);
            ptr.SetValue(lifetime, IntPtr.Zero); // This test has no native handle.
            var dispose = useAsync ? stream.DisposeAsync().AsTask() : Task.Run(stream.Dispose);
            Assert.That(SpinWait.SpinUntil(() => (int)disposed.GetValue(lifetime)! == 1, TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(dispose.IsCompleted, Is.False);
            operation.SetResult(0);
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            operation.TrySetResult(0);
            ptr.SetValue(lifetime, IntPtr.Zero);
            await stream.DisposeAsync();
        }
    }

    [Test]
    public async Task PendingClose_JoinsAndDelaysOtherCalls()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var lifetime = (StreamLifetime)typeof(ZerobusArrowStream).GetField("_lifetime", flags)!.GetValue(stream)!;
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var pending = new TaskCompletionSource(new StrongBox<int>(), TaskCreationOptions.RunContinuationsAsynchronously);
        typeof(StreamLifetime).GetField("_pendingClose", flags)!.SetValue(lifetime, pending.Task);
        using var cts = new CancellationTokenSource();
        try
        {
            var join = stream.CloseAsync();
            var flush = stream.FlushAsync(cts.Token);
            Assert.That(join.IsCompleted, Is.False);
            Assert.That(flush.IsCompleted, Is.False);
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await flush);
            pending.SetException(new InvalidOperationException("close failed"));
            Assert.ThrowsAsync<InvalidOperationException>(async () => await join);
        }
        finally
        {
            ptr.SetValue(lifetime, IntPtr.Zero);
            pending.TrySetResult();
            await stream.DisposeAsync();
        }
    }

    private static ArrowStreamConfigurationOptions OptionsWithNegative(string property)
    {
        var options = new ArrowStreamConfigurationOptions();
        typeof(ArrowStreamConfigurationOptions).GetProperty(property)!.SetValue(options, TimeSpan.FromMilliseconds(-1));
        return options;
    }
}
