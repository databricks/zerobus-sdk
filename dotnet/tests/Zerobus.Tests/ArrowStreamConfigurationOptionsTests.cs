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

    [TestCase(0UL, 8, "MaxInflightBatches must be at least 1.")]
    [TestCase(2_305_843_009_213_693_952UL, 8, "MaxInflightBatches must not exceed 2305843009213693951.")]
    [TestCase(536_870_912UL, 4, "MaxInflightBatches must not exceed 536870911.")]
    public void ValidateMaxInflightBatches_Invalid_Throws(ulong value, int pointerSize, string message)
    {
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() => ZerobusSdk.ValidateMaxInflightBatches(value, pointerSize));
        Assert.That(ex!.Message, Does.StartWith(message));
    }

    [Test]
    public void ValidateMaxInflightBatches_AtLimit_Passes()
    {
        Assert.DoesNotThrow(() => ZerobusSdk.ValidateMaxInflightBatches(2_305_843_009_213_693_951UL, 8));
        Assert.DoesNotThrow(() => ZerobusSdk.ValidateMaxInflightBatches(536_870_911UL, 4));
        Assert.DoesNotThrow(() => ZerobusSdk.ValidateMaxInflightBatches(null, 4));
    }

    [Test]
    public void InvalidCreateInput_ThrowsAtCall(
        [Values("table", "name", "blank", "auth", "schema", "compression", "dictionary")] string invalid,
        [Values] bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        ArrowTableProperties? table = invalid == "table" ? null : new(
            invalid == "name" ? null! : invalid == "blank" ? "   " : "catalog.schema.table",
            invalid == "schema" ? ReadOnlyMemory<byte>.Empty : SchemaBytes);
        var auth = invalid == "auth" ? null : StreamAuth.OAuth("id", "secret");
        var options = invalid switch
        {
            "compression" or "blank" => new ArrowStreamConfigurationOptions { IpcCompression = (ArrowIpcCompression)99 },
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
            _ => Throws.TypeOf<ArgumentOutOfRangeException>(),
        });
    }

    [Test]
    public void CompressionMapping_MatchesNativeValues()
    {
        Assert.That(NativeArrowInterop.ToNativeCompression(ArrowIpcCompression.None), Is.EqualTo(-1));
        Assert.That(NativeArrowInterop.ToNativeCompression(ArrowIpcCompression.Lz4Frame), Is.EqualTo(0));
        Assert.That(NativeArrowInterop.ToNativeCompression(ArrowIpcCompression.Zstd), Is.EqualTo(1));
    }

    [Test]
    public void DictionaryMapping_MatchesNativeValues()
    {
        Assert.That(NativeArrowInterop.ToNativeDictionaryHandling(ArrowDictionaryHandling.Hydrate), Is.EqualTo(0));
        Assert.That(NativeArrowInterop.ToNativeDictionaryHandling(ArrowDictionaryHandling.Resend), Is.EqualTo(1));
        Assert.That(NativeArrowInterop.ToNativeDictionaryHandling(ArrowDictionaryHandling.Delta), Is.EqualTo(2));
    }

    [Test]
    public void ConvertConfig_Null_KeepsNativeDefaults()
    {
        var config = NativeArrowInterop.ConvertConfig(null);

        Assert.That(config.MaxInflightBatches, Is.EqualTo(1000UL));
        Assert.That(config.Recovery, Is.True);
        Assert.That(config.RecoveryTimeoutMs, Is.EqualTo(15_000UL));
        Assert.That(config.RecoveryBackoffMs, Is.EqualTo(2_000UL));
        Assert.That(config.RecoveryRetries, Is.EqualTo(4U));
        Assert.That(config.ServerLackOfAckTimeoutMs, Is.EqualTo(60_000UL));
        Assert.That(config.FlushTimeoutMs, Is.EqualTo(300_000UL));
        Assert.That(config.ConnectionTimeoutMs, Is.EqualTo(30_000UL));
        Assert.That(config.IpcCompression, Is.EqualTo(1));
        Assert.That(config.DictionaryHandling, Is.EqualTo(0));
        Assert.That(config.HasStreamPausedMaxWaitTimeMs, Is.False);
        Assert.That(config.HasCreateRetries, Is.False);
    }

    [Test]
    public void ConvertConfig_ExplicitValues_AreCopied()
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
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(5_000),
            CreateRetries = 2,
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
        Assert.That(config.StreamPausedMaxWaitTimeMs, Is.EqualTo(5_000UL));
        Assert.That(config.HasCreateRetries, Is.True);
        Assert.That(config.CreateRetries, Is.EqualTo(2U));
    }

    [Test]
    public void ConvertConfig_ZeroOptionalValues_SetsFlags()
    {
        var config = NativeArrowInterop.ConvertConfig(new ArrowStreamConfigurationOptions
        {
            CreateRetries = 0,
            StreamPausedMaxWaitTime = TimeSpan.Zero,
        });
        Assert.That(config.HasCreateRetries, Is.True);
        Assert.That(config.CreateRetries, Is.EqualTo(0U));
        Assert.That(config.HasStreamPausedMaxWaitTimeMs, Is.True);
        Assert.That(config.StreamPausedMaxWaitTimeMs, Is.EqualTo(0UL));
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
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestIpcBatchAsync(SchemaBytes));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.FlushAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.WaitForOffsetAsync(0));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.CloseAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.GetUnackedIpcBatchesAsync());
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
    }

    [Test]
    public async Task Dispose_WaitsForCanceledNativeOperation([Values] bool useAsync)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(ZerobusArrowStream).GetField("_ptr", flags)!;
        var disposed = typeof(ZerobusArrowStream).GetField("_disposed", flags)!;
        var operation = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        try
        {
            var run = typeof(ZerobusArrowStream).GetMethods(flags).Single(m => m.Name == "RunAsync" && m.IsGenericMethod);
            Func<IntPtr, Task<long>> start = _ => operation.Task;
            var wait = (Task<long>)run.MakeGenericMethod(typeof(long)).Invoke(stream, [start, cts.Token])!;
            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await wait);
            ptr.SetValue(stream, IntPtr.Zero); // This test has no native handle.
            var dispose = useAsync ? stream.DisposeAsync().AsTask() : Task.Run(stream.Dispose);
            Assert.That(SpinWait.SpinUntil(() => (int)disposed.GetValue(stream)! == 1, TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(dispose.IsCompleted, Is.False);
            operation.SetResult(0);
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            operation.TrySetResult(0);
            ptr.SetValue(stream, IntPtr.Zero);
            await stream.DisposeAsync();
        }
    }

    [Test]
    public async Task PendingClose_JoinsAndDelaysOtherCalls()
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var stream = new ZerobusArrowStream(new IntPtr(1));
        var ptr = typeof(ZerobusArrowStream).GetField("_ptr", flags)!;
        var pending = new TaskCompletionSource(new StrongBox<int>(), TaskCreationOptions.RunContinuationsAsynchronously);
        typeof(ZerobusArrowStream).GetField("_pendingClose", flags)!.SetValue(stream, pending.Task);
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
            ptr.SetValue(stream, IntPtr.Zero);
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
