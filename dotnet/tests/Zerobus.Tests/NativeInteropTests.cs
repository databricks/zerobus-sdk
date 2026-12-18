using System.Runtime.InteropServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class NativeInteropTests
{
    private sealed class CountingScheduler : TaskScheduler
    {
        public int Queued { get; private set; }
        protected override IEnumerable<Task>? GetScheduledTasks() => null;

        protected override void QueueTask(Task task)
        {
            Queued++;
            TryExecuteTask(task);
        }

        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
    }

    [Test]
    public void NativeCallbackCleanup_IsIndependentOfCallerScheduler()
    {
        // A null stream fails scheduling synchronously, so any continuation
        // targeting the caller's scheduler is queued before StartNew returns.
        var scheduler = new CountingScheduler();
        var flush = Task.Factory.StartNew(() => NativeInterop.StreamFlushAsync(IntPtr.Zero),
            CancellationToken.None, TaskCreationOptions.None, scheduler).Unwrap();
        Assert.ThrowsAsync<ZerobusException>(async () => await flush);
        Assert.That(scheduler.Queued, Is.EqualTo(1));
    }

    [Test]
    public void ConvertConfig_PreservesNativePayloadLimitWhenUnset()
    {
        var options = StreamConfigurationOptions.Default;
        Assert.That(options.MaxIngestPayloadBytes, Is.Null);
        var native = NativeInterop.ConvertConfig(options);
        Assert.That(native.HasMaxIngestPayloadBytes, Is.False);
        Assert.That(native.MaxIngestPayloadBytes, Is.EqualTo(10_420_224UL));
    }

    [TestCase(1UL)]
    [TestCase(10_420_224UL)]
    [TestCase(10_485_761UL)]
    public void ConvertConfig_SetsExplicitPayloadLimit(ulong limit)
    {
        var native = NativeInterop.ConvertConfig(new StreamConfigurationOptions { MaxIngestPayloadBytes = limit });
        Assert.That(native.HasMaxIngestPayloadBytes, Is.True);
        Assert.That(native.MaxIngestPayloadBytes, Is.EqualTo(limit));
    }

    [Test]
    public void ConvertConfig_ValidatesPayloadLimitAgainstNativeIntegerSize()
    {
        CStreamConfigurationOptions ConvertLimit(ulong limit) =>
            NativeInterop.ConvertConfig(new StreamConfigurationOptions { MaxIngestPayloadBytes = limit });

        var error = Assert.Throws<ArgumentOutOfRangeException>(() => ConvertLimit(0));
        Assert.That(error!.ParamName, Is.EqualTo(nameof(StreamConfigurationOptions.MaxIngestPayloadBytes)));
        Assert.That(ConvertLimit(nuint.MaxValue).MaxIngestPayloadBytes, Is.EqualTo((ulong)nuint.MaxValue));
        if (IntPtr.Size == 4)
            Assert.Throws<ArgumentOutOfRangeException>(() => ConvertLimit((ulong)uint.MaxValue + 1));
    }

    [TestCase(0UL)]
    [TestCase(ulong.MaxValue)]
    public void ConvertConfig_RejectsInvalidInflightLimit(ulong limit)
    {
        var error = Assert.Throws<ArgumentOutOfRangeException>(() =>
            NativeInterop.ConvertConfig(new StreamConfigurationOptions { MaxInflightRequests = limit }));
        Assert.That(error!.ParamName, Is.EqualTo("MaxInflightRequests"));
    }

    [Test]
    public void DurationPropertiesShareOneValueWithLegacySettings()
    {
        var options = StreamConfigurationOptions.Default with
        {
            RecoveryTimeout = TimeSpan.FromSeconds(12),
            RecoveryBackoff = TimeSpan.Zero,
            ServerLackOfAckTimeout = TimeSpan.FromMinutes(2),
            FlushTimeout = TimeSpan.FromMinutes(1),
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(300),
        };
        var native = NativeInterop.ConvertConfig(options);
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(12000));
        Assert.That(native.RecoveryBackoffMs, Is.Zero);
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(120000));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(60000));
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.EqualTo(300));
        Assert.That((options with { RecoveryTimeoutMs = 500 }).RecoveryTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(500)));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            NativeInterop.ConvertConfig(options with { FlushTimeout = TimeSpan.FromTicks(1) }));
    }

    [Test]
    public void ConvertConfig_CustomOptions_AppliesValues()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 42,
            Recovery = false,
            RecoveryTimeoutMs = 100,
            RecoveryBackoffMs = 200,
            RecoveryRetries = 3,
            ServerLackOfAckTimeoutMs = 1000,
            FlushTimeoutMs = 2000,
            RecordType = RecordType.Json,
            StreamPausedMaxWaitTimeMs = 500,
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamConfigurationOptions>()));
        Assert.That(native.MaxInflightRequests, Is.EqualTo(42UL));
        Assert.That(native.Recovery, Is.False);
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(100UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(200UL));
        Assert.That(native.RecoveryRetries, Is.EqualTo(3U));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(1000UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(2000UL));
        Assert.That(native.RecordType, Is.EqualTo((int)RecordType.Json));
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.EqualTo(500UL));
        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.True);
    }

    [Test]
    public void ConvertConfig_NullOptions_SetsStructSizeToNativeStructSize()
    {
        var native = NativeInterop.ConvertConfig(null);

        Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamConfigurationOptions>()));
    }

    [Test]
    public void ConvertConfig_AvroRecordType_MapsToNativeAvroCode()
    {
        var options = StreamConfigurationOptions.Default with { RecordType = RecordType.Avro };
        Assert.That(NativeInterop.ConvertConfig(options).RecordType, Is.EqualTo(4));
    }

    [Test]
    public void ConvertConfig_NullStreamPausedWait_SetsFlagToFalse()
    {
        var options = StreamConfigurationOptions.Default;

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.False);
    }

    [Test]
    public void ConvertConfig_ExplicitZeroValues_ArePreserved()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 1,
            RecoveryTimeoutMs = 0,
            RecoveryBackoffMs = 0,
            RecoveryRetries = 0,
            ServerLackOfAckTimeoutMs = 0,
            FlushTimeoutMs = 0,
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.MaxInflightRequests, Is.EqualTo(1UL));
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(0UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(0UL));
        Assert.That(native.RecoveryRetries, Is.EqualTo(0U));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(0UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(0UL));
    }

    [Test]
    public void ConvertConfig_NullNumericValues_FallBackToDefaults()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = null,
            RecoveryTimeoutMs = null,
            RecoveryBackoffMs = null,
            RecoveryRetries = null,
            ServerLackOfAckTimeoutMs = null,
            FlushTimeoutMs = null,
        };

        var nativeDefaults = NativeInterop.DefaultConfig();
        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.MaxInflightRequests, Is.EqualTo(nativeDefaults.MaxInflightRequests));
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(nativeDefaults.RecoveryTimeoutMs));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(nativeDefaults.RecoveryBackoffMs));
        Assert.That(native.RecoveryRetries, Is.EqualTo(nativeDefaults.RecoveryRetries));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(nativeDefaults.ServerLackOfAckTimeoutMs));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(nativeDefaults.FlushTimeoutMs));
    }

    [Test]
    public void ConvertConfig_DefaultManagedOptions_MatchNativeDefaults()
    {
        var nativeDefaults = NativeInterop.DefaultConfig();
        var converted = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);

        Assert.That(converted.MaxInflightRequests, Is.EqualTo(nativeDefaults.MaxInflightRequests));
        Assert.That(converted.Recovery, Is.EqualTo(nativeDefaults.Recovery));
        Assert.That(converted.RecoveryTimeoutMs, Is.EqualTo(nativeDefaults.RecoveryTimeoutMs));
        Assert.That(converted.RecoveryBackoffMs, Is.EqualTo(nativeDefaults.RecoveryBackoffMs));
        Assert.That(converted.RecoveryRetries, Is.EqualTo(nativeDefaults.RecoveryRetries));
        Assert.That(converted.ServerLackOfAckTimeoutMs, Is.EqualTo(nativeDefaults.ServerLackOfAckTimeoutMs));
        Assert.That(converted.FlushTimeoutMs, Is.EqualTo(nativeDefaults.FlushTimeoutMs));
        Assert.That(converted.RecordType, Is.EqualTo(nativeDefaults.RecordType));
        Assert.That(converted.HasStreamPausedMaxWaitTimeMs, Is.EqualTo(nativeDefaults.HasStreamPausedMaxWaitTimeMs));
        Assert.That(converted.StreamPausedMaxWaitTimeMs, Is.EqualTo(nativeDefaults.StreamPausedMaxWaitTimeMs));
        Assert.That(converted.HasCallbackMaxWaitTimeMs, Is.EqualTo(nativeDefaults.HasCallbackMaxWaitTimeMs));
        Assert.That(converted.CallbackMaxWaitTimeMs, Is.EqualTo(nativeDefaults.CallbackMaxWaitTimeMs));
    }

    [Test]
    public void ToException_SuccessResult_ReturnsNull()
    {
        var result = new CResult { Success = true, ErrorMessage = IntPtr.Zero, IsRetryable = false };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Null);
    }

    [Test]
    public void ToException_FailureWithNullMessage_ReturnsUnknownError()
    {
        var result = new CResult { Success = false, ErrorMessage = IntPtr.Zero, IsRetryable = false };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.RawMessage, Is.EqualTo("unknown error"));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [Test]
    public void ToException_RetryableFailure_SetsIsRetryable()
    {
        var result = new CResult { Success = false, ErrorMessage = IntPtr.Zero, IsRetryable = true };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.IsRetryable, Is.True);
    }
}
