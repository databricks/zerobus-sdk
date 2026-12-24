using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class NativeArrowInteropTests
{
    [Test]
    public void MirrorLayouts_MatchHeader()
    {
        Assert.That(IntPtr.Size, Is.EqualTo(8), "Arrow native ABI supports 64-bit platforms");
        Assert.That((ulong)NativeMethods.FfiStructSize(FfiStructKind.ArrowStreamConfigurationOptions),
            Is.EqualTo((ulong)Marshal.SizeOf<CArrowStreamConfigurationOptions>()));
        Assert.That((ulong)NativeMethods.FfiStructSize(FfiStructKind.ArrowBatchArray),
            Is.EqualTo((ulong)Marshal.SizeOf<CArrowBatchArray>()));
        Assert.That(Marshal.SizeOf<CArrowBatchArray>(), Is.EqualTo(24));
        (string field, int offset)[] options =
        [
            (nameof(CArrowStreamConfigurationOptions.StructSize), 0),
            (nameof(CArrowStreamConfigurationOptions.MaxInflightBatches), 8),
            (nameof(CArrowStreamConfigurationOptions.Recovery), 16),
            (nameof(CArrowStreamConfigurationOptions.RecoveryTimeoutMs), 24),
            (nameof(CArrowStreamConfigurationOptions.RecoveryBackoffMs), 32),
            (nameof(CArrowStreamConfigurationOptions.RecoveryRetries), 40),
            (nameof(CArrowStreamConfigurationOptions.ServerLackOfAckTimeoutMs), 48),
            (nameof(CArrowStreamConfigurationOptions.FlushTimeoutMs), 56),
            (nameof(CArrowStreamConfigurationOptions.ConnectionTimeoutMs), 64),
            (nameof(CArrowStreamConfigurationOptions.IpcCompression), 72),
            (nameof(CArrowStreamConfigurationOptions.StreamPausedMaxWaitTimeMs), 80),
            (nameof(CArrowStreamConfigurationOptions.HasStreamPausedMaxWaitTimeMs), 76),
            (nameof(CArrowStreamConfigurationOptions.Reserved0), 92),
            (nameof(CArrowStreamConfigurationOptions.DictionaryHandling), 88),
            (nameof(CArrowStreamConfigurationOptions.HasCreateRetries), 96),
            (nameof(CArrowStreamConfigurationOptions.CreateRetries), 100),
            (nameof(CArrowStreamConfigurationOptions.StatsExporterId), 104),
        ];
        foreach (var (field, offset) in options)
            Assert.That(Marshal.OffsetOf<CArrowStreamConfigurationOptions>(field).ToInt32(), Is.EqualTo(offset), field);
        Assert.That(Marshal.OffsetOf<CArrowBatchArray>(nameof(CArrowBatchArray.Batches)).ToInt32(), Is.EqualTo(0));
        Assert.That(Marshal.OffsetOf<CArrowBatchArray>(nameof(CArrowBatchArray.Lengths)).ToInt32(), Is.EqualTo(8));
        Assert.That(Marshal.OffsetOf<CArrowBatchArray>(nameof(CArrowBatchArray.Count)).ToInt32(), Is.EqualTo(16));
    }

    [TestCase(null, false, 0U)]
    [TestCase(0U, true, 0U)]
    [TestCase(3U, true, 3U)]
    public void ArrowCreateRetries_PreservePresence(uint? retries, bool hasValue, uint value)
    {
        var options = new ArrowStreamConfigurationOptions { CreateRetries = retries }.ToNative();
        Assert.That(options.HasCreateRetries, Is.EqualTo(hasValue));
        Assert.That(options.CreateRetries, Is.EqualTo(value));
    }

    [Test]
    public void ArrowDefaults_AreReadFromNative()
    {
        var options = NativeInterop.ArrowDefaultConfig();
        Assert.That(options.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CArrowStreamConfigurationOptions>()));
        Assert.That(options.MaxInflightBatches, Is.EqualTo(1000UL));
        Assert.That(options.Recovery, Is.True);
        Assert.That(options.RecoveryTimeoutMs, Is.EqualTo(15000UL));
        Assert.That(options.RecoveryBackoffMs, Is.EqualTo(2000UL));
        Assert.That(options.RecoveryRetries, Is.EqualTo(4U));
        Assert.That(options.ServerLackOfAckTimeoutMs, Is.EqualTo(60000UL));
        Assert.That(options.FlushTimeoutMs, Is.EqualTo(300000UL));
        Assert.That(options.ConnectionTimeoutMs, Is.EqualTo(30000UL));
        Assert.That(options.IpcCompression, Is.EqualTo(1), "ZSTD");
        Assert.That(options.StreamPausedMaxWaitTimeMs, Is.Zero);
        Assert.That(options.HasStreamPausedMaxWaitTimeMs, Is.False);
        Assert.That(options.DictionaryHandling, Is.Zero, "Hydrate");
        Assert.That(options.StatsExporterId, Is.Zero);
    }

    [Test]
    public void NullStream_SyncOperationsReturnNativeErrors()
    {
        Assert.Throws<ZerobusException>(() => NativeInterop.ArrowIngestIpc(IntPtr.Zero, new byte[] { 1 }));
        Assert.Throws<ZerobusException>(() => NativeInterop.ArrowWaitForOffset(IntPtr.Zero, 0));
        Assert.Throws<ZerobusException>(() => NativeInterop.ArrowFlush(IntPtr.Zero));
        Assert.Throws<ZerobusException>(() => NativeInterop.ArrowClose(IntPtr.Zero));
        Assert.Throws<ZerobusException>(() => NativeInterop.ArrowGetUnackedBatches(IntPtr.Zero));
        Assert.Throws<ZerobusException>(() => NativeInterop.SdkRecreateArrowStream(IntPtr.Zero, IntPtr.Zero));
    }

    [Test]
    public void NullStream_AsyncOperationsReturnNativeErrors()
    {
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.ArrowIngestIpcAsync(IntPtr.Zero, new byte[] { 1 }));
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.ArrowWaitForOffsetAsync(IntPtr.Zero, 0));
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.ArrowFlushAsync(IntPtr.Zero));
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.ArrowCloseAsync(IntPtr.Zero));
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.ArrowGetUnackedBatchesAsync(IntPtr.Zero));
        Assert.ThrowsAsync<ZerobusException>(async () => await NativeInterop.SdkRecreateArrowStreamAsync(IntPtr.Zero, IntPtr.Zero));
    }

    [Test]
    public void NullSdk_CreateReturnsNativeErrors()
    {
        var auth = StreamAuth.OAuth("id", "secret");
        var options = NativeInterop.ArrowDefaultConfig();
        Assert.Throws<ZerobusException>(() =>
            NativeInterop.SdkCreateArrowStream(IntPtr.Zero, "table", [1], auth, ref options));
        Assert.ThrowsAsync<ZerobusException>(async () =>
            await NativeInterop.SdkCreateArrowStreamAsync(IntPtr.Zero, "table", new byte[] { 1 }, auth, options));
    }
}
