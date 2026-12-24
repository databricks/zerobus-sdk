using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ArrowOptionsTests
{
    [Test]
    public void DefaultsComeFromNative()
    {
        var native = NativeInterop.ArrowDefaultConfig();
        var converted = ArrowStreamConfigurationOptions.Default.ToNative();
        Assert.That(converted.MaxInflightBatches, Is.EqualTo(native.MaxInflightBatches));
        Assert.That(converted.Recovery, Is.EqualTo(native.Recovery));
        Assert.That(converted.IpcCompression, Is.EqualTo(1));
        Assert.That(converted.DictionaryHandling, Is.EqualTo(native.DictionaryHandling));
        Assert.That(converted.HasStreamPausedMaxWaitTimeMs, Is.False);
    }

    [TestCase(ArrowIpcCompression.None, -1)]
    [TestCase(ArrowIpcCompression.Lz4Frame, 0)]
    [TestCase(ArrowIpcCompression.Zstd, 1)]
    [TestCase(ArrowIpcCompression.GrpcZstd, 2)]
    public void CompressionMapsByName(ArrowIpcCompression compression, int expected) =>
        Assert.That((new ArrowStreamConfigurationOptions { IpcCompression = compression }).ToNative().IpcCompression, Is.EqualTo(expected));

    [TestCase(ArrowDictionaryHandling.Hydrate, 0)]
    [TestCase(ArrowDictionaryHandling.Resend, 1)]
    [TestCase(ArrowDictionaryHandling.Delta, 2)]
    public void DictionaryHandlingMapsByName(ArrowDictionaryHandling handling, int expected) =>
        Assert.That((new ArrowStreamConfigurationOptions { DictionaryHandling = handling }).ToNative().DictionaryHandling, Is.EqualTo(expected));

    [Test]
    public void ExplicitValuesAndZeroPauseArePreserved()
    {
        var native = (new ArrowStreamConfigurationOptions
        {
            MaxInflightBatches = 20,
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromMilliseconds(1),
            RecoveryBackoff = TimeSpan.FromMilliseconds(0),
            RecoveryRetries = 0,
            ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(2),
            FlushTimeout = TimeSpan.FromMilliseconds(3),
            ConnectionTimeout = TimeSpan.FromMilliseconds(4),
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(0),
        }).ToNative();
        Assert.That(native.MaxInflightBatches, Is.EqualTo(20UL));
        Assert.That(native.Recovery, Is.False);
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(1UL));
        Assert.That(native.RecoveryBackoffMs, Is.Zero);
        Assert.That(native.RecoveryRetries, Is.Zero);
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(2UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(3UL));
        Assert.That(native.ConnectionTimeoutMs, Is.EqualTo(4UL));
        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.True);
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.Zero);
    }

    [TestCase(-10000L)]
    [TestCase(1L)]
    public void RejectsInvalidTimeout(long ticks)
    {
        var options = new ArrowStreamConfigurationOptions { FlushTimeout = TimeSpan.FromTicks(ticks) };
        Assert.That(Assert.Throws<ArgumentOutOfRangeException>(() => options.ToNative())!.ParamName,
            Is.EqualTo(nameof(options.FlushTimeout)));
    }
}
