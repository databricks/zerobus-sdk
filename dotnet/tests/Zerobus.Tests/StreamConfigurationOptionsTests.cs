using Databricks.Zerobus;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class StreamConfigurationOptionsTests
{
#pragma warning disable CS0618 // Verify legacy record type configuration.
    [Test]
    public void Default_ReturnsExpectedValues()
    {
        var options = StreamConfigurationOptions.Default;

        Assert.That(options.MaxInflightRequests, Is.EqualTo(1_000_000UL));
        Assert.That(options.Recovery, Is.True);
        Assert.That(options.RecoveryTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(15_000)));
        Assert.That(options.RecoveryBackoff, Is.EqualTo(TimeSpan.FromMilliseconds(2_000)));
        Assert.That(options.RecoveryRetries, Is.EqualTo(4U));
        Assert.That(options.ServerLackOfAckTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(60_000)));
        Assert.That(options.FlushTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(300_000)));
        Assert.That(options.RecordType, Is.EqualTo(RecordType.Proto));
        Assert.That(options.StreamPausedMaxWaitTime, Is.Null);
    }
#pragma warning restore CS0618

#pragma warning disable CS0618 // Verify legacy record type configuration.
    [Test]
    public void WithExpression_OverridesSpecificFields()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 50_000,
            RecordType = RecordType.Json,
        };

        Assert.That(options.MaxInflightRequests, Is.EqualTo(50_000UL));
        Assert.That(options.RecordType, Is.EqualTo(RecordType.Json));

        // Other fields remain default.
        Assert.That(options.Recovery, Is.True);
        Assert.That(options.RecoveryTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(15_000)));
    }
#pragma warning restore CS0618

    [Test]
    public void WithExpression_CanSetStreamPausedMaxWaitTime()
    {
        var options = StreamConfigurationOptions.Default with
        {
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(5_000),
        };

        Assert.That(options.StreamPausedMaxWaitTime, Is.EqualTo(TimeSpan.FromMilliseconds(5_000)));
    }

    [Test]
    public void WithExpression_CanSetStreamPausedMaxWaitTimeToZero()
    {
        var options = StreamConfigurationOptions.Default with
        {
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(0),
        };

        Assert.That(options.StreamPausedMaxWaitTime, Is.Not.Null);
        Assert.That(options.StreamPausedMaxWaitTime, Is.EqualTo(TimeSpan.FromMilliseconds(0)));
    }

    [Test]
    public void WithExpression_CanSetNumericFieldsToNull()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = null,
            RecoveryTimeout = null,
            RecoveryBackoff = null,
            RecoveryRetries = null,
            ServerLackOfAckTimeout = null,
            FlushTimeout = null,
        };

        Assert.That(options.MaxInflightRequests, Is.Null);
        Assert.That(options.RecoveryTimeout, Is.Null);
        Assert.That(options.RecoveryBackoff, Is.Null);
        Assert.That(options.RecoveryRetries, Is.Null);
        Assert.That(options.ServerLackOfAckTimeout, Is.Null);
        Assert.That(options.FlushTimeout, Is.Null);
    }

    [TestCase(nameof(StreamConfigurationOptions.RecoveryTimeout), false)]
    [TestCase(nameof(StreamConfigurationOptions.RecoveryTimeout), true)]
    [TestCase(nameof(StreamConfigurationOptions.RecoveryBackoff), false)]
    [TestCase(nameof(StreamConfigurationOptions.RecoveryBackoff), true)]
    [TestCase(nameof(StreamConfigurationOptions.ServerLackOfAckTimeout), false)]
    [TestCase(nameof(StreamConfigurationOptions.ServerLackOfAckTimeout), true)]
    [TestCase(nameof(StreamConfigurationOptions.FlushTimeout), false)]
    [TestCase(nameof(StreamConfigurationOptions.FlushTimeout), true)]
    [TestCase(nameof(StreamConfigurationOptions.StreamPausedMaxWaitTime), false)]
    [TestCase(nameof(StreamConfigurationOptions.StreamPausedMaxWaitTime), true)]
    public void Create_NegativeDuration_ThrowsAtCall(string property, bool useAsync)
    {
        var negative = TimeSpan.FromTicks(-1);
        var options = property switch
        {
            nameof(StreamConfigurationOptions.RecoveryTimeout) => StreamConfigurationOptions.Default with { RecoveryTimeout = negative },
            nameof(StreamConfigurationOptions.RecoveryBackoff) => StreamConfigurationOptions.Default with { RecoveryBackoff = negative },
            nameof(StreamConfigurationOptions.ServerLackOfAckTimeout) => StreamConfigurationOptions.Default with { ServerLackOfAckTimeout = negative },
            nameof(StreamConfigurationOptions.FlushTimeout) => StreamConfigurationOptions.Default with { FlushTimeout = negative },
            nameof(StreamConfigurationOptions.StreamPausedMaxWaitTime) => StreamConfigurationOptions.Default with { StreamPausedMaxWaitTime = negative },
            _ => throw new InvalidOperationException(),
        };
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");

        var ex = Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            if (useAsync) _ = sdk.CreateJsonStreamAsync(new TableProperties("table"), auth, options);
            else _ = sdk.CreateJsonStream(new TableProperties("table"), auth, options);
        });
        Assert.That(ex!.ParamName, Is.EqualTo("options"));
        Assert.That(ex.ActualValue, Is.EqualTo(negative));
        Assert.That(ex.Message, Is.EqualTo(
            $"{property} must be non-negative. (Parameter 'options'){Environment.NewLine}Actual value was {negative}."));
    }

    [TestCase(null, 4)]
    [TestCase(0UL, 4)]
    [TestCase(4294967295UL, 4)]
    [TestCase(4294967296UL, 8)]
    [TestCase(ulong.MaxValue, 8)]
    public void ValidateMaxInflightRequests_RepresentableValue_DoesNotThrow(ulong? value, int pointerSize)
    {
        Assert.DoesNotThrow(() => ZerobusSdk.ValidateMaxInflightRequests(value, pointerSize));
    }

    [TestCase(4294967296UL)]
    [TestCase(ulong.MaxValue)]
    public void ValidateMaxInflightRequests_TooLargeFor32Bits_Throws(ulong value)
    {
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() => ZerobusSdk.ValidateMaxInflightRequests(value, 4));
        Assert.That(ex!.ParamName, Is.EqualTo("options"));
        Assert.That(ex.ActualValue, Is.EqualTo(value));
        Assert.That(ex.Message, Is.EqualTo(
            $"MaxInflightRequests must not exceed 4294967295 on a 32-bit process. (Parameter 'options'){Environment.NewLine}Actual value was {value}."));
    }

    [Test]
    public void Record_SupportsEquality()
    {
        var a = StreamConfigurationOptions.Default;
        var b = StreamConfigurationOptions.Default;

        Assert.That(a, Is.EqualTo(b));
    }

#pragma warning disable CS0618 // Verify legacy record type configuration.
    [Test]
    public void Record_DifferentValues_AreNotEqual()
    {
        var a = StreamConfigurationOptions.Default;
        var b = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };

        Assert.That(a, Is.Not.EqualTo(b));
    }
#pragma warning restore CS0618
}
