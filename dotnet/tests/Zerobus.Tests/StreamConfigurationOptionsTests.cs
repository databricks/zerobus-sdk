using System.Reflection;
using Databricks.Zerobus;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class StreamConfigurationOptionsTests
{
#pragma warning disable ZEROBUS0001 // Verify legacy record type configuration.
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
#pragma warning restore ZEROBUS0001

#pragma warning disable ZEROBUS0001 // Verify legacy record type configuration.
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
#pragma warning restore ZEROBUS0001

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

#pragma warning disable ZEROBUS0001 // Verify legacy record type configuration.
    [Test]
    public void Record_DifferentValues_AreNotEqual()
    {
        var a = StreamConfigurationOptions.Default;
        var b = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };

        Assert.That(a, Is.Not.EqualTo(b));
    }
#pragma warning restore ZEROBUS0001

#pragma warning disable ZEROBUS0002 // Verify the deprecated millisecond aliases.
    [Test]
    public void MillisecondAliases_Set_SetTimeSpanProperties()
    {
        var options = new StreamConfigurationOptions
        {
            RecoveryTimeoutMs = 1_500,
            RecoveryBackoffMs = 0,
            ServerLackOfAckTimeoutMs = 60_000,
            FlushTimeoutMs = 300_000,
            StreamPausedMaxWaitTimeMs = 5_000,
        };

        Assert.That(options.RecoveryTimeout, Is.EqualTo(TimeSpan.FromMilliseconds(1_500)));
        Assert.That(options.RecoveryBackoff, Is.EqualTo(TimeSpan.Zero));
        Assert.That(options.ServerLackOfAckTimeout, Is.EqualTo(TimeSpan.FromSeconds(60)));
        Assert.That(options.FlushTimeout, Is.EqualTo(TimeSpan.FromMinutes(5)));
        Assert.That(options.StreamPausedMaxWaitTime, Is.EqualTo(TimeSpan.FromSeconds(5)));
    }

    [Test]
    public void MillisecondAliases_Get_ReadTimeSpanPropertiesInWholeMilliseconds()
    {
        var defaults = StreamConfigurationOptions.Default;
        var options = new StreamConfigurationOptions
        {
            RecoveryTimeout = TimeSpan.FromTicks(19_999),
            FlushTimeout = TimeSpan.FromMilliseconds(-5),
        };

        Assert.That(defaults.RecoveryTimeoutMs, Is.EqualTo(15_000UL));
        Assert.That(defaults.RecoveryBackoffMs, Is.EqualTo(2_000UL));
        Assert.That(defaults.ServerLackOfAckTimeoutMs, Is.EqualTo(60_000UL));
        Assert.That(defaults.FlushTimeoutMs, Is.EqualTo(300_000UL));
        Assert.That(defaults.StreamPausedMaxWaitTimeMs, Is.Null);
        Assert.That(options.RecoveryTimeoutMs, Is.EqualTo(1UL));
        Assert.That(options.FlushTimeoutMs, Is.EqualTo(0UL));
    }

    [Test]
    public void MillisecondAliases_BothForms_LastAssignmentWins()
    {
        var aliasLast = StreamConfigurationOptions.Default with
        {
            FlushTimeout = TimeSpan.FromSeconds(1),
            FlushTimeoutMs = 2_000,
        };
        var timeSpanLast = StreamConfigurationOptions.Default with
        {
            FlushTimeoutMs = 2_000,
            FlushTimeout = TimeSpan.FromSeconds(1),
        };
        var cleared = StreamConfigurationOptions.Default with { RecoveryTimeoutMs = null };

        Assert.That(aliasLast.FlushTimeout, Is.EqualTo(TimeSpan.FromSeconds(2)));
        Assert.That(timeSpanLast.FlushTimeout, Is.EqualTo(TimeSpan.FromSeconds(1)));
        Assert.That(cleared.RecoveryTimeout, Is.Null);
    }

    [TestCase(922_337_203_685_478UL)]
    [TestCase(ulong.MaxValue)]
    public void MillisecondAliases_AboveTimeSpanMax_ClampToTimeSpanMax(ulong value)
    {
        var max = (ulong)(TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond);
        var options = new StreamConfigurationOptions
        {
            RecoveryTimeoutMs = value,
            RecoveryBackoffMs = value,
            ServerLackOfAckTimeoutMs = value,
            FlushTimeoutMs = value,
            StreamPausedMaxWaitTimeMs = value,
        };

        var spans = new[]
        {
            options.RecoveryTimeout, options.RecoveryBackoff, options.ServerLackOfAckTimeout,
            options.FlushTimeout, options.StreamPausedMaxWaitTime,
        };
        var milliseconds = new[]
        {
            options.RecoveryTimeoutMs, options.RecoveryBackoffMs, options.ServerLackOfAckTimeoutMs,
            options.FlushTimeoutMs, options.StreamPausedMaxWaitTimeMs,
        };

        Assert.That(spans, Is.All.EqualTo(TimeSpan.MaxValue));
        Assert.That(milliseconds, Is.All.EqualTo(max));
        var atMax = new StreamConfigurationOptions { FlushTimeoutMs = max };
        Assert.That(atMax.FlushTimeoutMs, Is.EqualTo(max));
    }
#pragma warning restore ZEROBUS0002

    [Test]
    public void MillisecondAliases_AreObsoleteWithOwnDiagnosticId()
    {
        var actual = typeof(StreamConfigurationOptions).GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(property => property.Name.EndsWith("Ms") && property.GetCustomAttribute<ObsoleteAttribute>() != null)
            .Select(property => property.Name).ToArray();
        string[] replacements = ["RecoveryTimeout", "RecoveryBackoff", "ServerLackOfAckTimeout", "FlushTimeout", "StreamPausedMaxWaitTime"];
        Assert.That(actual, Is.EquivalentTo(replacements.Select(name => name + "Ms")));
        foreach (var replacement in replacements)
        {
            var attribute = typeof(StreamConfigurationOptions).GetProperty(replacement + "Ms")!
                .GetCustomAttribute<ObsoleteAttribute>()!;
            Assert.That(attribute.IsError, Is.False);
            Assert.That(attribute.DiagnosticId, Is.EqualTo("ZEROBUS0002"));
            Assert.That(attribute.Message, Does.StartWith($"Use {replacement}."));
            Assert.That(attribute.Message, Does.Contain("2.0.0"));
        }
    }
}
