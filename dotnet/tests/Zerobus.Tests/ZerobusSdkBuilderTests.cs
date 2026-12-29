using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class ZerobusSdkBuilderTests
{
    // -------------------------------------------------------------------------
    // CreateBuilder / factory
    // -------------------------------------------------------------------------

    [Test]
    public void CreateBuilder_ReturnsNonNullBuilder()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.That(builder, Is.Not.Null);
    }

    // -------------------------------------------------------------------------
    // Fluent return-value contract (no native call needed)
    // -------------------------------------------------------------------------

    [Test]
    public void Endpoint_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.Endpoint("https://zerobus.databricks.com");

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void UnityCatalogUrl_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.UnityCatalogUrl("https://workspace.databricks.com");

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void ApplicationName_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.ApplicationName("my-app");

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void ProducerId_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.ProducerId("team/app-1");

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void SdkIdentifier_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.SdkIdentifier("zerobus-sdk-dotnet/1.0.0");

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void DisableTls_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.DisableTls();

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void ConnectionPerStream_Build_Succeeds()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com")
            .ConnectionPerStream(false);

        using var sdk = builder.Build();
        Assert.That(sdk, Is.Not.Null);
    }

    [Test]
    public void ProducerId_Build_Succeeds()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com")
            .ProducerId("team/app-1");

        using var sdk = builder.Build();
        Assert.That(sdk, Is.Not.Null);
    }

    [Test]
    public void ProducerId_InvalidValue_BuildThrowsNonRetryableZerobusException()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com")
            .ProducerId("team a");

        var ex = Assert.Throws<ZerobusException>(() => builder.Build());
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain("producer_id"));
    }

    [Test]
    public void TokenCacheEnabled_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.TokenCacheEnabled(false);

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void TokenRefreshBuffer_ReturnsSameBuilderInstance()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var returned = builder.TokenRefreshBuffer(TimeSpan.FromMinutes(1));

        Assert.That(returned, Is.SameAs(builder));
    }

    [Test]
    public void TokenRefreshBuffer_Zero_Build_Succeeds()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com")
            .TokenRefreshBuffer(TimeSpan.Zero);

        using var sdk = builder.Build();
        Assert.That(sdk, Is.Not.Null);
    }

    [Test]
    public void TokenRefreshBuffer_MaxValue_Build_Succeeds()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com")
            .TokenRefreshBuffer(TimeSpan.MaxValue);

        using var sdk = builder.Build();
        Assert.That(sdk, Is.Not.Null);
    }

    // The conversion Build uses for the refresh buffer: sub-millisecond parts are
    // truncated, and TimeSpan.MaxValue fits in a ulong of milliseconds.
    [TestCase(9999L, 0UL)]
    [TestCase(10000L, 1UL)]
    [TestCase(10001L, 1UL)]
    [TestCase(long.MaxValue, 922337203685477UL)]
    public void TokenRefreshBuffer_ToMilliseconds_TruncatesToWholeMilliseconds(long ticks, ulong expected)
    {
        Assert.That(NativeInterop.ToMilliseconds(TimeSpan.FromTicks(ticks)), Is.EqualTo(expected));
    }

    // -------------------------------------------------------------------------
    // Negative token refresh buffer is rejected in the setter
    // -------------------------------------------------------------------------

    [TestCase(-1L)]
    [TestCase(-TimeSpan.TicksPerSecond)]
    [TestCase(long.MinValue)]
    public void TokenRefreshBuffer_Negative_ThrowsArgumentOutOfRangeException(long ticks)
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var ex = Assert.Throws<ArgumentOutOfRangeException>(
            () => builder.TokenRefreshBuffer(TimeSpan.FromTicks(ticks)))!;

        Assert.That(ex.ParamName, Is.EqualTo("buffer"));
    }

    // -------------------------------------------------------------------------
    // Null argument guards
    // -------------------------------------------------------------------------

    [Test]
    public void Endpoint_NullValue_ThrowsArgumentNullException()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.Endpoint(null!));
    }

    [Test]
    public void UnityCatalogUrl_NullValue_ThrowsArgumentNullException()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.UnityCatalogUrl(null!));
    }

    [Test]
    public void ApplicationName_NullValue_ThrowsArgumentNullException()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.ApplicationName(null!));
    }

    [Test]
    public void ProducerId_NullValue_ThrowsArgumentNullException()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.ProducerId(null!));
    }

    [TestCase("endpoint", "Value")]
    [TestCase("unityCatalogUrl", "Value")]
    [TestCase("sdkIdentifier", "Value")]
    [TestCase("applicationName", "Value")]
    [TestCase("producerId", "Producer id")]
    public void Setter_EmbeddedNul_ThrowsArgumentException(string parameter, string name)
    {
        using var builder = ZerobusSdk.CreateBuilder();
        const string value = "team\0x";
        Action call = parameter switch
        {
            "endpoint" => () => builder.Endpoint(value),
            "unityCatalogUrl" => () => builder.UnityCatalogUrl(value),
            "sdkIdentifier" => () => builder.SdkIdentifier(value),
            "applicationName" => () => builder.ApplicationName(value),
            "producerId" => () => builder.ProducerId(value),
            _ => throw new InvalidOperationException(),
        };

        var ex = Assert.Throws<ArgumentException>(() => call());
        Assert.That(ex!.ParamName, Is.EqualTo(parameter));
        Assert.That(ex.Message, Does.StartWith($"{name} must not contain a NUL character."));
    }

    [Test]
    public void SdkIdentifier_NullValue_ThrowsArgumentNullException()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.SdkIdentifier(null!));
    }

    // -------------------------------------------------------------------------
    // ObjectDisposedException after Dispose()
    // -------------------------------------------------------------------------

    [Test]
    public void Endpoint_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.Endpoint("https://zerobus.databricks.com"));
    }

    [Test]
    public void UnityCatalogUrl_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.UnityCatalogUrl("https://workspace.databricks.com"));
    }

    [Test]
    public void ApplicationName_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.ApplicationName("my-app"));
    }

    [Test]
    public void ProducerId_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.ProducerId("team/app-1"));
    }

    [Test]
    public void SdkIdentifier_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.SdkIdentifier("zerobus-sdk-dotnet/1.0.0"));
    }

    [Test]
    public void DisableTls_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.DisableTls());
    }

    [Test]
    public void ConnectionPerStream_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.ConnectionPerStream(false));
    }

    [Test]
    public void TokenCacheEnabled_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.TokenCacheEnabled(true));
    }

    [Test]
    public void TokenRefreshBuffer_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.TokenRefreshBuffer(TimeSpan.FromMinutes(1)));
    }

    [Test]
    public void Build_AfterDispose_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => builder.Build());
    }

    // -------------------------------------------------------------------------
    // Single-use contract: Build() consumes the builder
    // -------------------------------------------------------------------------

    [Test]
    public void Build_CalledTwice_ThrowsObjectDisposedExceptionOnSecondCall()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com");

        using var sdk = builder.Build();

        Assert.Throws<ObjectDisposedException>(() => builder.Build());
    }

    [Test]
    public void Endpoint_AfterBuild_ThrowsObjectDisposedException()
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com");

        using var sdk = builder.Build();

        Assert.Throws<ObjectDisposedException>(() => builder.Endpoint("https://other.databricks.com"));
    }

    // -------------------------------------------------------------------------
    // TLS settings
    // -------------------------------------------------------------------------

    private const string Pem = "-----BEGIN CERTIFICATE-----\n";

    private static IEnumerable<TestCaseData> TlsSetters()
    {
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsCaCertificatePem(Pem)))
            .SetName("TlsCaCertificatePem");
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsCaCertificateFile("/etc/ca.pem")))
            .SetName("TlsCaCertificateFile");
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsClientIdentityPem(Pem, Pem)))
            .SetName("TlsClientIdentityPem");
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsClientIdentityFiles("/etc/c.pem", "/etc/k.pem")))
            .SetName("TlsClientIdentityFiles");
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsDomainName("zerobus.internal")))
            .SetName("TlsDomainName");
        yield return new TestCaseData((Func<ZerobusSdkBuilder, ZerobusSdkBuilder>)(b => b.TlsWithoutNativeRoots()))
            .SetName("TlsWithoutNativeRoots");
    }

    [TestCaseSource(nameof(TlsSetters))]
    public void TlsSetter_ReturnsSameBuilderAndBuildSucceeds(Func<ZerobusSdkBuilder, ZerobusSdkBuilder> set)
    {
        var builder = ZerobusSdk.CreateBuilder()
            .Endpoint("https://zerobus.databricks.com")
            .UnityCatalogUrl("https://workspace.databricks.com");

        Assert.That(set(builder), Is.SameAs(builder));
        using var sdk = builder.Build();
        Assert.That(sdk, Is.Not.Null);
    }

    [TestCaseSource(nameof(TlsSetters))]
    public void TlsSetter_AfterDispose_ThrowsObjectDisposedException(Func<ZerobusSdkBuilder, ZerobusSdkBuilder> set)
    {
        var builder = ZerobusSdk.CreateBuilder();
        builder.Dispose();

        Assert.Throws<ObjectDisposedException>(() => set(builder));
    }

    [Test]
    public void TlsSetters_RejectNullEmptyAndNulArguments()
    {
        using var builder = ZerobusSdk.CreateBuilder();
        var cases = new (string Param, Action<string> Set)[]
        {
            ("path", v => builder.TlsCaCertificateFile(v)),
            ("certificatePath", v => builder.TlsClientIdentityFiles(v, "/k.pem")),
            ("privateKeyPath", v => builder.TlsClientIdentityFiles("/c.pem", v)),
            ("domainName", v => builder.TlsDomainName(v)),
            ("pem", v => builder.TlsCaCertificatePem(v)),
            ("certificate", v => builder.TlsClientIdentityPem(v, Pem)),
            ("privateKey", v => builder.TlsClientIdentityPem(Pem, v)),
        };
        foreach (var (param, set) in cases)
        {
            Assert.That(Assert.Throws<ArgumentNullException>(() => set(null!))!.ParamName, Is.EqualTo(param));
            Assert.That(Assert.Throws<ArgumentException>(() => set(""))!.ParamName, Is.EqualTo(param));
            Assert.That(Assert.Throws<ArgumentException>(() => set("a\0b"))!.ParamName, Is.EqualTo(param));
        }
    }

    [Test]
    public void ApplyTlsStep_MissingExport_ThrowsNonRetryable()
    {
        var ex = Assert.Throws<ZerobusException>(() => ZerobusSdkBuilder.ApplyTlsStep(IntPtr.Zero,
            (IntPtr _, ref CResult _) => throw new EntryPointNotFoundException("zerobus_sdk_builder_tls_domain_name")));

        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.Message, Does.Contain("zerobus-ffi 2.0.0"));
    }

    [Test]
    public void TlsDomainName_NotAHostName_ThrowsNonRetryableAtOnce()
    {
        using var builder = ZerobusSdk.CreateBuilder();

        var ex = Assert.Throws<ZerobusException>(() => builder.TlsDomainName("https://localhost:443"));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain(
            "TLS domain name \"https://localhost:443\" is not a DNS name or an IP address"));
    }

    // -------------------------------------------------------------------------
    // Dispose is idempotent
    // -------------------------------------------------------------------------

    [Test]
    public void Dispose_CalledMultipleTimes_DoesNotThrow()
    {
        var builder = ZerobusSdk.CreateBuilder();

        Assert.DoesNotThrow(() =>
        {
            builder.Dispose();
            builder.Dispose();
            builder.Dispose();
        });
    }
}
