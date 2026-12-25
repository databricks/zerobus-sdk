using Databricks.Zerobus;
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
