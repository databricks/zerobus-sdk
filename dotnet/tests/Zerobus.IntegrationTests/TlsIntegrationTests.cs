using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class TlsIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task TlsSetterAfterDisableTls_MissingCaFile_CreateFailsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var missing = Path.Combine(Path.GetTempPath(), $"zerobus-missing-{Guid.NewGuid():N}.pem");
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .TlsCaCertificateFile(missing)
            .Build();

        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(
            CreateTableProperties(), Auth(), CreateDefaultOptions()));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain(missing));
    }

    [Test]
    public async Task TlsClientIdentityFiles_MissingCertificateFile_CreateFailsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var missingCert = Path.Combine(Path.GetTempPath(), $"zerobus-missing-{Guid.NewGuid():N}.pem");
        var key = Path.Combine(Path.GetTempPath(), $"zerobus-missing-{Guid.NewGuid():N}.key");
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsClientIdentityFiles(missingCert, key)
            .Build();

        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(
            CreateTableProperties(), Auth(), CreateDefaultOptions()));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain(missingCert));
    }

    [Test]
    public async Task TlsSetterAfterDisableTls_KeepsEarlierTlsSettings()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var missing = Path.Combine(Path.GetTempPath(), $"zerobus-missing-{Guid.NewGuid():N}.pem");
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsCaCertificateFile(missing)
            .DisableTls()
            .TlsDomainName("localhost")
            .Build();

        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(
            CreateTableProperties(), Auth(), CreateDefaultOptions()));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain(missing));
    }

    [Test]
    public async Task TlsWithoutNativeRoots_NoCaCertificate_CreateFailsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsWithoutNativeRoots()
            .Build();

        AssertCreateFailsWithInvalidArgument(sdk);
    }

    [Test]
    public async Task TlsCaCertificatePem_InvalidBase64_CreateFailsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsCaCertificatePem(InvalidCertificatePem)
            .Build();

        AssertCreateFailsWithInvalidArgument(sdk);
    }

    [Test]
    public async Task TlsClientIdentityPem_InvalidPem_CreateFailsNonRetryable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsClientIdentityPem(InvalidCertificatePem, InvalidCertificatePem)
            .Build();

        AssertCreateFailsWithInvalidArgument(sdk);
    }

    [Test]
    public async Task TlsCaCertificatePem_ValidPem_CreateSucceeds()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("tls_ca_pem_valid"),
        ]);
        var (caPem, _) = CreateSelfSignedPem();
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(caPem)
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());

        Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task TlsClientIdentityPem_ValidPem_CreateSucceeds()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("tls_identity_pem_valid"),
        ]);
        var (certPem, keyPem) = CreateSelfSignedPem();
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsClientIdentityPem(certPem, keyPem)
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());

        Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task TlsClientIdentityFiles_ValidFiles_CreateSucceeds()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("tls_identity_files_valid"),
        ]);
        var (certPem, keyPem) = CreateSelfSignedPem();
        var certFile = Path.GetTempFileName();
        var keyFile = Path.GetTempFileName();
        try
        {
            File.WriteAllText(certFile, certPem);
            File.WriteAllText(keyFile, keyPem);
            using var sdk = ZerobusSdk.CreateBuilder()
                .Endpoint(fixture.ServerUrl)
                .UnityCatalogUrl("https://mock-uc.com")
                .TlsClientIdentityFiles(certFile, keyFile)
                .Build();

            await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());

            Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(1));
        }
        finally
        {
            File.Delete(certFile);
            File.Delete(keyFile);
        }
    }

    [Test]
    public async Task DisableTlsAfterTlsSetters_ConnectsWithoutTls()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("tls_disabled_last"),
        ]);
        var missing = Path.Combine(Path.GetTempPath(), $"zerobus-missing-{Guid.NewGuid():N}.pem");
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com")
            .TlsCaCertificateFile(missing)
            .TlsWithoutNativeRoots()
            .DisableTls()
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());

        Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(1));
    }

    private const string InvalidCertificatePem =
        "-----BEGIN CERTIFICATE-----\n!!!not base64!!!\n-----END CERTIFICATE-----\n";

    // A fresh self-signed EC certificate and its PKCS#8 key, as PEM text.
    private static (string CertificatePem, string PrivateKeyPem) CreateSelfSignedPem()
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        using var cert = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        return (cert.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }

    private static void AssertCreateFailsWithInvalidArgument(ZerobusSdk sdk)
    {
        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(
            CreateTableProperties(), Auth(), CreateDefaultOptions()));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
    }

    private static StreamAuth Auth() =>
        StreamAuth.Headers(new CountingHeadersProvider(new Dictionary<string, string>()));
}
