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
    public async Task Create_TrustedCa_IngestsAndFlushes()
    {
        var ca = TestPki.CreateCa("trusted-ca");
        await using var fixture = await StartTlsServerAsync(ca);
        InjectIngestResponses(fixture, "tls_trusted_ca");
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());
        stream.IngestRecord("tls record"u8.ToArray());
        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task Create_UntrustedCa_Fails()
    {
        var serverCa = TestPki.CreateCa("server-ca");
        var otherCa = TestPki.CreateCa("other-ca");
        await using var fixture = await StartTlsServerAsync(serverCa);
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(otherCa.Pem)
            .Build();

        AssertCreateFails(sdk, ZerobusErrorCode.CreateStream);
    }

    [Test]
    public async Task Create_MtlsWithClientIdentityPem_Succeeds()
    {
        var ca = TestPki.CreateCa("mtls-ca");
        var client = TestPki.CreateClientIdentity(ca);
        await using var fixture = await StartTlsServerAsync(ca, requireClientCertificate: true);
        InjectIngestResponses(fixture, "tls_mtls_pem");
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .TlsClientIdentityPem(client.CertificatePem, client.PrivateKeyPem)
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());
        stream.IngestRecord("tls record"u8.ToArray());
        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task Create_MtlsWithClientIdentityFiles_Succeeds()
    {
        var ca = TestPki.CreateCa("mtls-files-ca");
        var client = TestPki.CreateClientIdentity(ca);
        await using var fixture = await StartTlsServerAsync(ca, requireClientCertificate: true);
        InjectIngestResponses(fixture, "tls_mtls_files");
        var certFile = Path.GetTempFileName();
        var keyFile = Path.GetTempFileName();
        try
        {
            File.WriteAllText(certFile, client.CertificatePem);
            File.WriteAllText(keyFile, client.PrivateKeyPem);
            using var sdk = TlsBuilder(fixture)
                .TlsWithoutNativeRoots()
                .TlsCaCertificatePem(ca.Pem)
                .TlsClientIdentityFiles(certFile, keyFile)
                .Build();

            await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());
            stream.IngestRecord("tls record"u8.ToArray());
            await stream.FlushAsync();

            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
        }
        finally
        {
            File.Delete(certFile);
            File.Delete(keyFile);
        }
    }

    [Test]
    public async Task Create_MtlsWithoutClientIdentity_Fails()
    {
        var ca = TestPki.CreateCa("mtls-missing-ca");
        await using var fixture = await StartTlsServerAsync(ca, requireClientCertificate: true);
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .Build();

        AssertCreateFails(sdk, ZerobusErrorCode.CreateStream);
    }

    [Test]
    public async Task Create_MtlsWithUntrustedClientIdentity_Fails()
    {
        var ca = TestPki.CreateCa("mtls-server-ca");
        var otherClient = TestPki.CreateClientIdentity(TestPki.CreateCa("other-client-ca"));
        await using var fixture = await StartTlsServerAsync(ca, requireClientCertificate: true);
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .TlsClientIdentityPem(otherClient.CertificatePem, otherClient.PrivateKeyPem)
            .Build();

        AssertCreateFails(sdk, ZerobusErrorCode.CreateStream);
    }

    [Test]
    public async Task Create_DomainNameOverride_MatchesServerCertificate()
    {
        var ca = TestPki.CreateCa("domain-ca");
        // No 127.0.0.1 SAN: the connection to 127.0.0.1 verifies only through the override.
        var serverCertificate = TestPki.CreateServerCertificate(ca, "zerobus.test", loopbackIp: false);
        await using var fixture = await MockServerFixture.StartAsync(new TlsServerOptions(serverCertificate));
        InjectIngestResponses(fixture, "tls_domain");
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .TlsDomainName("zerobus.test")
            .Build();

        await using var stream = sdk.CreateProtoStream(CreateTableProperties(), Auth(), CreateDefaultOptions());
        stream.IngestRecord("tls record"u8.ToArray());
        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task Create_DomainNameOverride_MismatchFails()
    {
        var ca = TestPki.CreateCa("domain-mismatch-ca");
        await using var fixture = await StartTlsServerAsync(ca);
        using var sdk = TlsBuilder(fixture)
            .TlsWithoutNativeRoots()
            .TlsCaCertificatePem(ca.Pem)
            .TlsDomainName("wrong.example")
            .Build();

        AssertCreateFails(sdk, ZerobusErrorCode.CreateStream);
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

    // Server certificate for localhost and 127.0.0.1, signed by the given CA.
    private static Task<MockServerFixture> StartTlsServerAsync(TestCa ca, bool requireClientCertificate = false) =>
        MockServerFixture.StartAsync(new TlsServerOptions(
            TestPki.CreateServerCertificate(ca, "localhost"),
            requireClientCertificate ? ca : null));

    private static ZerobusSdkBuilder TlsBuilder(MockServerFixture fixture) =>
        ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl("https://mock-uc.com");

    private static void InjectIngestResponses(MockServerFixture fixture, string streamId) =>
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse(streamId),
            MockResponses.RecordAckResponse(0),
        ]);

    private static void AssertCreateFails(ZerobusSdk sdk, ZerobusErrorCode expected)
    {
        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStream(
            CreateTableProperties(), Auth(), CreateDefaultOptions()));

        // The core reports a failed handshake as a retryable CreateStream error, as the FFI TLS
        // tests expect; never an authentication error such as InvalidUcToken.
        Assert.That(ex!.ErrorCode, Is.EqualTo(expected));
        Assert.That(ex.IsRetryable, Is.True);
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
