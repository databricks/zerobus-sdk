using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class TlsIntegrationTests : IntegrationTestBase
{
    private sealed class BinaryHeaders(string key = "opaque-bin") : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new TestHeadersProvider().GetHeaders();

        public IReadOnlyDictionary<string, ReadOnlyMemory<byte>> GetBinaryHeaders() =>
            new Dictionary<string, ReadOnlyMemory<byte>> { [key] = new byte[] { 0, 128, 255, 0 } };
    }

    // Schannel cannot use the ephemeral key from CopyWithPrivateKey. Import a PFX
    // with the default key storage so Windows can open the server key during TLS.
    private static X509Certificate2 LoadWindowsServerCertificate(X509Certificate2 certificate)
    {
        var pfx = certificate.Export(X509ContentType.Pkcs12);
#if NET9_0_OR_GREATER
        return X509CertificateLoader.LoadPkcs12(pfx, password: null);
#else
        return new X509Certificate2(pfx);
#endif
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task SendsBinaryHeadersOverMutualTls(bool files)
    {
        using var issuerKey = RSA.Create(2048);
        var root = new CertificateRequest("CN=Test root", issuerKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        root.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        var now = DateTimeOffset.UtcNow;
        using var issuer = root.CreateSelfSigned(now.AddHours(-1), now.AddDays(2));

        X509Certificate2 Issue(RSA key, string name)
        {
            var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            var names = new SubjectAlternativeNameBuilder();
            names.AddDnsName(name);
            request.CertificateExtensions.Add(names.Build());
            using var certificate = request.Create(issuer, now.AddMinutes(-5), now.AddDays(1), RandomNumberGenerator.GetBytes(16));
            return certificate.CopyWithPrivateKey(key);
        }

        using var serverKey = RSA.Create(2048);
        using var server = Issue(serverKey, "zerobus.test");
        using var windowsServer = OperatingSystem.IsWindows() ? LoadWindowsServerCertificate(server) : null;
        using var clientKey = RSA.Create(2048);
        using var client = Issue(clientKey, "client.test");
        await using var fixture = await MockServerFixture.StartAsync(listen => listen.UseHttps(https =>
        {
            https.ServerCertificate = windowsServer ?? server;
            https.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
            https.ClientCertificateValidation = (certificate, _, _) => certificate.Thumbprint == client.Thumbprint;
        }));

        fixture.MockServer.InjectResponses(TestTableName, [
            MockResponses.CreateStreamResponse("tls"), MockResponses.RecordAckResponse(0)
        ]);
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var builder = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
                .TlsDomainName("zerobus.test").WithoutNativeRoots();
            if (files)
            {
                string Write(string name, string value)
                {
                    var path = Path.Combine(directory.FullName, name);
                    File.WriteAllText(path, value);
                    return path;
                }
                builder.TlsCaCertificateFile(Write("ca.pem", issuer.ExportCertificatePem()))
                    .TlsClientIdentityFiles(Write("client.pem", client.ExportCertificatePem()),
                        Write("client.key", clientKey.ExportPkcs8PrivateKeyPem()));
            }
            else
            {
                builder.TlsCaCertificatePem(issuer.ExportCertificatePem())
                    .TlsClientIdentityPem(client.ExportCertificatePem(), clientKey.ExportPkcs8PrivateKeyPem());
            }

            await using var sdk = builder.Build();
            await using var stream = await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName),
                StreamAuth.Headers(new BinaryHeaders()), CreateDefaultOptions());
            await stream.IngestRecordAsync("{}");
            await stream.FlushAsync();
            Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName)["opaque-bin"], Is.EqualTo("AID/AA=="));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Test]
    public void RejectsPlaintextWithTlsSettings()
    {
        using var builder = ZerobusSdk.CreateBuilder().Endpoint("http://localhost:1")
            .DisableTls().TlsDomainName("localhost");
        var error = Assert.Throws<ZerobusException>(() => builder.Build());
        Assert.That(error!.IsRetryable, Is.False);
        Assert.That(error.RawMessage, Does.Contain("Cannot disable TLS when TLS settings are configured"));
    }

    [Test]
    public async Task RejectsBinaryHeadersWithoutSuffix()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var error = Assert.Throws<ZerobusException>(() => sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new BinaryHeaders("opaque")), CreateDefaultOptions()));
        Assert.That(error!.IsRetryable, Is.False);
        Assert.That(error.RawMessage, Does.Contain("Binary header keys must be lowercase and end in -bin."));
    }
}
