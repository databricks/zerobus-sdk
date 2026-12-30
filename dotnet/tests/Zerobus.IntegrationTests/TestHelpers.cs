using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Databricks.Zerobus.IntegrationTests;

/// <summary>
/// Simple headers provider for testing.
/// Returns a fixed Bearer token and table name header.
/// </summary>
public sealed class TestHeadersProvider : IHeadersProvider
{
    public IDictionary<string, string> GetHeaders()
    {
        return new Dictionary<string, string>
        {
            ["authorization"] = "Bearer test_token",
            ["x-databricks-zerobus-table-name"] = "test_table",
        };
    }
}

/// <summary>
/// Headers provider that tracks callback invocation count.
/// Useful for asserting that the native callback bridge path was exercised.
/// </summary>
public sealed class CountingHeadersProvider : IHeadersProvider
{
    private readonly Dictionary<string, string> _headers;
    private int _callCount;

    public CountingHeadersProvider(IDictionary<string, string> headers)
    {
        _headers = new Dictionary<string, string>(headers, StringComparer.OrdinalIgnoreCase);
    }

    public int CallCount => Volatile.Read(ref _callCount);

    public IDictionary<string, string> GetHeaders()
    {
        Interlocked.Increment(ref _callCount);
        return new Dictionary<string, string>(_headers, StringComparer.OrdinalIgnoreCase);
    }
}

/// <summary>
/// Headers provider that overrides <see cref="IHeadersProvider.GetHeadersAsync"/>.
/// <see cref="IHeadersProvider.GetHeaders"/> throws, so a test fails if the SDK
/// calls the sync method instead. Counts async calls.
/// </summary>
public sealed class AsyncHeadersProvider : IHeadersProvider
{
    private int _asyncCallCount;

    public int AsyncCallCount => Volatile.Read(ref _asyncCallCount);

    public IDictionary<string, string> GetHeaders() =>
        throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

    public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _asyncCallCount);
        await Task.Delay(10, cancellationToken).ConfigureAwait(false);
        return new Dictionary<string, string>
        {
            ["authorization"] = "Bearer async_token",
            ["x-databricks-zerobus-table-name"] = "test_table",
            ["x-test-async-header"] = "headers-async-path",
        };
    }
}

/// <summary>
/// Helper methods for creating mock responses and test data.
/// </summary>
public static class MockResponses
{
    public static MockResponse CreateStreamResponse(string streamId, long delayMs = 0) => new()
    {
        Type = MockResponseType.CreateStream,
        StreamId = streamId,
        DelayMs = delayMs,
    };

    public static MockResponse RecordAckResponse(long offset, long delayMs = 0, Task? release = null) => new()
    {
        Type = MockResponseType.RecordAck,
        AckUpToOffset = offset,
        DelayMs = delayMs,
        Release = release,
    };

    public static MockResponse ErrorResponse(StatusCode code, string message, long delayMs = 0) => new()
    {
        Type = MockResponseType.Error,
        GrpcStatusCode = code,
        GrpcMessage = message,
        DelayMs = delayMs,
    };

    public static MockResponse CloseStreamSignalResponse(long durationSeconds, long delayMs = 0) => new()
    {
        Type = MockResponseType.CloseStreamSignal,
        DurationSeconds = durationSeconds,
        DelayMs = delayMs,
    };
}

/// <summary>
/// Creates a simple test protobuf descriptor.
/// This is a pre-serialized FileDescriptorSet for:
///   message TestMessage { int64 id = 1; string message = 2; }
/// Matches the Go CreateTestDescriptorProto().
/// </summary>
public static class TestDescriptor
{
    public static byte[] CreateTestDescriptorProto() =>
    [
        0x0a, 0x45, 0x0a, 0x0b, 0x74, 0x65, 0x73, 0x74, 0x2e, 0x70, 0x72, 0x6f,
        0x74, 0x6f, 0x22, 0x36, 0x0a, 0x0b, 0x54, 0x65, 0x73, 0x74, 0x4d, 0x65,
        0x73, 0x73, 0x61, 0x67, 0x65, 0x12, 0x0e, 0x0a, 0x02, 0x69, 0x64, 0x18,
        0x01, 0x20, 0x01, 0x28, 0x03, 0x52, 0x02, 0x69, 0x64, 0x12, 0x17, 0x0a,
        0x07, 0x6d, 0x65, 0x73, 0x73, 0x61, 0x67, 0x65, 0x18, 0x02, 0x20, 0x01,
        0x28, 0x09, 0x52, 0x07, 0x6d, 0x65, 0x73, 0x73, 0x61, 0x67, 0x65, 0x62,
        0x06, 0x70, 0x72, 0x6f, 0x74, 0x6f, 0x33,
    ];
}

/// <summary>
/// Manages the lifecycle of the mock gRPC server for integration tests.
/// Starts an ASP.NET Core Kestrel server with the gRPC mock service.
/// </summary>
public sealed class MockServerFixture : IAsyncDisposable
{
    public MockZerobusServer MockServer { get; }
    public string ServerUrl { get; }

    private readonly WebApplication _app;

    private readonly TlsServerOptions? _tls;

    private MockServerFixture(MockZerobusServer mockServer, string serverUrl, WebApplication app, TlsServerOptions? tls)
    {
        _tls = tls;
        MockServer = mockServer;
        ServerUrl = serverUrl;
        _app = app;
    }

    /// <summary>
    /// Starts a new mock gRPC server on a random available port. With <paramref name="tls"/>
    /// the server listens on HTTPS and <see cref="ServerUrl"/> starts with <c>https://</c>.
    /// </summary>
    public static async Task<MockServerFixture> StartAsync(TlsServerOptions? tls = null)
    {
        var mockServer = new MockZerobusServer();

        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders(); // Suppress noisy ASP.NET Core logs in test output.
        builder.Services.AddGrpc(options =>
        {
            options.Interceptors.Add<ExceptionInterceptor>();
        });
        builder.Services.AddSingleton(mockServer);
        builder.WebHost.ConfigureKestrel(options =>
        {
            // Listen on 127.0.0.1 with a random port and HTTP/2 (required for gRPC).
            options.Listen(IPAddress.Loopback, 0, listenOptions =>
            {
                listenOptions.Protocols = HttpProtocols.Http2;
                if (tls is not null)
                {
                    listenOptions.UseHttps(https =>
                    {
                        https.ServerCertificate = tls.ServerCertificate;
                        if (tls.ClientCa is { } clientCa)
                        {
                            https.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
                            https.ClientCertificateValidation = (cert, _, _) => TestPki.ChainsTo(cert, clientCa);
                        }
                    });
                }
            });
        });

        var app = builder.Build();
        app.MapGrpcService<MockZerobusServer>();

        await app.StartAsync();

        // Give the server a moment to be fully ready for connections.
        await Task.Delay(100);

        // Get the actual bound address from the server features.
        var addresses = app.Urls;
        var serverUrl = addresses.FirstOrDefault()
            ?? throw new InvalidOperationException("No server URL was bound.");

        return new MockServerFixture(mockServer, serverUrl, app, tls);
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
        // The fixture owns the server certificate; its key can live in a platform key store.
        _tls?.ServerCertificate.Dispose();
    }
}

/// <summary>
/// TLS settings for <see cref="MockServerFixture"/>. A non-null <see cref="ClientCa"/>
/// makes the server require a client certificate issued by that CA (mTLS). The fixture
/// disposes <see cref="ServerCertificate"/>.
/// </summary>
public sealed record TlsServerOptions(X509Certificate2 ServerCertificate, TestCa? ClientCa = null);

/// <summary>A test certificate authority: its certificate (with key) and the certificate as PEM.</summary>
public sealed record TestCa(X509Certificate2 Certificate, string Pem) : IDisposable
{
    public void Dispose() => Certificate.Dispose();
}

/// <summary>A test client identity as PEM text.</summary>
public sealed record TestClientIdentity(string CertificatePem, string PrivateKeyPem);

/// <summary>Generates throwaway certificates for the TLS integration tests.</summary>
public static class TestPki
{
    public static TestCa CreateCa(string name)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign, true));
        using var cert = request.CreateSelfSigned(NotBefore, CaNotAfter);
        return new TestCa(Reimport(cert), cert.ExportCertificatePem());
    }

    /// <summary>
    /// A server certificate signed by <paramref name="ca"/> for <paramref name="dnsName"/>, and
    /// for 127.0.0.1 when <paramref name="loopbackIp"/> is true.
    /// </summary>
    public static X509Certificate2 CreateServerCertificate(TestCa ca, string dnsName, bool loopbackIp = true)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={dnsName}", key, HashAlgorithmName.SHA256);
        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName(dnsName);
        if (loopbackIp)
            san.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(san.Build());
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [new Oid("1.3.6.1.5.5.7.3.1")], false));
        using var signed = request.Create(ca.Certificate, NotBefore, NotAfter, NewSerial());
        using var withKey = signed.CopyWithPrivateKey(key);
        return Reimport(withKey);
    }

    /// <summary>A client identity signed by <paramref name="ca"/>.</summary>
    public static TestClientIdentity CreateClientIdentity(TestCa ca)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=test-client", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [new Oid("1.3.6.1.5.5.7.3.2")], false));
        using var signed = request.Create(ca.Certificate, NotBefore, NotAfter, NewSerial());
        return new TestClientIdentity(signed.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }

    internal static bool ChainsTo(X509Certificate2? cert, TestCa ca)
    {
        if (cert is null)
            return false;
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(ca.Certificate);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2")); // Client authentication.
        return chain.Build(cert);
    }

    private static DateTimeOffset NotBefore => DateTimeOffset.UtcNow.AddDays(-1);

    // Leaves expire before their CA, or Create throws.
    private static DateTimeOffset NotAfter => DateTimeOffset.UtcNow.AddHours(12);

    private static DateTimeOffset CaNotAfter => DateTimeOffset.UtcNow.AddDays(2);

    private static byte[] NewSerial()
    {
        var serial = RandomNumberGenerator.GetBytes(8);
        serial[0] &= 0x7f;
        return serial;
    }

    // An ephemeral key is not usable by Kestrel on every platform; a PFX round trip makes it so.
    private static X509Certificate2 Reimport(X509Certificate2 cert)
    {
        var pfx = cert.Export(X509ContentType.Pfx);
#if NET9_0_OR_GREATER
        return X509CertificateLoader.LoadPkcs12(pfx, null);
#else
        return new X509Certificate2(pfx);
#endif
    }
}

/// <summary>
/// Answers every <c>POST /oidc/v1/token</c> with a fixed response, and, when
/// given table JSON, every <c>GET /api/2.1/unity-catalog/tables/{table}</c> with it.
/// </summary>
public sealed class TokenEndpointFixture : IAsyncDisposable
{
    public string WorkspaceUrl { get; private set; } = string.Empty;

    /// <summary>Number of token requests received so far.</summary>
    public int RequestCount => Volatile.Read(ref _requestCount);

    /// <summary>Authorization header of the most recent token request.</summary>
    public string? LastAuthorization => Volatile.Read(ref _lastAuthorization);

    /// <summary>Parsed form of the most recent token request.</summary>
    public IReadOnlyDictionary<string, string>? LastForm => Volatile.Read(ref _lastForm);

    /// <summary>Table name of the most recent table request.</summary>
    public string? LastTableName => Volatile.Read(ref _lastTableName);

    /// <summary>Authorization header of the most recent table request.</summary>
    public string? LastTableAuthorization => Volatile.Read(ref _lastTableAuthorization);

    private readonly WebApplication _app;
    private IReadOnlyDictionary<string, string>? _lastForm;
    private int _requestCount;
    private string? _lastAuthorization;
    private string? _lastTableName;
    private string? _lastTableAuthorization;

    private TokenEndpointFixture(WebApplication app)
    {
        _app = app;
    }

    public static Task<TokenEndpointFixture> StartAsync(int statusCode, string body, Action<IFormCollection>? onRequest) =>
        StartAsync(statusCode, body, tableJson: null, onRequest: onRequest);

    public static async Task<TokenEndpointFixture> StartAsync(int statusCode, string body, string? tableJson = null,
        Action<IFormCollection>? onRequest = null)
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Loopback, 0, listenOptions =>
            {
                listenOptions.Protocols = HttpProtocols.Http1;
            });
        });

        var app = builder.Build();
        var fixture = new TokenEndpointFixture(app);
        app.MapPost("/oidc/v1/token", async context =>
        {
            var form = await context.Request.ReadFormAsync();
            onRequest?.Invoke(form);
            Volatile.Write(ref fixture._lastForm, form.ToDictionary(pair => pair.Key, pair => pair.Value.ToString()));
            Volatile.Write(ref fixture._lastAuthorization, context.Request.Headers.Authorization.ToString());
            Interlocked.Increment(ref fixture._requestCount);
            context.Response.StatusCode = statusCode;
            context.Response.ContentType = "application/json";
            await context.Response.WriteAsync(body);
        });
        if (tableJson is not null)
        {
            app.MapGet("/api/2.1/unity-catalog/tables/{table}", async (HttpContext context, string table) =>
            {
                Volatile.Write(ref fixture._lastTableName, table);
                Volatile.Write(ref fixture._lastTableAuthorization, context.Request.Headers.Authorization.ToString());
                context.Response.ContentType = "application/json";
                await context.Response.WriteAsync(tableJson);
            });
        }

        await app.StartAsync();

        fixture.WorkspaceUrl = app.Urls.FirstOrDefault()
            ?? throw new InvalidOperationException("No server URL was bound.");

        return fixture;
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}

/// <summary>
/// gRPC server interceptor that catches unhandled exceptions and converts them
/// to proper <see cref="RpcException"/> responses. Without this, ASP.NET Core
/// wraps unhandled exceptions as StatusCode.Unknown "Exception was thrown by handler."
/// which confuses the Rust SDK's error classification.
/// </summary>
internal sealed class ExceptionInterceptor : Interceptor
{
    public override async Task DuplexStreamingServerHandler<TRequest, TResponse>(
        IAsyncStreamReader<TRequest> requestStream,
        IServerStreamWriter<TResponse> responseStream,
        ServerCallContext context,
        DuplexStreamingServerMethod<TRequest, TResponse> continuation)
    {
        try
        {
            await continuation(requestStream, responseStream, context);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "Client disconnected"));
        }
        catch (IOException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "Client disconnected"));
        }
        catch (InvalidOperationException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "Client disconnected"));
        }
    }
}
