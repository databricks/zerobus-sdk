using System.Collections.Concurrent;
using System.Diagnostics;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class TokenExchangeIntegrationTests : IntegrationTestBase
{
    private const string TokenResponse = """{"access_token":"exchanged","token_type":"Bearer","expires_in":3600}""";

    [TestCase(false, false, null)]
    [TestCase(false, true, "workload-id")]
    [TestCase(true, false, "workload-id")]
    [TestCase(true, true, null)]
    public async Task FederationExchangesExternalTokenAndHonorsCache(bool asyncApi, bool cache, string? clientId)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var requests = new ConcurrentQueue<(string Subject, string ClientId, string Grant)>();
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, TokenResponse, form =>
            requests.Enqueue((form["subject_token"].ToString(), form["client_id"].ToString(), form["grant_type"].ToString())));
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("first"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("second"), MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls()
            .TokenCacheEnabled(cache).TokenRefreshBuffer(TimeSpan.Zero).Build();
        var calls = 0;
        string Supply()
        {
            Interlocked.Increment(ref calls);
            return "external";
        }
        Func<CancellationToken, Task<string>> asyncSupply = async _ => { await Task.Yield(); return Supply(); };
        var auth = asyncApi
            ? clientId is null ? StreamAuth.Federated(asyncSupply) : StreamAuth.Federated(asyncSupply, clientId)
            : clientId is null ? StreamAuth.Federated(Supply) : StreamAuth.Federated(Supply, clientId);
        for (int i = 0; i < 2; i++)
        {
            await using var stream = asyncApi
                ? await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions())
                : sdk.CreateJsonStream(new TableProperties(TestTableName), auth, CreateDefaultOptions());
            stream.IngestRecords(["{}", "{}"]);
            await stream.FlushAsync();
            var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
            Assert.That(headers["authorization"], Is.EqualTo("Bearer exchanged"));
        }
        Assert.That(calls, Is.EqualTo(cache ? 1 : 2));
        Assert.That(requests.Count, Is.EqualTo(calls));
        foreach (var request in requests)
        {
            Assert.That(request.Subject, Is.EqualTo("external"));
            Assert.That(request.ClientId, Is.EqualTo(clientId ?? ""));
            Assert.That(request.Grant, Is.EqualTo("urn:ietf:params:oauth:grant-type:token-exchange"));
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task HeadersAndPersonalAccessTokensReachTheServer(bool pat)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stream"), MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = pat ? StreamAuth.PersonalAccessToken("test_token") : StreamAuth.Headers(new AsyncProvider());
        if (pat && (NativeMethods.FfiFeatures() & 1UL) == 0)
        {
            var error = Assert.Throws<ZerobusException>(() => sdk.CreateJsonStream(new TableProperties(TestTableName), auth, CreateDefaultOptions()));
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.RawMessage, Does.Contain("without the 'pat-auth' feature"));
            return;
        }
        await using var stream = await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        await stream.FlushAsync();
        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers["authorization"], Is.EqualTo("Bearer test_token"));
    }

    // A cancel after a successful create: the cached token still serves the next create when
    // the cache is on; with the cache off, the next create fails without minting a token.
    [TestCase(true)]
    [TestCase(false)]
    public async Task CancelAfterFirstCreateFollowsTokenCache(bool cache)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, TokenResponse);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("first"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("second"), MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls()
            .TokenCacheEnabled(cache).Build();
        using var lifetime = new CancellationTokenSource();
        var auth = StreamAuth.Federated(_ => Task.FromResult("external"), lifetime.Token);
        await using (var first = await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        lifetime.Cancel();

        if (cache)
        {
            await using var second = await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions());
            second.IngestRecords(["{}"]);
            await second.FlushAsync();
            var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
            Assert.That(headers["authorization"], Is.EqualTo("Bearer exchanged"));
        }
        else
        {
            var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
                await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()));
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.RawMessage, Is.EqualTo(
                "Invalid argument: IdP token supplier error: The credential supplier was canceled.."));
        }
        Assert.That(endpoint.RequestCount, Is.EqualTo(1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CanceledSupplierIsTerminal(bool federated)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        await using var endpoint = await TokenEndpointFixture.StartAsync(200, TokenResponse);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var token = new CancellationToken(canceled: true);
        var auth = federated
            ? StreamAuth.Federated(_ => throw new AssertionException("Canceled supplier was invoked"), cancellationToken: token)
            : StreamAuth.Headers(new AsyncProvider(), token);
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
            await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo(federated
            ? "Invalid argument: IdP token supplier error: The credential supplier was canceled.."
            : "Invalid argument: Headers provider error: The credential supplier was canceled.."));
        Assert.That(endpoint.RequestCount, Is.Zero);
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    // A cancel while a stream is open: the reconnect the next flush needs fails
    // non-retryable before the provider is called again.
    [Test]
    public async Task CancelWhileStreamOpen_FailsRecoveryNonRetryableWithoutNewProviderCall()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var provider = new CountingHeadersProvider(new TestHeadersProvider().GetHeaders());
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("live"), MockResponses.RecordAckResponse(0),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.Unavailable, "reconnect"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var lifetime = new CancellationTokenSource();
        var options = CreateDefaultOptions() with
        {
            Recovery = true,
            RecoveryBackoff = TimeSpan.Zero,
            // Bounds the wait if a regression makes the reconnect hang instead of failing.
            FlushTimeout = TimeSpan.FromSeconds(5),
        };
        await using var stream = await sdk.CreateJsonStreamAsync(
            new TableProperties(TestTableName), StreamAuth.Headers(provider, lifetime.Token), options);
        stream.IngestRecords(["{}"]);
        await stream.FlushAsync();
        lifetime.Cancel();
        stream.IngestRecords(["{}"]);
        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync());
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Is.EqualTo(
            "Invalid argument: Headers provider error: The credential supplier was canceled.."));
        Assert.That(provider.CallCount, Is.EqualTo(1));
    }

    // TokenCacheIntegrationTests covers explicit buffers; this covers the default and zero.
    // A 20 s token caps the default 5-minute buffer at 10 s (half its lifetime), so a create
    // 11 s later re-exchanges with the default buffer and reuses the token with a zero buffer.
    // A stopwatch around the zero-buffer creates lets the test skip that assertion if a stalled
    // runner expires its token.
    [Test]
    public async Task ShortLivedToken_DefaultBufferCapsAtHalfLifetime_ZeroBufferWaitsForExpiry()
    {
        const string shortLived = """{"access_token":"exchanged","token_type":"Bearer","expires_in":20}""";
        await using var fixture = await MockServerFixture.StartAsync();
        await using var defaultEndpoint = await TokenEndpointFixture.StartAsync(200, shortLived);
        await using var zeroEndpoint = await TokenEndpointFixture.StartAsync(200, shortLived);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("default-1"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("zero-1"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("zero-2"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("default-2"), MockResponses.RecordAckResponse(0),
        ]);
        using var defaultSdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(defaultEndpoint.WorkspaceUrl).DisableTls().Build();
        using var zeroSdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(zeroEndpoint.WorkspaceUrl).DisableTls()
            .TokenRefreshBuffer(TimeSpan.Zero).Build();
        var auth = StreamAuth.Federated(() => "external");

        await using (var first = await defaultSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        var zeroAge = Stopwatch.StartNew();
        await using (var first = await zeroSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        await Task.Delay(TimeSpan.FromSeconds(11));
        var secondZero = await zeroSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions());
        zeroAge.Stop();
        await using (secondZero)
        {
            secondZero.IngestRecords(["{}"]);
            await secondZero.FlushAsync();
        }
        await using (var second = await defaultSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            second.IngestRecords(["{}"]);
            await second.FlushAsync();
        }

        Assert.That(defaultEndpoint.RequestCount, Is.EqualTo(2));
        if (zeroAge.Elapsed >= TimeSpan.FromSeconds(20))
            Assert.Ignore($"The zero-buffer token was {zeroAge.Elapsed} old, past its 20 s lifetime.");
        Assert.That(zeroEndpoint.RequestCount, Is.EqualTo(1));
    }

    private sealed class AsyncProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            cancellationToken.ThrowIfCancellationRequested();
            return new TestHeadersProvider().GetHeaders();
        }
    }
}
