using System.Collections.Concurrent;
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
            Assert.That(ex.RawMessage, Does.Contain("The credential supplier was canceled."));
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
        Assert.That(ex.RawMessage, Does.Contain("The credential supplier was canceled."));
        Assert.That(endpoint.RequestCount, Is.Zero);
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    // A token of 20 s has a default refresh window of 10 s (half its lifetime). The second
    // creates run 11 s after the first: the default side re-exchanges (about 9 s left), the
    // zero-buffer side reuses its token, and a 9.5 s buffer re-exchanges. Create the buffered
    // stream before zero-buffer so it doesn't eat into zero-buffer's slack. After the delay, run
    // zero-buffer first to protect its token from time spent on the other refreshes.
    [Test]
    public async Task ShortLivedTokenRefreshWindowFollowsTokenRefreshBuffer()
    {
        const string shortLived = """{"access_token":"exchanged","token_type":"Bearer","expires_in":20}""";
        await using var fixture = await MockServerFixture.StartAsync();
        await using var defaultEndpoint = await TokenEndpointFixture.StartAsync(200, shortLived);
        await using var zeroEndpoint = await TokenEndpointFixture.StartAsync(200, shortLived);
        await using var bufferedEndpoint = await TokenEndpointFixture.StartAsync(200, shortLived);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("default-1"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("buffered-1"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("zero-1"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("zero-2"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("default-2"), MockResponses.RecordAckResponse(0),
            MockResponses.CreateStreamResponse("buffered-2"), MockResponses.RecordAckResponse(0),
        ]);
        using var defaultSdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(defaultEndpoint.WorkspaceUrl).DisableTls().Build();
        using var zeroSdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(zeroEndpoint.WorkspaceUrl).DisableTls()
            .TokenRefreshBuffer(TimeSpan.Zero).Build();
        using var bufferedSdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(bufferedEndpoint.WorkspaceUrl).DisableTls()
            .TokenRefreshBuffer(TimeSpan.FromSeconds(9.5)).Build();
        var auth = StreamAuth.Federated(() => "external");

        await using (var first = await defaultSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        await using (var first = await bufferedSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        await using (var first = await zeroSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            first.IngestRecords(["{}"]);
            await first.FlushAsync();
        }
        await Task.Delay(TimeSpan.FromSeconds(11));
        await using (var second = await zeroSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            second.IngestRecords(["{}"]);
            await second.FlushAsync();
        }
        await using (var second = await defaultSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            second.IngestRecords(["{}"]);
            await second.FlushAsync();
        }
        await using (var second = await bufferedSdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()))
        {
            second.IngestRecords(["{}"]);
            await second.FlushAsync();
        }

        Assert.That(defaultEndpoint.RequestCount, Is.EqualTo(2));
        Assert.That(zeroEndpoint.RequestCount, Is.EqualTo(1));
        Assert.That(bufferedEndpoint.RequestCount, Is.EqualTo(2));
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
