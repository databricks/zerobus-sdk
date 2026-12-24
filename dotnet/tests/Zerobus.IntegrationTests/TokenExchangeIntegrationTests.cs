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
        var auth = asyncApi
            ? StreamAuth.FederatedAsync(async _ => { await Task.Yield(); return Supply(); }, clientId)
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
        var auth = pat ? StreamAuth.PersonalAccessToken("test_token") : StreamAuth.HeadersAsync(new AsyncProvider());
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
            ? StreamAuth.FederatedAsync(_ => throw new AssertionException("Canceled supplier was invoked"), cancellationToken: token)
            : StreamAuth.HeadersAsync(new AsyncProvider(), token);
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
            await sdk.CreateJsonStreamAsync(new TableProperties(TestTableName), auth, CreateDefaultOptions()));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("The credential supplier was canceled."));
        Assert.That(endpoint.RequestCount, Is.Zero);
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    private sealed class AsyncProvider : IAsyncHeadersProvider
    {
        public async Task<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken)
        {
            await Task.Yield();
            cancellationToken.ThrowIfCancellationRequested();
            return new TestHeadersProvider().GetHeaders();
        }
    }
}
