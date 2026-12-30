using System.Diagnostics;
using Databricks.Zerobus.Native;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[NonParallelizable]
public class MultiplexedStreamIntegrationTests : IntegrationTestBase
{
    private static readonly StreamAuth Auth = StreamAuth.Headers(new TestHeadersProvider());

    [Test]
    public async Task JsonMux_NegativeIdsBatchesAndLifetime()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1)]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 34);
        var ids = new List<long>();
        for (var i = 0; i < 33; i++)
            ids.Add(stream.IngestRecord($"{{\"id\":{i}}}"));
        var batch = stream.IngestRecords(["{\"id\":33}", "{\"id\":34}"]);
        Assert.That(stream.IngestRecords([]), Is.Null);
        stream.Flush();

        Assert.That(ids[32], Is.LessThan(0));
        Assert.That(batch, Is.Not.Null.And.LessThan(0));
        stream.WaitForMessageId(ids[32]);
        Assert.That(() => stream.IngestRecord("{}\0ignored"), Throws.ArgumentException);
        Assert.That(() => stream.IngestRecords(["{}", null!]), Throws.InstanceOf<ArgumentNullException>()
            .With.Message.EqualTo("Batch record at index 1 is null. (Parameter 'records')"));
        Assert.That(() => stream.IngestRecords(["{}", "{}\0ignored"]), Throws.ArgumentException);
        stream.Close();
        Assert.That(stream.IsClosed(), Is.True);
        Assert.That(stream.GetUnackedRecords(), Is.Empty);
        Assert.That(() => stream.IngestRecords([]), Throws.InstanceOf<ZerobusException>());
        stream.Dispose();
        Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
    }

    [Test]
    public async Task JsonMux_AsyncCreateCallsAndRecovery()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            Enumerable.Range(0, 3).Select(i => MockResponses.RecordAckResponse(i)).ToList());
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), Auth, 1);

        // A null batch element faults its task the same way (see the unit tests too).
        Assert.That(async () => await stream.IngestRecordsAsync(["{}", null!]),
            Throws.InstanceOf<ArgumentNullException>());

        var ingests = new[] { stream.IngestRecordAsync("{}"), stream.IngestRecordAsync("{}") };
        var ids = await Task.WhenAll(ingests).WaitAsync(TimeSpan.FromSeconds(10));
        var batchId = await stream.IngestRecordsAsync(["{}", "{}"]).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(batchId, Is.Not.Null);
        Assert.That(await stream.IngestRecordsAsync([]), Is.Null);
        await AssertAsyncLifecycleAsync(stream, ids[0],
            async () => await stream.IngestRecordsAsync([]),
            async () => await stream.GetUnackedRecordsAsync(),
            async () => await stream.IngestRecordAsync("{}"));
    }

    [Test]
    public async Task JsonMux_AsyncRecoveryReturnsUnacknowledgedRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("async-recovery"),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "unused", 200),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), Auth, 1,
            new MultiplexedStreamOptions { Options = CreateDefaultOptions() });
        const string record = "{\"id\":7}";

        await stream.IngestRecordAsync(record).WaitAsync(TimeSpan.FromSeconds(10));
        // The same failure shape as the sync lane-failure test: the mock response
        // ends the lane's RPC, so the flush reports a retryable closed stream.
        Assert.That(async () => await stream.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10)),
            Throws.InstanceOf<ZerobusException>()
                .With.Property(nameof(ZerobusException.ErrorCode)).EqualTo(ZerobusErrorCode.StreamClosed)
                .And.Property(nameof(ZerobusException.GrpcCode)).EqualTo(13)
                .And.Property(nameof(ZerobusException.IsRetryable)).True);
        Assert.That(await stream.GetUnackedRecordsAsync(), Is.EqualTo(new[] { record }));
        await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task ProtoMux_AsyncCreateCallsAndRecovery()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            Enumerable.Range(0, 3).Select(i => MockResponses.RecordAckResponse(i)).ToList());
        using var sdk = CreateDefaultSdk(fixture);
        var stream = await sdk.CreateProtoMultiplexedStreamAsync(
            new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), Auth, 1);

        byte[][] records = [[0x08, 0x01], [0x08, 0x02]];
        var ids = await Task.WhenAll(records.Select(r => stream.IngestRecordAsync(r)))
            .WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(await stream.IngestRecordsAsync([records[0], []]), Is.Not.Null);
        await AssertAsyncLifecycleAsync(stream, ids[^1],
            async () => await stream.IngestRecordsAsync([]),
            async () => await stream.GetUnackedRecordsAsync());
    }

    // Shared tail of the async create-and-recovery tests (wait, flush, close, recovery, DisposeAsync).
    private static async Task AssertAsyncLifecycleAsync(
        TypedZerobusMultiplexedStream stream, long id,
        Func<Task> batchAfterClose,
        Func<Task<System.Collections.IEnumerable>> unacked,
        Func<Task>? singleAfterClose = null)
    {
        await stream.WaitForMessageIdAsync(id).WaitAsync(TimeSpan.FromSeconds(10));
        await stream.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await stream.CloseAsync().WaitAsync(TimeSpan.FromSeconds(10));
        if (singleAfterClose is not null)
            Assert.That(async () => await singleAfterClose(), ThrowsAfterClose());
        Assert.That(async () => await batchAfterClose(), ThrowsAfterClose());
        Assert.That(await unacked(), Is.Empty);
        await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(() => stream.IsClosed(), Throws.InstanceOf<ObjectDisposedException>());
    }

    // A call after a clean close fails with a non-retryable invalid-state error.
    private static NUnit.Framework.Constraints.IResolveConstraint ThrowsAfterClose() =>
        Throws.InstanceOf<ZerobusException>()
            .With.Property(nameof(ZerobusException.ErrorCode)).EqualTo(ZerobusErrorCode.InvalidState)
            .And.Property(nameof(ZerobusException.IsRetryable)).False;

    [Test]
    public async Task AsyncMethods_PreCanceledTokensDoNotReachNativeCalls()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Task[] calls = [stream.IngestRecordAsync("{}", cts.Token), stream.WaitForMessageIdAsync(1, cts.Token),
            stream.FlushAsync(cts.Token), stream.CloseAsync(cts.Token), stream.GetUnackedRecordsAsync(cts.Token)];
        foreach (var call in calls)
            Assert.That(call.IsCanceled, Is.True);
        Assert.That(stream.IsClosed(), Is.False);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);

        var create = sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), Auth, 1, cancellationToken: cts.Token);
        Assert.That(create.IsCanceled, Is.True);
        Assert.That(fixture.MockServer.GetActiveEphemeralStreamCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task CanceledAsyncFlushWait_DoesNotCancelNativeFlush()
    {
        var releaseAck = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.RecordAckResponse(0, release: releaseAck.Task)]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        await stream.IngestRecordAsync("{}").WaitAsync(TimeSpan.FromSeconds(10));
        using var cts = new CancellationTokenSource();
        var flush = stream.FlushAsync(cts.Token);
        Assert.That(flush.IsCompleted, Is.False);
        cts.Cancel();
        Assert.That(async () => await flush, Throws.InstanceOf<OperationCanceledException>());

        releaseAck.TrySetResult();
        await stream.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    // While a headers provider gates the async create, an SDK Dispose does not wait for
    // it, and canceling the create disposes the stream it delivers late.
    [TestCase(false)]
    [TestCase(true)]
    public async Task GatedAsyncCreate_SdkDisposeDoesNotWaitAndCancelDisposesLateStream(bool cancel)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var provider = new GatedHeadersProvider();
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        var create = sdk.CreateJsonMultiplexedStreamAsync(
            new TableProperties(TestTableName), StreamAuth.Headers(provider), 1,
            cancellationToken: cts.Token);
        await provider.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
#if DEBUG
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1), "the gated create holds the bridge");
#endif
        try
        {
            if (cancel)
            {
                cts.Cancel();
                Assert.That(async () => await create, Throws.InstanceOf<OperationCanceledException>());
            }
            else
            {
                await Task.Run(sdk.Dispose).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.That(create.IsCompleted, Is.False);
            }
        }
        finally { provider.Release(); }

        if (cancel)
        {
#if DEBUG
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (HeadersProviderBridge.LiveHandleCount(provider) > 0 && DateTime.UtcNow < deadline)
                await Task.Delay(20);
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero,
                "the stream created after cancellation was not freed");
#endif
        }
        else
        {
            var stream = await create.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Test]
    public async Task JsonMux_ConcurrentIngestsAndFlush()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            Enumerable.Range(0, 40).Select(i => MockResponses.RecordAckResponse(i)).ToList());
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 2);
        var ids = new System.Collections.Concurrent.ConcurrentBag<long>();
        Parallel.For(0, 40, i => ids.Add(stream.IngestRecord($"{{\"id\":{i}}}")));
        stream.Flush();
        Assert.That(ids, Has.Count.EqualTo(40));
        Assert.That(ids, Is.Unique);
        stream.Close();
    }

    [Test]
    public async Task Dispose_WaitsForAnInProgressWait()
    {
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.RecordAckResponse(0, release: ack.Task)]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        var id = stream.IngestRecord("{}");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiting = Task.Run(() => { entered.SetResult(); stream.WaitForMessageId(id); });
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(100);
        var dispose = Task.Run(stream.Dispose);
        try
        {
            await Task.Delay(100);
            Assert.That(waiting.IsCompleted, Is.False);
            Assert.That(dispose.IsCompleted, Is.False);
        }
        finally { ack.TrySetResult(); }
        await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        await dispose.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(() => stream.IngestRecord("{}"), Throws.InstanceOf<ObjectDisposedException>());
    }

    [Test]
    public async Task ProtoMux_UsesDescriptorSliceAndSnapshotsUnackedRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        byte[] descriptor = [0x07, .. TestDescriptor.CreateTestDescriptorProto(), 0x07];
        var table = new TableProperties(TestTableName, descriptor.AsMemory(1, descriptor.Length - 2));
        var options = new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(100) },
        };
        var stream = sdk.CreateProtoMultiplexedStream(table, Auth, 1, options);
        byte[] payload = [0xff, 0x08, 0x01, 0xff];
        stream.IngestRecord(payload.AsSpan(1, 2));
        stream.IngestRecords([[0x08, 0x02], []]);
        Assert.That(stream.IngestRecords([]), Is.Null);
        var records = Enumerable.Range(0, NativeInterop.SmallProtoBatchMaxRecords + 1).Select(i => new byte[] { 0x08, (byte)(i % 128) }).ToArray();
        Assert.That(stream.IngestRecords(records), Is.Not.Null);
        Assert.That(await stream.IngestRecordsAsync(records), Is.Not.Null);
        var expected = new byte[][] { [0x08, 0x01], [0x08, 0x02], [] }.Concat(records).Concat(records).ToArray();
        Assert.That(stream.GetUnackedRecords().Select(x => x.ToArray()), Is.EqualTo(expected));
        Assert.That(stream.GetUnackedRecords().Select(x => x.ToArray()), Is.EqualTo(expected));
        Assert.That(() => stream.Dispose(), Throws.Nothing);
    }

    [TestCase("oauth", "Bearer token-value")]
    [TestCase("headers", "Bearer test_token")]
    [TestCase("pat", "Bearer pat-value")]
    [TestCase("federated", "Bearer token-value")]
    public async Task Mux_AuthKindsSendExpectedHeaders(string kind, string expected)
    {
        await using var endpoint = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"token-value","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = kind switch
        {
            "oauth" => StreamAuth.OAuth("id", "secret"),
            "headers" => StreamAuth.Headers(new TestHeadersProvider()),
            "pat" => StreamAuth.PersonalAccessToken("pat-value"),
            _ => StreamAuth.Federated(() => "idp-token"),
        };
        using var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), auth, 1);
        stream.IngestRecord("{}");
        stream.Flush();
        Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName),
            Does.ContainKey("authorization").WithValue(expected));
        if (kind == "federated")
            Assert.That(endpoint.LastForm!, Does.ContainKey("subject_token").WithValue("idp-token"));
    }

    [Test]
    public async Task JsonMux_LaneFailureRetainsExactUnackedRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // The lane fails only after both submissions, so neither can race the failure.
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("lane-0"),
            new MockResponse
            {
                Type = MockResponseType.Error,
                GrpcStatusCode = StatusCode.PermissionDenied,
                GrpcMessage = "unused",
                WaitForSignal = fail.Task,
            },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = new MultiplexedStreamOptions { Options = CreateDefaultOptions() };
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1, options);
        string[] records = ["{\"id\":0}", "{\"név\":\"Łódź 😀\"}", "{\"日本\":\"語\"}"];
        try
        {
            stream.IngestRecord(records[0]);
            stream.IngestRecords(records[1..]);
        }
        finally
        {
            fail.TrySetResult();
        }
        // The real failure shape of this scenario: the mock response ends the
        // lane's RPC, so the flush reports a closed stream, retryable, with the
        // mock's stop message and the transport's InternalError status.
        Assert.That(stream.Flush, Throws.InstanceOf<ZerobusException>()
            .With.Property(nameof(ZerobusException.ErrorCode)).EqualTo(ZerobusErrorCode.StreamClosed)
            .And.Property(nameof(ZerobusException.GrpcCode)).EqualTo(13)
            .And.Property(nameof(ZerobusException.IsRetryable)).True
            .And.Property(nameof(ZerobusException.RawMessage)).Contains("mock response indicated stop"));
        Assert.That(stream.IsClosed(), Is.True);
        Assert.That(stream.GetUnackedRecords(), Is.EqualTo(records));
        Assert.That(stream.GetUnackedRecords(), Is.EqualTo(records));
        AssertDisposeTracesCloseError(stream);
    }

    // A close failure is reported once across Close and CloseAsync: once a caller
    // has received it, a later close call succeeds without a new native close.
    [TestCase("closeThenCloseAsync")]
    [TestCase("closeAsyncThenCloseAsync")]
    [TestCase("closeAsyncThenClose")]
    public async Task Mux_CloseFailureIsReportedOnceAcrossCloseCalls(string order)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("lane-0"),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "unused", 200),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1,
            new MultiplexedStreamOptions { Options = CreateDefaultOptions() });
        // The mock's error response ends the sub-stream's RPC, so the close fails.
        stream.IngestRecord("{\"id\":0}");
        if (order != "closeThenCloseAsync")
            Assert.That(async () => await stream.CloseAsync().WaitAsync(TimeSpan.FromSeconds(10)),
                Throws.InstanceOf<ZerobusException>());
        else
            Assert.That(stream.Close, Throws.InstanceOf<ZerobusException>());
        if (order != "closeAsyncThenClose")
            Assert.That(async () => await stream.CloseAsync().WaitAsync(TimeSpan.FromSeconds(10)), Throws.Nothing);
        else
            Assert.That(stream.Close, Throws.Nothing);
        Assert.That(stream.IsClosed(), Is.True);
        Assert.That(() => stream.Dispose(), Throws.Nothing);
    }

    [Test]
    public void Create_ValidatesInputsBeforeCallingNative()
    {
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1").DisableTls().Build();
        var table = new TableProperties(TestTableName);
        Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 0), Throws.InstanceOf<ArgumentOutOfRangeException>());
        Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 65), Throws.InstanceOf<ArgumentOutOfRangeException>());
        Assert.That(() => sdk.CreateJsonMultiplexedStream(new TableProperties(" "), Auth, 1), Throws.ArgumentException);
        Assert.That(() => sdk.CreateJsonMultiplexedStream(new TableProperties("a\0b"), Auth, 1), Throws.ArgumentException);
        Assert.That(() => sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName, new byte[] { 1 }), Auth, 1), Throws.ArgumentException);
        Assert.That(() => sdk.CreateProtoMultiplexedStream(table, Auth, 1), Throws.ArgumentException);
        var tooSmallInflight = new MultiplexedStreamOptions
        {
            Options = StreamConfigurationOptions.Default with { MaxInflightRequests = 1 },
        };
#if DEBUG
        NativeInterop.BeforeDefaultConfigCallForTest = () => throw new InvalidOperationException("default config called");
        try
        {
            Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 2, tooSmallInflight), Throws.ArgumentException);
        }
        finally { NativeInterop.BeforeDefaultConfigCallForTest = null; }
#else
        Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 2, tooSmallInflight), Throws.ArgumentException);
#endif
        Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 1,
            new MultiplexedStreamOptions { Options = StreamConfigurationOptions.Default with { AckCallback = new Ack() } }),
            Throws.ArgumentException.With.Message.Contains("MultiplexedStreamOptions.AckCallback"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream(table, Auth, 1,
            new MultiplexedStreamOptions { Options = StreamConfigurationOptions.Default with { FlushTimeout = TimeSpan.FromMilliseconds(-1) } }), Throws.InstanceOf<ArgumentOutOfRangeException>());
    }

    [Test]
    public void Create_AllAuthKindsReachNativeAndReleaseBridgesOnFailure()
    {
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1").DisableTls().Build();
        var provider = new TestHeadersProvider();
        Func<string> supplier = () => "idp-token";
        StreamAuth[] auths = [StreamAuth.Headers(provider), StreamAuth.Federated(supplier)];
        var invalidDescriptor = new TableProperties(TestTableName, new byte[] { 0xff, 0xff });
        foreach (var auth in auths)
            Assert.That(() => sdk.CreateProtoMultiplexedStream(invalidDescriptor, auth, 1), Throws.InstanceOf<ZerobusException>());
#if DEBUG
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
        NativeInterop.BeforeStreamAuthCreateCallForTest = () => throw new InvalidOperationException("before entry");
        try
        {
            Assert.That(() => sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), StreamAuth.Headers(provider), 1), Throws.InvalidOperationException);
            Assert.That(() => sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), StreamAuth.Federated(supplier), 1), Throws.InvalidOperationException);
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
            Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
        }
        finally { NativeInterop.BeforeStreamAuthCreateCallForTest = null; }
#endif
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Mux_HeadersProviderCannotCloseOrDisposeAStream(bool callClose)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new GuardingHeadersProvider { Call = callClose ? s => s.Close() : s => s.Dispose() };
        // The provider runs while the second create opens its sub-stream; it acts
        // on this open mux stream, which must survive the rejected call.
        var target = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        provider.Target = target;
        using var stream = sdk.CreateJsonMultiplexedStream(
            new TableProperties(TestTableName), StreamAuth.Headers(provider), 1);

        var caught = provider.Caught;
        Assert.That(caught, Is.Not.Null, callClose ? "Close" : "Dispose");
        Assert.That(caught!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(caught.IsRetryable, Is.False);
        Assert.That(caught.RawMessage, Is.EqualTo(MultiplexedCallbackScope.BlockingMessage));
        Assert.That(target.IsClosed(), Is.False);

        // The target stream stayed open and usable, and a normal Dispose works.
        target.IngestRecord("{}");
        target.Flush();
        Assert.That(target.IsClosed(), Is.False);
        Assert.That(() => target.Dispose(), Throws.Nothing);
    }

    // Only the mux headers provider is a covered callback. A mux Dispose from an
    // ordinary stream's headers provider is not rejected: it closes and frees the mux.
    [Test]
    public async Task OrdinaryHeadersProvider_CanDisposeAMuxStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var target = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        target.IngestRecord("{}");
        var provider = new DisposingHeadersProvider { Target = target };
        var create = Task.Run(() => sdk.CreateJsonStream(
            new TableProperties(TestTableName), StreamAuth.Headers(provider)));
        using var stream = await create.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(provider.Caught, Is.Null);
        Assert.That(() => target.IngestRecord("{}"), Throws.TypeOf<ObjectDisposedException>());
        Assert.That(() => target.Dispose(), Throws.Nothing);
    }

    // A mux Dispose from an ordinary ack callback is rejected before it reaches
    // native code, so the mux is not freed while it is still open.
    [Test]
    public async Task OrdinaryAckCallback_CannotDisposeAMuxStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var target = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        var callback = new DisposingAckCallback { Target = target };
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), Auth,
            CreateDefaultOptions() with { AckCallback = callback });
        stream.IngestRecord("{}");
        stream.Flush();

        var outcome = await callback.Outcome.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That(outcome, Is.TypeOf<ZerobusException>());
        var caught = (ZerobusException)outcome!;
        Assert.That(caught.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(caught.IsRetryable, Is.False);
        Assert.That(caught.RawMessage, Is.EqualTo(MultiplexedCallbackScope.BlockingMessage));

        // The mux stayed open and usable, and a normal Dispose works.
        Assert.That(target.IsClosed(), Is.False);
        target.IngestRecord("{}");
        target.Flush();
        Assert.That(() => target.Dispose(), Throws.Nothing);
    }

    // The provider awaits before it acts, so the call runs on a pool thread after
    // the headers callback started. The guard must still reject it.
    [TestCase(true)]
    [TestCase(false)]
    public async Task Mux_AsyncHeadersProviderAfterAwait_CannotCloseOrDisposeAStream(bool callClose)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new AwaitingGuardingHeadersProvider
        {
            Call = callClose ? s => s.Close() : s => s.Dispose(),
            Sdk = sdk,
            Table = TestTableName,
        };
        var target = sdk.CreateJsonMultiplexedStream(new TableProperties(TestTableName), Auth, 1);
        provider.Target = target;
        // Run the create on its own task, so a deadlock fails this test at the
        // timeout instead of hanging it.
        var create = Task.Run(() => sdk.CreateJsonMultiplexedStream(
            new TableProperties(TestTableName), StreamAuth.Headers(provider), 1));
        using var stream = await create.WaitAsync(TimeSpan.FromSeconds(30));

        var caught = provider.Caught;
        Assert.That(caught, Is.Not.Null, callClose ? "Close" : "Dispose");
        Assert.That(caught!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(caught.IsRetryable, Is.False);
        Assert.That(caught.RawMessage, Is.EqualTo(MultiplexedCallbackScope.BlockingMessage));
        Assert.That(provider.CreateCaught, Is.Not.Null, "sync create");
        Assert.That(provider.CreateCaught!.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(target.IsClosed(), Is.False);

        // The target stream stayed open and usable: ingest, flush and close work.
        target.IngestRecord("{}");
        target.Flush();
        Assert.That(() => target.Close(), Throws.Nothing);
        Assert.That(target.IsClosed(), Is.True);
        Assert.That(() => target.Dispose(), Throws.Nothing);
    }

    // A task the headers provider starts (Task.Run) must not inherit the callback
    // guard: after the create finished, its blocking mux call runs normally
    // instead of being rejected as BlockingInAckCallback.
    [Test]
    public async Task Mux_TaskStartedByHeadersProvider_CanMakeBlockingCallsAfterTheScopeEnds()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new TaskStartingHeadersProvider { Gate = gate };
        using var stream = sdk.CreateJsonMultiplexedStream(
            new TableProperties(TestTableName), StreamAuth.Headers(provider), 1);

        // The create returned, so the callback scope has ended. Ingest, then
        // release the task: its Flush must run, not be rejected.
        provider.Target = stream;
        stream.IngestRecord("{}");
        gate.TrySetResult();
        await provider.Background.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That(provider.Caught, Is.Null, "the background task's Flush must not be rejected");
        Assert.That(stream.GetUnackedRecords(), Is.Empty);
    }

    // Dispose logs a close error through Trace instead of throwing it.
    private static void AssertDisposeTracesCloseError(TypedZerobusMultiplexedStream stream)
    {
        var listener = new LineListener();
        Trace.Listeners.Add(listener);
        try { Assert.That(stream.Dispose, Throws.Nothing); }
        finally { Trace.Listeners.Remove(listener); }
        Assert.That(listener.Lines, Has.Some.Contains("multiplexed stream close during Dispose failed"));
    }

    private sealed class LineListener : TraceListener
    {
        internal readonly System.Collections.Concurrent.ConcurrentQueue<string> Lines = new();
        public override void Write(string? message) { }
        public override void WriteLine(string? message) => Lines.Enqueue(message ?? "");
    }

    private sealed class GatedHeadersProvider : IHeadersProvider
    {
        private readonly ManualResetEventSlim _release = new();
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IDictionary<string, string> GetHeaders()
        {
            Entered.TrySetResult();
            _release.Wait();
            return new TestHeadersProvider().GetHeaders();
        }
        public void Release() => _release.Set();
    }

    private sealed class Ack : IAckCallback
    {
        public void OnAck(long offset) { }
        public void OnError(long offset, string errorMessage) { }
    }

    // A headers provider that makes a blocking multiplexed call on a mux stream
    // while it runs, records the rejection, and still returns valid headers.
    // Disposes a mux from its first ack and records the outcome.
    private sealed class DisposingAckCallback : IAckCallback
    {
        internal TypedZerobusMultiplexedStream Target = null!;
        internal readonly TaskCompletionSource<Exception?> Outcome =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnAck(long offset)
        {
            try
            {
                Target.Dispose();
                Outcome.TrySetResult(null);
            }
            catch (Exception ex) { Outcome.TrySetResult(ex); }
        }

        public void OnError(long offset, string message) { }
    }

    private sealed class AwaitingGuardingHeadersProvider : IHeadersProvider
    {
        internal Action<TypedZerobusMultiplexedStream>? Call;
        internal TypedZerobusMultiplexedStream? Target;
        internal ZerobusException? Caught;
        internal ZerobusSdk? Sdk;
        internal string Table = "";
        internal ZerobusException? CreateCaught;

        public IDictionary<string, string> GetHeaders() => Headers();

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            // The continuation after this await runs on a pool thread.
            await Task.Yield();
            var target = Target;
            if (target is not null)
            {
                Assert.That(() => target.IsClosed(), Throws.Nothing);
                try { Call!(target); }
                catch (ZerobusException ex) { Caught = ex; }
                // An ordinary sync create after the await is rejected too.
                try
                {
                    Sdk!.CreateJsonStream(new TableProperties(Table), StreamAuth.Headers(new TestHeadersProvider()))
                        .Dispose();
                }
                catch (ZerobusException ex) { CreateCaught = ex; }
            }
            return Headers();
        }

        private static Dictionary<string, string> Headers() => new()
        {
            ["authorization"] = "Bearer test_token",
            ["x-databricks-zerobus-table-name"] = "test_table",
        };
    }

    // A headers provider that starts a background task inside the callback scope. The
    // task waits on a gate, then calls Flush after the create; the scope must not reject it.
    private sealed class TaskStartingHeadersProvider : IHeadersProvider
    {
        internal TaskCompletionSource Gate = null!;
        internal TypedZerobusMultiplexedStream Target = null!;
        internal Task Background { get; private set; } = Task.CompletedTask;
        internal Exception? Caught;

        public IDictionary<string, string> GetHeaders()
        {
            // Started inside the flowing scope, so the task captures its AsyncLocal.
            Background = Task.Run(async () =>
            {
                try
                {
                    await Gate.Task.ConfigureAwait(false);
                    Target.Flush();
                }
                catch (Exception ex) { Caught = ex; }
            });
            return new Dictionary<string, string>
            {
                ["authorization"] = "Bearer test_token",
                ["x-databricks-zerobus-table-name"] = "test_table",
            };
        }
    }

    private sealed class DisposingHeadersProvider : IHeadersProvider
    {
        internal TypedZerobusMultiplexedStream? Target;
        internal Exception? Caught;

        public IDictionary<string, string> GetHeaders()
        {
            try { Interlocked.Exchange(ref Target, null)?.Dispose(); }
            catch (Exception ex) { Caught = ex; }
            return new TestHeadersProvider().GetHeaders();
        }
    }

    private sealed class GuardingHeadersProvider : IHeadersProvider
    {
        internal Action<TypedZerobusMultiplexedStream>? Call;
        internal TypedZerobusMultiplexedStream? Target;
        internal ZerobusException? Caught;

        public IDictionary<string, string> GetHeaders()
        {
            var target = Target;
            if (target is not null)
            {
                // IsClosed stays allowed from a headers provider.
                Assert.That(() => target.IsClosed(), Throws.Nothing);
                try { Call!(target); }
                catch (ZerobusException ex) { Caught = ex; }
            }
            return new Dictionary<string, string>
            {
                ["authorization"] = "Bearer test_token",
                ["x-databricks-zerobus-table-name"] = "test_table",
            };
        }
    }
}
