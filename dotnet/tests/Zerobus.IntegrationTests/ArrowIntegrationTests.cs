using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ArrowIntegrationTests
{
    private static readonly Schema Schema = new Schema.Builder()
        .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
    private const string Table = "catalog.schema.table";
    private static readonly ArrowStreamConfigurationOptions Options = new()
    {
        Recovery = false,
        IpcCompression = ArrowIpcCompression.None,
        FlushTimeout = TimeSpan.FromMilliseconds(5000),
    };

    private static byte[] Batch(long id)
    {
        using var batch = new RecordBatch(Schema, [new Int64Array.Builder().Append(id).Build()], 1);
        using var bytes = new MemoryStream();
        using (var writer = new ArrowStreamWriter(bytes, Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return bytes.ToArray();
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task CreatesAndIngests(bool useAsync, bool oauth)
    {
        await using var flight = await FlightFixture.StartAsync();
        await using var token = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"test_token","token_type":"Bearer","expires_in":3600}""");
        using var sdk = flight.CreateSdk(token.WorkspaceUrl);
        var auth = oauth ? StreamAuth.OAuth("id", "secret") : StreamAuth.Headers(new TestHeadersProvider());
        using var stream = useAsync
            ? await sdk.CreateArrowStreamAsync(Table, Schema, auth, Options)
            : sdk.CreateArrowStream(Table, Schema, auth, Options);
        long last = -1;
        for (int i = 0; i < 3; i++)
            last = useAsync ? await stream.IngestIpcBatchAsync(Batch(i)) : stream.IngestIpcBatch(Batch(i));
        if (useAsync) await stream.FlushAsync(); else stream.Flush();
        if (useAsync) await stream.WaitForOffsetAsync(last); else stream.WaitForOffset(last);
        Assert.That(flight.Server.BatchesReceived, Is.EqualTo(3));
        Assert.That(flight.Server.RecordsReceived, Is.EqualTo(3));
        var stats = stream.GetStats();
        Assert.That(stats.RecordsInFlight, Is.Zero);
        Assert.That(stats.LastAcknowledgedOffset, Is.EqualTo(last));
        Assert.That(stats.LastError, Is.Null);
        if (useAsync) await stream.CloseAsync(); else stream.Close();
        Assert.That(useAsync ? await stream.IsClosedAsync() : stream.IsClosed(), Is.True);
        Assert.That(useAsync ? await stream.GetUnackedBatchesAsync() : stream.GetUnackedBatches(), Is.Empty);
        Assert.Throws<ZerobusException>(() => stream.IngestIpcBatch(Batch(4)));
        Assert.ThrowsAsync<ZerobusException>(async () => await stream.IngestIpcBatchAsync(Batch(4)));
    }

    [Test]
    public async Task DisposeSdkDuringAsyncCreateKeepsNativeSdkAlive()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer { ReadyGate = gate };
        await using var flight = await FlightFixture.StartAsync(server);
        var sdk = flight.CreateSdk();
        var create = sdk.CreateArrowStreamAsync(Table, Schema, StreamAuth.Headers(new TestHeadersProvider()), Options);
        await server.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        sdk.Dispose();
        gate.SetResult();
        await using var stream = await create.WaitAsync(TimeSpan.FromSeconds(5));
        await stream.IngestIpcBatchAsync(Batch(1));
        await stream.FlushAsync();
    }

    [Test]
    public async Task TerminalServerErrorKeepsUnackedBatches()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer { FailOnBatch = true, BatchGate = gate };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var stream = sdk.CreateArrowStream(Table, Schema, StreamAuth.Headers(new TestHeadersProvider()), Options);
        try
        {
            for (int i = 0; i < 3; i++) stream.IngestIpcBatch(Batch(i));
            gate.SetResult();
            Assert.Throws<ZerobusException>(() => stream.Flush());
            var batches = stream.GetUnackedBatches();
            try { Assert.That(batches.Sum(b => b.Length), Is.EqualTo(3)); }
            finally { foreach (var batch in batches) batch.Dispose(); }
            var asyncBatches = await stream.GetUnackedBatchesAsync();
            try { Assert.That(asyncBatches.Sum(b => b.Length), Is.EqualTo(3)); }
            finally { foreach (var batch in asyncBatches) batch.Dispose(); }
        }
        finally
        {
            stream.Dispose();
        }
    }

    [Test]
    public async Task RejectsPersonalAccessTokensBeforeConnecting()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        var auth = StreamAuth.PersonalAccessToken("test-token");
        var error = Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(Table, Schema, auth));
        var pending = sdk.CreateArrowStreamAsync(Table, Schema, auth);
        var asyncError = Assert.ThrowsAsync<ZerobusException>(async () => await pending);
        Assert.That(asyncError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(error!.RawMessage, Is.EqualTo("Arrow Flight does not support personal access tokens."));
        Assert.That(asyncError!.RawMessage, Is.EqualTo(error.RawMessage));
        Assert.That(flight.Server.Started.Task.IsCompleted, Is.False);
    }

    [Test]
    public async Task RejectsBadInputsBeforeNativeCreate()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        Assert.Throws<ArgumentException>(() => sdk.CreateArrowStream(Table, ReadOnlyMemory<byte>.Empty, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateArrowStream(Table, Schema, null!));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateArrowStream(null!, Schema, auth));
        Assert.Throws<ArgumentException>(() => sdk.CreateArrowStream("table\0x", Schema, auth));
        Assert.Throws<ArgumentNullException>(() => sdk.CreateArrowStream("table", (Schema)null!, auth));
        Assert.Throws<ArgumentOutOfRangeException>(() => sdk.CreateArrowStream(Table, Schema, auth, Options with { MaxInflightBatches = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => sdk.CreateArrowStream(Table, Schema, auth, Options with { IpcCompression = (ArrowIpcCompression)999 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => sdk.CreateArrowStream(Table, Schema, auth, Options with { DictionaryHandling = (ArrowDictionaryHandling)999 }));
        Assert.Throws<ArgumentNullException>(() => { _ = sdk.CreateArrowStreamAsync(Table, Schema, null!); });
        Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            _ = sdk.CreateArrowStreamAsync(Table, Schema, auth, Options with { MaxInflightBatches = 0 });
        });
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => { _ = sdk.CreateArrowStreamAsync(Table, Schema, auth); });
    }
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference FailedCreateProvider(ZerobusSdk sdk)
    {
        var provider = new TestHeadersProvider();
        var weak = new WeakReference(provider);
        Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(Table, Schema, StreamAuth.Headers(provider), Options));
        return weak;
    }

    [Test]
    public async Task FailedNativeCreateReleasesHeadersProvider()
    {
        await using var flight = await FlightFixture.StartAsync(new MockFlightServer { FailSetup = true });
        using var sdk = flight.CreateSdk();
        var weak = FailedCreateProvider(sdk);
        for (int i = 0; i < 20 && weak.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }
        Assert.That(weak.IsAlive, Is.False, "failed create retained headers provider");
    }

    [Test]
    public async Task CancellationBeforeSubmissionDoesNotChangeState()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var cancelled = new CancellationToken(canceled: true);
        Assert.That(sdk.CreateArrowStreamAsync(Table, Schema, auth, Options, cancelled).IsCanceled, Is.True);
        Assert.That(flight.Server.Started.Task.IsCompleted, Is.False);
        using var stream = sdk.CreateArrowStream(Table, Schema, auth, Options);
        using var batch = new RecordBatch(Schema, [new Int64Array.Builder().Append(42).Build()], 1);
        Assert.That(stream.IngestBatchAsync(batch, cancelled).IsCanceled, Is.True);
        Assert.That(stream.IngestIpcBatchAsync(Batch(1), cancelled).IsCanceled, Is.True);
        Assert.That(stream.WaitForOffsetAsync(0, cancelled).IsCanceled, Is.True);
        Assert.That(stream.FlushAsync(cancelled).IsCanceled, Is.True);
        Assert.That(stream.CloseAsync(cancelled).IsCanceled, Is.True);
        Assert.That(stream.IsClosedAsync(cancelled).IsCanceled, Is.True);
        Assert.That(stream.GetUnackedBatchesAsync(cancelled).IsCanceled, Is.True);
        Assert.That(sdk.RecreateArrowStreamAsync(stream, cancelled).IsCanceled, Is.True);
        Assert.That(stream.IsClosed(), Is.False);
        Assert.That(await stream.IngestBatchAsync(batch), Is.Zero);
        await stream.FlushAsync();
        Assert.That(flight.Server.BatchesReceived, Is.EqualTo(1));
    }

    [Test]
    public async Task CancelPendingFlushThenCloseDrainsAcceptedBatches()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer { BatchGate = gate };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var stream = sdk.CreateArrowStream(Table, Schema, StreamAuth.Headers(new TestHeadersProvider()), Options);
        using var cancellation = new CancellationTokenSource();
        for (int i = 0; i < 3; i++)
            await stream.IngestIpcBatchAsync(Batch(i));
        var pending = stream.FlushAsync(cancellation.Token);
        cancellation.Cancel();
        Assert.CatchAsync<OperationCanceledException>(async () => await pending);
        var close = stream.CloseAsync();
        Assert.That(close.IsCompleted, Is.False);
        Assert.That(stream.IngestIpcBatchAsync(Batch(3)).IsFaulted, Is.True);
        gate.SetResult();
        await close.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(server.BatchesReceived, Is.EqualTo(3));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeDoesNotMaskCloseFailure(bool useAsync)
    {
        await using var flight = await FlightFixture.StartAsync(new MockFlightServer { FailOnBatch = true });
        using var sdk = flight.CreateSdk();
        var stream = sdk.CreateArrowStream(Table, Schema, StreamAuth.Headers(new TestHeadersProvider()), Options);
        await stream.IngestIpcBatchAsync(Batch(1));
        Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync());
        if (useAsync) await stream.DisposeAsync(); else stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => { _ = stream.FlushAsync(); });
        Assert.Throws<ObjectDisposedException>(() => { _ = stream.IngestBatchAsync(null!); });
        await stream.DisposeAsync();
    }
}
