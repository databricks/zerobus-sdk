using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ArrowRecreateTests
{
    private static readonly Schema Schema = new Schema.Builder()
        .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
    private const string Table = "catalog.schema.table";
    private static readonly ArrowStreamConfigurationOptions Options = new()
    {
        IpcCompression = ArrowIpcCompression.None,
        Recovery = false,
        FlushTimeout = TimeSpan.FromMilliseconds(5000),
    };

    private static RecordBatch Batch(long value) =>
        new(Schema, [new Int64Array.Builder().Append(value).Build()], 1);

    private static ZerobusArrowStream Create(ZerobusSdk sdk) =>
        sdk.CreateArrowStream(Table, Schema, StreamAuth.Headers(new TestHeadersProvider()), Options);

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task ReplaysEveryUnackedBatchAndSupportsEitherDisposeOrder(bool useAsync, bool disposeOldFirst)
    {
        var values = new ConcurrentQueue<long>();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer
        {
            BatchGate = gate,
            FailOnBatch = true,
            OnBatch = batch => values.Enqueue(((Int64Array)batch.Column(0)).GetValue(0)!.Value),
        };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        var old = Create(sdk);
        for (int i = 0; i < 3; i++)
        {
            using var batch = Batch(i);
            if (useAsync) await old.IngestBatchAsync(batch); else old.IngestBatch(batch);
        }
        gate.SetResult();
        Assert.Throws<ZerobusException>(() => old.Flush());
        var unacked = old.GetUnackedBatches();
        try { Assert.That(unacked.Length, Is.EqualTo(3)); }
        finally { foreach (var batch in unacked) batch.Dispose(); }
        server.FailOnBatch = false;
        var replacement = useAsync ? await sdk.RecreateArrowStreamAsync(old) : sdk.RecreateArrowStream(old);
        if (disposeOldFirst) { old.Dispose(); }
        if (useAsync) await replacement.FlushAsync(); else replacement.Flush();
        Assert.That(values.ToArray().TakeLast(3), Is.EqualTo(new long[] { 0, 1, 2 }));
        replacement.Dispose();
        if (!disposeOldFirst) { old.Dispose(); }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecreatingTheSameSourceReplaysItsSnapshotOnlyOnce(bool competingAsync)
    {
        var received = new ConcurrentQueue<long>();
        var server = new MockFlightServer { FailOnBatch = true };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var source = Create(sdk);
        using (var batch = Batch(42)) source.IngestBatch(batch);
        Assert.Throws<ZerobusException>(source.Flush);

        server.FailOnBatch = false;
        server.OnBatch = batch => received.Enqueue(((Int64Array)batch.Column(0)).GetValue(0)!.Value);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.ReadyGate = ready;
        var pending = competingAsync ? Task.Run(() => sdk.RecreateArrowStream(source)) : sdk.RecreateArrowStreamAsync(source);
        try
        {
            await server.SecondStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var competing = competingAsync ? sdk.RecreateArrowStreamAsync(source) : Task.Run(() => sdk.RecreateArrowStream(source));
            var error = Assert.ThrowsAsync<ZerobusException>(async () => await competing.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(error!.RawMessage, Does.Contain("recreation is already in progress"));
        }
        finally { ready.TrySetResult(); }

        using var replacement = await pending.WaitAsync(TimeSpan.FromSeconds(10));
        await replacement.FlushAsync();
        var duplicate = competingAsync
            ? Assert.ThrowsAsync<ZerobusException>(async () => await sdk.RecreateArrowStreamAsync(source))
            : Assert.Throws<ZerobusException>(() => sdk.RecreateArrowStream(source));
        Assert.That(duplicate!.RawMessage, Does.Contain("stream has already been recreated"));
        Assert.That(received.ToArray(), Is.EqualTo(new long[] { 42 }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task FailedRecreationCanRetryTheSameSource(bool retryAsync)
    {
        var server = new MockFlightServer { FailOnBatch = true };
        await using var flight = await FlightFixture.StartAsync(server);
        using var sdk = flight.CreateSdk();
        using var source = Create(sdk);
        using (var batch = Batch(42)) source.IngestBatch(batch);
        Assert.Throws<ZerobusException>(source.Flush);

        server.FailSetup = true;
        var error = retryAsync
            ? Assert.Throws<ZerobusException>(() => sdk.RecreateArrowStream(source))
            : Assert.ThrowsAsync<ZerobusException>(async () => await sdk.RecreateArrowStreamAsync(source));
        Assert.That(error!.RawMessage, Does.Contain("injected setup failure"));
        server.FailSetup = false;
        server.FailOnBatch = false;
        var received = new ConcurrentQueue<long?>();
        server.OnBatch = batch => received.Enqueue(((Int64Array)batch.Column(0)).GetValue(0));
        using var replacement = retryAsync ? await sdk.RecreateArrowStreamAsync(source) : sdk.RecreateArrowStream(source);
        await replacement.FlushAsync();
        Assert.That(received, Is.EqualTo(new long[] { 42 }));
    }

    [Test]
    public async Task AsyncRecreateKeepsSdkAndSourceAliveDuringDispose()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var server = new MockFlightServer();
        await using var flight = await FlightFixture.StartAsync(server);
        var sdk = flight.CreateSdk();
        var source = Create(sdk);
        using (var batch = Batch(1)) await source.IngestBatchAsync(batch);
        await source.FlushAsync();
        await source.CloseAsync();
        server.ReadyGate = gate;
        var pending = sdk.RecreateArrowStreamAsync(source);
        await server.SecondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        sdk.Dispose();
        var disposing = source.DisposeAsync().AsTask();
        Assert.That(disposing.IsCompleted, Is.False);
        gate.SetResult();
        using var replacement = await pending.WaitAsync(TimeSpan.FromSeconds(5));
        await disposing.WaitAsync(TimeSpan.FromSeconds(5));
        using (var batch = Batch(2)) await replacement.IngestBatchAsync(batch);
        await replacement.FlushAsync();
    }

    [Test]
    public async Task RecreateFailureAfterNativeSuccessFreesReplacement()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        using var source = Create(sdk);
        source.Close();
        int releases = 0;
        IntPtr returned = IntPtr.Zero;
        var error = Assert.Throws<InvalidOperationException>(() => sdk.RecreateArrowStreamCore(source,
            (replacement, ptr) =>
            {
                returned = ptr;
                replacement.Initialize(ptr);
                throw new InvalidOperationException("injected after native success");
            },
            ptr => { NativeInterop.ArrowFree(ptr); Interlocked.Increment(ref releases); }));
        Assert.That(error!.Message, Is.EqualTo("injected after native success"));
        Assert.That(returned, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(releases, Is.EqualTo(1));
    }

    [Test]
    public async Task RejectsNullAndDisposedSource()
    {
        await using var flight = await FlightFixture.StartAsync();
        using var sdk = flight.CreateSdk();
        Assert.Throws<ArgumentNullException>(() => sdk.RecreateArrowStream(null!));
        Assert.ThrowsAsync<ArgumentNullException>(async () => await sdk.RecreateArrowStreamAsync(null!));
        var source = Create(sdk);
        source.Dispose();
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateArrowStream(source));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.RecreateArrowStreamAsync(source));
    }
}
