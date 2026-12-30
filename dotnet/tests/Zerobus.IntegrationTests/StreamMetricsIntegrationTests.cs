using System.Reflection;
using Grpc.Core;
using Databricks.Zerobus.Tests;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamMetricsIntegrationTests : IntegrationTestBase
{
    private const string Gauge = "zerobus.client.records.in_flight";
    private const string Errors = "zerobus.client.errors";
    private const string ReconnectsGauge = "zerobus.client.stream.reconnects";

    [TestCase(false, true)]
    [TestCase(true, true)]
    [TestCase(false, false)]
    [TestCase(true, false)]
    public async Task Gauge_ReportsInFlightThenRemovesClosedStream(bool createAsync, bool json)
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics"), MockResponses.RecordAckResponse(1, release: ack.Task)]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        using TypedZerobusStream stream = (createAsync, json) switch
        {
            (false, true) => sdk.CreateJsonStream(new TableProperties(table), auth, CreateDefaultOptions()),
            (true, true) => await sdk.CreateJsonStreamAsync(new TableProperties(table), auth, CreateDefaultOptions()),
            (false, false) => sdk.CreateProtoStream(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()),
            (true, false) => await sdk.CreateProtoStreamAsync(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()),
        };
        using var listener = new MetricListener(table, Gauge);
        // Release the ack before the stream is disposed, so a failed assert cannot hang the close.
        try
        {
            for (var i = 0; i < 2; i++)
            {
                if (stream is JsonZerobusStream jsonStream)
                    jsonStream.IngestRecord($"{{\"id\":{i}}}");
                else
                    ((ProtoZerobusStream)stream).IngestRecord(new[] { (byte)i });
            }
            listener.Collect();
            var inFlight = listener.Snapshot().Single();
            Assert.That(inFlight.Value, Is.EqualTo(2));
            Assert.That(inFlight.Tags["zerobus.stream.kind"], Is.EqualTo(json ? "json" : "proto"));
        }
        finally
        {
            ack.TrySetResult();
        }
        stream.Flush();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot().Single().Value, Is.Zero);
        stream.Close();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
    }

    [Test]
    public async Task ReconnectsGauge_ReportsReconnectThenRemovesClosedStream()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        // The close signal makes the stream reconnect; the replayed record is acked on the new stream.
        fixture.MockServer.InjectResponses(table,
        [
            MockResponses.CreateStreamResponse("first"),
            MockResponses.CloseStreamSignalResponse(0),
            MockResponses.CreateStreamResponse("second"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with
        {
            Recovery = true,
            RecoveryBackoff = TimeSpan.FromMilliseconds(10),
            StreamPausedMaxWaitTime = TimeSpan.Zero,
        };
        using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), options);
        using var listener = new MetricListener(table, ReconnectsGauge);

        stream.IngestRecord("{\"id\":0}");
        stream.Flush();

        Assert.That(stream.GetStats().Reconnects, Is.EqualTo(1));
        listener.Collect();
        var reconnects = listener.Snapshot().Single();
        Assert.That(reconnects.Value, Is.EqualTo(1));
        Assert.That(reconnects.Tags["zerobus.stream.kind"], Is.EqualTo("json"));
        stream.Close();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
    }

    [Test]
    public async Task FlushError_ReportsOnceWithKindAndCode()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics_error"), MockResponses.ErrorResponse(StatusCode.Internal, "failure")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        using var listener = new MetricListener(table, Errors);
        var lifetime = (StreamLifetime)stream.InnerStream.GetType()
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream.InnerStream)!;
        var rw = (ReaderWriterLockSlim)typeof(StreamLifetime)
            .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(lifetime)!;
        bool? lockHeld = null;
        // The listener runs after the stream released its lock, so it cannot deadlock a dispose.
        listener.OnMeasurement = () => lockHeld = rw.IsReadLockHeld || rw.IsWriteLockHeld;
        // One record: the mock fails on the first record, so a later ingest could fail and count too.
        stream.IngestRecord("{\"id\":0}");
        var ex = Assert.Throws<ZerobusException>(() => stream.Flush())!;
        Assert.That(lockHeld, Is.False);
        var errors = listener.Snapshot();
        Assert.That(errors, Has.Length.EqualTo(1));
        Assert.That(errors[0].Tags["zerobus.stream.kind"], Is.EqualTo("json"));
        Assert.That(errors[0].Tags["error.type"], Is.EqualTo(ex.ErrorCode.ToString()));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task SyncCallsOnClosedStream_CountOneErrorEach(bool json)
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table, [MockResponses.CreateStreamResponse("closed")]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        using TypedZerobusStream stream = json
            ? sdk.CreateJsonStream(new TableProperties(table), auth, CreateDefaultOptions())
            : sdk.CreateProtoStream(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions());
        stream.Close();
        using var listener = new MetricListener(table, Errors);
        var payload = new byte[] { 8, 1 };
        // Flush on a closed stream succeeds; FlushError_ReportsOnceWithKindAndCode covers a failed flush.
        var calls = new List<Action> { () => stream.WaitForOffset(0) };
        if (stream is JsonZerobusStream jsonStream)
            calls.AddRange([() => jsonStream.IngestRecord("{\"id\":1}"), () => jsonStream.IngestRecords(["{\"id\":1}"])]);
        else
        {
            var protoStream = (ProtoZerobusStream)stream;
            calls.AddRange([() => protoStream.IngestRecord(payload), () => protoStream.IngestRecord(payload.AsSpan()),
                () => protoStream.IngestRecords([payload])]);
        }
        for (var i = 0; i < calls.Count; i++)
        {
            Assert.Throws<ZerobusException>(() => calls[i](), $"call {i}");
            Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(i + 1), $"call {i}");
        }
    }

    [Test]
    public async Task Gauge_RecreatedStreamKeepsTableAndKind()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("source"), MockResponses.CreateStreamResponse("replacement"), MockResponses.RecordAckResponse(2)]);
        using var sdk = CreateDefaultSdk(fixture);
        var source = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        using var stream = sdk.RecreateStream(source);
        using var listener = new MetricListener(table, Gauge);
        for (var i = 0; i < 3; i++)
            stream.IngestRecord($"{{\"id\":{i}}}");
        stream.Flush();
        listener.Collect();
        var values = listener.Snapshot();
        Assert.That(values, Has.Length.EqualTo(1));
        Assert.That(values[0].Tags["zerobus.stream.kind"], Is.EqualTo("json"));
    }

    [Test]
    public async Task AvroStream_ReportsGaugeWithAvroKind([Values] bool createAsync)
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics_avro"), MockResponses.RecordAckResponse(1, release: ack.Task)]);
        using var sdk = CreateDefaultSdk(fixture);
        var properties = new TableProperties(table) { AvroSchema = AvroIntegrationTests.TestAvroSchema };
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        using var stream = createAsync
            ? await sdk.CreateAvroStreamAsync(properties, auth, CreateDefaultOptions())
            : sdk.CreateAvroStream(properties, auth, CreateDefaultOptions());
        using var listener = new MetricListener(table, Gauge);
        try
        {
            for (var i = 0; i < 2; i++)
                stream.IngestRecord(AvroTestDatum.Encode(i, "metrics"));
            listener.Collect();
            var inFlight = listener.Snapshot().Single();
            Assert.That(inFlight.Value, Is.EqualTo(2));
            Assert.That(inFlight.Tags["zerobus.stream.kind"], Is.EqualTo("avro"));
        }
        finally
        {
            ack.TrySetResult();
        }
        stream.Flush();
        stream.Close();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
    }

    [Test]
    public async Task AvroCallsOnClosedStream_CountOneErrorEach()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table, [MockResponses.CreateStreamResponse("metrics_avro_closed")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateAvroStream(new TableProperties(table) { AvroSchema = AvroIntegrationTests.TestAvroSchema },
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.Close();
        using var listener = new MetricListener(table, Errors);
        var datum = AvroTestDatum.Encode(1, "closed");
        var calls = new List<Func<Task>>
        {
            () => { stream.IngestRecord(datum); return Task.CompletedTask; },
            () => { stream.IngestRecord(datum.AsSpan()); return Task.CompletedTask; },
            () => { stream.IngestRecords([datum]); return Task.CompletedTask; },
            () => stream.IngestRecordAsync(datum),
            () => stream.IngestRecordsAsync([datum]),
        };
        for (var i = 0; i < calls.Count; i++)
        {
            Assert.ThrowsAsync<ZerobusException>(async () => await calls[i](), $"call {i}");
            var errors = listener.Snapshot();
            Assert.That(errors.Sum(m => m.Value), Is.EqualTo(i + 1), $"call {i}");
            Assert.That(errors.Select(m => m.Tags["zerobus.stream.kind"]).Distinct(), Is.EqualTo(new[] { "avro" }), $"call {i}");
        }
    }

    [Test]
    public async Task Gauge_RecreatedAvroStreamKeepsKind()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("source"), MockResponses.CreateStreamResponse("replacement"), MockResponses.RecordAckResponse(2)]);
        using var sdk = CreateDefaultSdk(fixture);
        var source = sdk.CreateAvroStream(new TableProperties(table) { AvroSchema = AvroIntegrationTests.TestAvroSchema },
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        using var stream = sdk.RecreateStream(source);
        using var listener = new MetricListener(table, Gauge);
        for (var i = 0; i < 3; i++)
            stream.IngestRecord(AvroTestDatum.Encode(i, "recreated"));
        stream.Flush();
        listener.Collect();
        var values = listener.Snapshot();
        Assert.That(values, Has.Length.EqualTo(1));
        Assert.That(values[0].Tags["zerobus.stream.kind"], Is.EqualTo("avro"));
    }
}
