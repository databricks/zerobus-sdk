using System.Diagnostics.Metrics;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamMetricsIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task Gauge_ReportsInFlightThenRemovesClosedStream()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics"), MockResponses.RecordAckResponse(1, delayMs: 500)]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        var values = new List<long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ZerobusMetrics.MeterName && i.Name == "zerobus.client.records.in_flight") l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            var found = false;
            foreach (var tag in tags) if (tag.Key == "zerobus.table" && Equals(tag.Value, table)) found = true;
            if (found) values.Add(value);
        });
        listener.Start();
        foreach (var record in new[] { "{\"id\":1}", "{\"id\":2}" }) stream.IngestRecord(record);
        listener.RecordObservableInstruments();
        Assert.That(values, Does.Contain(2));
        stream.Flush();
        values.Clear();
        listener.RecordObservableInstruments();
        Assert.That(values, Does.Contain(0));
        stream.Close();
        values.Clear();
        listener.RecordObservableInstruments();
        Assert.That(values, Is.Empty);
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
        var errors = new List<Dictionary<string, object?>>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ZerobusMetrics.MeterName && i.Name == "zerobus.client.errors") l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            var copy = tags.ToArray().ToDictionary(t => t.Key, t => t.Value);
            if (Equals(copy.GetValueOrDefault("zerobus.table"), table)) errors.Add(copy);
        });
        listener.Start();
        foreach (var record in new[] { "{\"id\":1}" }) stream.IngestRecord(record);
        var ex = Assert.Throws<ZerobusException>(() => stream.Flush())!;
        Assert.That(errors, Has.Count.EqualTo(1));
        Assert.That(errors[0]["zerobus.stream.kind"], Is.EqualTo("json"));
        Assert.That(errors[0]["error.type"], Is.EqualTo(ex.ErrorCode.ToString()));
    }
    [Test]
    public async Task Gauge_RecreatedStreamKeepsTableAndKind()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("source"), MockResponses.CreateStreamResponse("replacement"), MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var source = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        using var stream = sdk.RecreateStream(source);
        var values = new List<Dictionary<string, object?>>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ZerobusMetrics.MeterName && i.Name == "zerobus.client.records.in_flight") l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            var copy = tags.ToArray().ToDictionary(t => t.Key, t => t.Value);
            if (Equals(copy.GetValueOrDefault("zerobus.table"), table)) values.Add(copy);
        });
        listener.Start();
        foreach (var record in new[] { "{\"id\":1}" }) stream.IngestRecord(record);
        stream.Flush();
        listener.RecordObservableInstruments();
        Assert.That(values, Has.Count.EqualTo(1));
        Assert.That(values[0]["zerobus.stream.kind"], Is.EqualTo("json"));
    }

}
