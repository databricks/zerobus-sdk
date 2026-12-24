using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture, Parallelizable(ParallelScope.Children)]
public class PayloadLimitIntegrationTests : IntegrationTestBase
{
    private static StreamAuth Auth => StreamAuth.Headers(new TestHeadersProvider());

    private static async Task<MockServerFixture> StartAsync()
    {
        var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("payload-limit"),
            MockResponses.RecordAckResponse(0),
        ]);
        return fixture;
    }

    private static void AssertOversize(ZerobusException error)
    {
        Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(error.IsRetryable, Is.False);
    }

    [Test]
    public async Task ZeroLimitFailsAtStreamCreation()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { MaxIngestPayloadBytes = 0 };
        Assert.Throws<ArgumentOutOfRangeException>(() => sdk.CreateJsonStream(new TableProperties(TestTableName), Auth, options));
        var descriptor = TestDescriptor.CreateTestDescriptorProto();
        foreach (var token in new[] { CancellationToken.None, new CancellationToken(canceled: true) })
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _ =
                sdk.CreateProtoStreamAsync(new TableProperties(TestTableName, descriptor), Auth, options, token));
            Assert.Throws<ArgumentOutOfRangeException>(() => _ =
                sdk.CreateAvroStreamAsync(new TableProperties(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema },
                    Auth, options, token));
            Assert.Throws<ArgumentOutOfRangeException>(() => _ =
                sdk.CreateJsonMultiplexedStreamAsync(TestTableName, Auth, 1,
                    new MultiplexedStreamOptions { Options = options }, token));
        }
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    [Test]
    public async Task JsonCountsUtf8BytesAndRejectsTheWholeBatch()
    {
        await using var fixture = await StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { MaxIngestPayloadBytes = 9 };
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), Auth, options);

        // Nine UTF-16 code units, ten UTF-8 bytes.
        AssertOversize(Assert.Throws<ZerobusException>(() => stream.IngestRecord("""{"k":"é"}"""))!);
        AssertOversize(Assert.ThrowsAsync<ZerobusException>(async () =>
            await stream.IngestRecordsAsync(["{}", """{"id":1}"""]))!);
        Assert.That(stream.IngestRecord("""{"k":"a"}"""), Is.Zero);
        await stream.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task ProtoAcceptsExactlyTheConfiguredBatchSize()
    {
        await using var fixture = await StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { MaxIngestPayloadBytes = 4 };
        await using var stream = await sdk.CreateProtoStreamAsync(
            new TableProperties(TestTableName, TestDescriptor.CreateTestDescriptorProto()), Auth, options);

        AssertOversize(Assert.Throws<ZerobusException>(() => stream.IngestRecords([[8, 1], [8, 128, 1]]))!);
        AssertOversize(Assert.ThrowsAsync<ZerobusException>(async () =>
            await stream.IngestRecordAsync(new byte[] { 8, 128, 128, 128, 1 }))!);
        Assert.That(await stream.IngestRecordsAsync([[8, 1], [8, 2]]), Is.Zero);
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.Zero);
    }

    [Test]
    public async Task AvroCountsEncodedDatumBytes()
    {
        await using var fixture = await StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var datum = AvroTestDatum.Encode(1, "");
        var options = CreateDefaultOptions() with { MaxIngestPayloadBytes = (ulong)datum.Length };
        using var stream = sdk.CreateAvroStream(new TableProperties(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema }, Auth, options);

        AssertOversize(Assert.Throws<ZerobusException>(() => stream.IngestRecord(AvroTestDatum.Encode(1, "a")))!);
        AssertOversize(Assert.ThrowsAsync<ZerobusException>(async () => await stream.IngestRecordsAsync([datum, datum]))!);
        Assert.That(await stream.IngestRecordAsync(datum), Is.Zero);
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public async Task MultiplexedStreamUsesTheSameLimitPerCall()
    {
        await using var fixture = await StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { MaxIngestPayloadBytes = 2 },
        };
        using var stream = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, options);

        AssertOversize(Assert.Throws<ZerobusException>(() => stream.IngestRecords(["{}", "{}"]))!);
        await stream.IngestRecordAsync("{}");
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }
}
