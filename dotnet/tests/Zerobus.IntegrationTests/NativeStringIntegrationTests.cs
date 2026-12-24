using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class NativeStringIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task CreatorsRejectNulBeforeOpeningAStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var table = TestTableName + "\0suffix";
        Assert.Throws<ArgumentException>(() => sdk.CreateJsonStream(new TableProperties(table), auth));
        Assert.ThrowsAsync<ArgumentException>(async () => await sdk.CreateJsonStreamAsync(new TableProperties(table), auth));
        Assert.Throws<ArgumentException>(() => sdk.CreateProtoStream(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth));
        Assert.ThrowsAsync<ArgumentException>(async () => await sdk.CreateProtoStreamAsync(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth));

        var invalidTable = new TableProperties(table) { AvroSchema = "{}" };
        var invalidSchema = new TableProperties(TestTableName) { AvroSchema = "{}\0suffix" };
        foreach (var properties in new[] { invalidTable, invalidSchema })
        {
            Assert.Throws<ArgumentException>(() => sdk.CreateAvroStream(properties, auth));
            Assert.ThrowsAsync<ArgumentException>(async () => await sdk.CreateAvroStreamAsync(properties, auth));
        }

        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);
    }

    [Test]
    public async Task JsonNulIsRejectedBeforeAnyRecordsAreQueued()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("json-nul"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        const string invalid = "{}\0suffix";
        Assert.Throws<ArgumentException>(() => stream.IngestRecord(invalid));
        Assert.Throws<ArgumentException>(() => _ = stream.IngestRecordAsync(invalid));
        Assert.Throws<ArgumentException>(() => stream.IngestRecords(["{}", invalid]));
        Assert.Throws<ArgumentException>(() => _ = stream.IngestRecordsAsync(["{}", invalid]));
        Assert.That(stream.IngestRecord("""{"key":"\u0000"}"""), Is.Zero);
        stream.Flush();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    [Test]
    public void GetTokenRejectsNulInEveryInput()
    {
        string[] arguments = ["http://localhost", TestTableName, "client", "secret", "workspace"];
        for (int i = 0; i < arguments.Length; i++)
        {
            var input = arguments.ToArray();
            input[i] += "\0suffix";
            Assert.Throws<ArgumentException>(() => ZerobusSdk.GetToken(input[0], input[1], input[2], input[3], input[4]));
        }
    }
}
