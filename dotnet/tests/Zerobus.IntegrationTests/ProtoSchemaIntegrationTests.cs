using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ProtoSchemaIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task EncodedRecordsAreAcknowledged()
    {
        const string tableJson = """
            {"name":"events", "catalog_name":"test_catalog", "schema_name":"test_schema",
             "columns":[{"name":"id", "type_name":"BIGINT", "nullable":false, "position":0}]}
            """;
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("dynamic_proto"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
            MockResponses.RecordAckResponse(2),
        ]);
        using var schema = ProtoSchema.FromUnityCatalogJson(tableJson);
        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = sdk.CreateProtoStream(new TableProperties(TestTableName, schema.DescriptorProto),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());

        for (var id = 1; id <= 3; id++)
            stream.IngestRecord(schema.EncodeJson($$"""{"id":{{id}}}"""));
        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(3));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(2));
    }
}
