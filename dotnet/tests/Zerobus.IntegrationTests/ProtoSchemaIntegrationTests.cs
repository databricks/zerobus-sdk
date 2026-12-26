using System.Text;
using Google.Protobuf.Reflection;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ProtoSchemaIntegrationTests : IntegrationTestBase
{
    [Test]
    public void DescriptorProtoMatchesTableColumns()
    {
        const string tableJson = """
            {"name":"events", "catalog_name":"main", "schema_name":"analytics",
             "columns":[
               {"name":"id", "type_name":"BIGINT", "nullable":false, "position":0},
               {"name":"payload", "type_name":"STRING", "nullable":true, "position":1}]}
            """;
        using var schema = ProtoSchema.FromUnityCatalogJson(tableJson);

        var descriptor = DescriptorProto.Parser.ParseFrom(schema.DescriptorProto.Span);

        Assert.That(descriptor.Field, Has.Count.EqualTo(2));
        var id = descriptor.Field[0];
        Assert.That(id.Name, Is.EqualTo("id"));
        Assert.That(id.Number, Is.EqualTo(1));
        Assert.That(id.Label, Is.EqualTo(FieldDescriptorProto.Types.Label.Required));
        Assert.That(id.Type, Is.EqualTo(FieldDescriptorProto.Types.Type.Int64));
        var payload = descriptor.Field[1];
        Assert.That(payload.Name, Is.EqualTo("payload"));
        Assert.That(payload.Number, Is.EqualTo(2));
        Assert.That(payload.Label, Is.EqualTo(FieldDescriptorProto.Types.Label.Optional));
        Assert.That(payload.Type, Is.EqualTo(FieldDescriptorProto.Types.Type.String));
    }

    [Test]
    public async Task FetchAsyncReturnsSchemaThatIngests()
    {
        const string tableJson = """
            {"name":"events", "catalog_name":"test_catalog", "schema_name":"test_schema",
             "columns":[{"name":"id", "type_name":"BIGINT", "nullable":false, "position":0}]}
            """;
        await using var workspace = await TokenEndpointFixture.StartAsync(
            200, """{"access_token":"uc-token","token_type":"Bearer","expires_in":3600}""", tableJson);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("fetched_proto"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
        ]);

        using var schema = await ProtoSchema.FetchAsync(workspace.WorkspaceUrl, TestTableName, "id", "secret");
        using var expected = ProtoSchema.FromUnityCatalogJson(tableJson);
        Assert.That(schema.DescriptorProto.ToArray(), Is.EqualTo(expected.DescriptorProto.ToArray()));
        Assert.That(workspace.LastTableName, Is.EqualTo(TestTableName));
        Assert.That(workspace.LastTableAuthorization, Is.EqualTo("Bearer uc-token"));
        var tokenAuthorization = workspace.LastAuthorization;
        Assert.That(tokenAuthorization, Does.StartWith("Basic "));
        Assert.That(Encoding.UTF8.GetString(Convert.FromBase64String(tokenAuthorization![6..])), Is.EqualTo("id:secret"));

        using var sdk = CreateDefaultSdk(fixture);
        await using var stream = sdk.CreateProtoStream(new TableProperties(TestTableName, schema.DescriptorProto),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        for (var id = 1; id <= 2; id++)
            stream.IngestRecord(schema.EncodeJson($$"""{"id":{{id}}}"""));
        await stream.FlushAsync();

        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        Assert.That(fixture.MockServer.GetMaxOffsetSent(), Is.EqualTo(1));
    }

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
