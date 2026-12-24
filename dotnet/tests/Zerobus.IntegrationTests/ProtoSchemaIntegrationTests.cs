using System.Net;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class ProtoSchemaIntegrationTests : IntegrationTestBase
{
    private const string TableJson = """
        {
          "name":"test_table", "catalog_name":"test_catalog", "schema_name":"test_schema",
          "columns":[
            {"name":"id", "type_name":"BIGINT", "type_text":"bigint", "nullable":false, "position":0},
            {"name":"day", "type_name":"DATE", "type_text":"date", "nullable":true, "position":1},
            {"name":"ts", "type_name":"TIMESTAMP", "type_text":"timestamp", "nullable":true, "position":2},
            {"name":"amount", "type_name":"DECIMAL", "type_text":"decimal(10,2)", "nullable":true, "position":3},
            {"name":"raw", "type_name":"BINARY", "type_text":"binary", "nullable":true, "position":4},
            {"name":"tags", "type_name":"ARRAY", "type_text":"array<string>", "nullable":true, "position":5,
             "type_json":"{\"name\":\"tags\",\"type\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true},\"nullable\":true,\"metadata\":{}}"}
          ]
        }
        """;

    [Test]
    public void DescriptorAndWireBytesMatchUnityCatalogColumns()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        var descriptor = DescriptorProto.Parser.ParseFrom(schema.DescriptorProto.Span);
        Assert.That(descriptor.Field.Select(field => field.Name),
            Is.EqualTo(new[] { "id", "day", "ts", "amount", "raw", "tags" }));
        Assert.That(descriptor.Field[0].Type, Is.EqualTo(FieldDescriptorProto.Types.Type.Int64));
        Assert.That(descriptor.Field[0].Label, Is.EqualTo(FieldDescriptorProto.Types.Label.Required));
        Assert.That(descriptor.Field[5].Label, Is.EqualTo(FieldDescriptorProto.Types.Label.Repeated));

        var record = schema.EncodeJson("""
            {"id":"9223372036854775807","day":19723,"ts":1700000000000000,
             "amount":"123.45","raw":"aGk=","tags":["α","β"],"extra":true}
            """);
        using var input = new CodedInputStream(record);
        Assert.That(input.ReadTag(), Is.EqualTo(8));
        Assert.That(input.ReadInt64(), Is.EqualTo(long.MaxValue));
        Assert.That(input.ReadTag(), Is.EqualTo(16));
        Assert.That(input.ReadInt32(), Is.EqualTo(19723));
        Assert.That(input.ReadTag(), Is.EqualTo(24));
        Assert.That(input.ReadInt64(), Is.EqualTo(1_700_000_000_000_000L));
        Assert.That(input.ReadTag(), Is.EqualTo(34));
        Assert.That(input.ReadString(), Is.EqualTo("123.45"));
        Assert.That(input.ReadTag(), Is.EqualTo(42));
        Assert.That(input.ReadBytes(), Is.EqualTo(ByteString.CopyFromUtf8("hi")));
        Assert.That(input.ReadTag(), Is.EqualTo(50));
        Assert.That(input.ReadString(), Is.EqualTo("α"));
        Assert.That(input.ReadTag(), Is.EqualTo(50));
        Assert.That(input.ReadString(), Is.EqualTo("β"));
        Assert.That(input.IsAtEnd, Is.True);
    }

    [Test]
    public void AllNullRecordCanBeEmpty()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson.Replace("false", "true"));
        Assert.That(schema.EncodeJson("{}"), Is.Empty);
    }

    [Test]
    public void InvalidSchemaOrRecordIsPermanent()
    {
        Assert.That(Assert.Throws<ZerobusException>(() => ProtoSchema.FromUnityCatalogJson("{"))!.IsRetryable, Is.False);
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        var missing = Assert.Throws<ZerobusException>(() => schema.EncodeJson("{}"))!;
        Assert.That(missing.IsRetryable, Is.False);
        Assert.That(missing.RawMessage, Does.Contain("record missing required field(s): id"));
        Assert.That(Assert.Throws<ZerobusException>(() => schema.EncodeJson("{"))!.IsRetryable, Is.False);
        Assert.Throws<ArgumentException>(() => schema.EncodeJson("{\"id\":1}\0{}"));
        Assert.Throws<ArgumentException>(() => ProtoSchema.FromUnityCatalogJson(TableJson + "\0"));
        Assert.Throws<ArgumentException>(() =>
            _ = ProtoSchema.FetchAsync("https://workspace", TestTableName, "id", "secret\0"));
    }

    [Test]
    public async Task DisposalIsSafeDuringEncodingAndDescriptorRemainsReadable()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var encode = Task.Run(() =>
        {
            schema.EncodeJson("""{"id":1}""");
            ready.SetResult();
            for (int i = 0; i < 1_000; i++)
            {
                try { schema.EncodeJson("""{"id":2}"""); }
                catch (ObjectDisposedException) { break; }
            }
        });
        await ready.Task.WaitAsync(TimeSpan.FromSeconds(10));
        schema.Dispose();
        await encode;
        Assert.Throws<ObjectDisposedException>(() => schema.EncodeJson("{}"));
        Assert.That(DescriptorProto.Parser.ParseFrom(schema.DescriptorProto.Span).Field, Has.Count.EqualTo(6));
    }

    [Test]
    public async Task DynamicRecordsUseTheRegularProtoStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("dynamic"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        await using var stream = await sdk.CreateProtoStreamAsync(new TableProperties(TestTableName, schema.DescriptorProto),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        for (int i = 0; i < 2; i++)
            stream.IngestRecord(schema.EncodeJson($$"""{"id":{{i}}}"""));
        await stream.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }

    [Test]
    public async Task FetchUsesSeparateReadTokenForTableMetadata()
    {
        await using var app = await StartWorkspaceAsync(context => context.Response.WriteAsync(TableJson));
        using var fetched = await ProtoSchema.FetchAsync(app.Urls.Single(), TestTableName, "id", "secret");
        using var local = ProtoSchema.FromUnityCatalogJson(TableJson);
        Assert.That(fetched.DescriptorProto.ToArray(), Is.EqualTo(local.DescriptorProto.ToArray()));
        Assert.That(fetched.EncodeJson("""{"id":7}"""), Is.EqualTo(new byte[] { 8, 7 }));
    }

    [TestCase(403, false)]
    [TestCase(429, true)]
    public async Task FetchPreservesRetryability(int status, bool retryable)
    {
        await using var app = await StartWorkspaceAsync(context =>
        {
            context.Response.StatusCode = status;
            return context.Response.WriteAsync("{}");
        });
        var error = Assert.ThrowsAsync<ZerobusException>(async () =>
            await ProtoSchema.FetchAsync(app.Urls.Single(), TestTableName, "id", "secret"))!;
        Assert.That(error.IsRetryable, Is.EqualTo(retryable));
    }

    [Test]
    public async Task FetchCancellationStopsWaitingForInFlightRequest()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app = await StartWorkspaceAsync(async context =>
        {
            started.SetResult();
            await release.Task;
            await context.Response.WriteAsync(TableJson);
        });
        using var cancellation = new CancellationTokenSource();
        var fetch = ProtoSchema.FetchAsync(app.Urls.Single(), TestTableName, "id", "secret", cancellation.Token);
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            cancellation.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await fetch.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.CatchAsync<OperationCanceledException>(async () =>
                await ProtoSchema.FetchAsync("invalid", TestTableName, "id", "secret", cancellation.Token));
        }
        finally
        {
            release.TrySetResult();
            await app.StopAsync();
        }
    }

    private static async Task<WebApplication> StartWorkspaceAsync(RequestDelegate tableResponse)
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        var app = builder.Build();
        app.MapPost("/oidc/v1/token", async context =>
        {
            var form = await context.Request.ReadFormAsync();
            if (form.ContainsKey("resource") || !form["authorization_details"].ToString().Contains("SELECT"))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
            await context.Response.WriteAsJsonAsync(new { access_token = "read-token", token_type = "Bearer", expires_in = 3600 });
        });
        app.MapGet($"/api/2.1/unity-catalog/tables/{TestTableName}", context =>
        {
            if (context.Request.Headers.Authorization == "Bearer read-token")
                return tableResponse(context);
            context.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return Task.CompletedTask;
        });
        await app.StartAsync();
        return app;
    }
}
