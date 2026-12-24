using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class ProtoSchemaTests
{
    private const string TableJson = """
        {
          "name": "events", "catalog_name": "main", "schema_name": "analytics",
          "columns": [
            {"name": "id", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
            {"name": "payload", "type_name": "STRING", "type_text": "string", "nullable": true, "position": 1}
          ]
        }
        """;

    [Test]
    public void DescriptorRemainsValidAfterDispose()
    {
        var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        var descriptor = schema.DescriptorProto;
        Assert.That(descriptor.IsEmpty, Is.False);
        var expected = descriptor.ToArray();
        schema.Dispose();
        schema.Dispose();
        Assert.That(schema.DescriptorProto.ToArray(), Is.EqualTo(expected));
        Assert.That(descriptor.ToArray(), Is.EqualTo(expected));
        Assert.Throws<ObjectDisposedException>(() => schema.EncodeJson("{}"));
    }

    [Test]
    public void EncodeJsonProducesExpectedWireBytes()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        Assert.That(schema.EncodeJson("""{"id":7,"payload":"hi"}"""),
            Is.EqualTo(new byte[] { 0x08, 7, 0x12, 2, (byte)'h', (byte)'i' }));
    }

    [Test]
    public void EmptyRecordProducesEmptyBytes()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson("""
            {"name":"t", "catalog_name":"c", "schema_name":"s",
             "columns":[{"name":"note", "type_name":"STRING", "nullable":true, "position":0}]}
            """);
        Assert.That(schema.EncodeJson("{}"), Is.Empty);
    }

    [Test]
    public void InvalidTableJsonPreservesNativeError()
    {
        var ex = Assert.Throws<ZerobusException>(() => ProtoSchema.FromUnityCatalogJson("not json"));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("failed to parse Unity Catalog table JSON"));
    }

    [Test]
    public void InvalidRecordJsonPreservesNativeError()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        var ex = Assert.Throws<ZerobusException>(() => schema.EncodeJson("not json"));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("failed to encode record"));
    }

    [Test]
    public void NullAndNulArgumentsAreRejected()
    {
        Assert.That(Assert.Throws<ArgumentNullException>(() => ProtoSchema.FromUnityCatalogJson(null!))!.ParamName, Is.EqualTo("tableJson"));
        Assert.That(Assert.Throws<ArgumentException>(() => ProtoSchema.FromUnityCatalogJson(TableJson + '\0'))!.ParamName, Is.EqualTo("tableJson"));
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        Assert.That(Assert.Throws<ArgumentNullException>(() => schema.EncodeJson(null!))!.ParamName, Is.EqualTo("recordJson"));
        Assert.That(Assert.Throws<ArgumentException>(() => schema.EncodeJson("{}\0{}"))!.ParamName, Is.EqualTo("recordJson"));
    }

#if DEBUG
    // Uses the DEBUG-only ProtoSchema test hooks.
    [Test]
    public async Task DisposeWaitsForActiveEncode()
    {
        var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        try
        {
            ProtoSchema.InsideEncodeJsonForTest = () =>
            {
                entered.Set();
                release.Wait();
            };
            var encode = Task.Run(() => schema.EncodeJson("""{"id":7}"""));
            Assert.That(entered.Wait(TimeSpan.FromSeconds(10)), Is.True);
            ProtoSchema.InsideEncodeJsonForTest = null;

            var dispose = Task.Run(schema.Dispose);
            SpinWait.SpinUntil(() => schema.WaitingDisposeCountForTest == 1, TimeSpan.FromSeconds(10));
            Assert.That(schema.WaitingDisposeCountForTest, Is.EqualTo(1));
            Assert.That(dispose.IsCompleted, Is.False);

            release.Set();
            Assert.That(await encode, Is.EqualTo(new byte[] { 8, 7 }));
            await dispose;
            Assert.Throws<ObjectDisposedException>(() => schema.EncodeJson("{}"));
        }
        finally
        {
            ProtoSchema.InsideEncodeJsonForTest = null;
            release.Set();
            schema.Dispose();
        }
    }
#endif

    [Test]
    public async Task ConcurrentEncodesAndDisposeDoNotFail()
    {
        using var schema = ProtoSchema.FromUnityCatalogJson(TableJson);
        using var ready = new CountdownEvent(8);
        using var start = new ManualResetEventSlim();
        var workers = Enumerable.Range(0, 8).Select(_ => Task.Factory.StartNew(() =>
        {
            try
            {
                Assert.That(schema.EncodeJson("""{"id":7}"""), Is.EqualTo(new byte[] { 8, 7 }));
            }
            finally
            {
                ready.Signal();
            }
            start.Wait();
            for (var i = 0; i < 100; i++)
            {
                try { Assert.That(schema.EncodeJson("""{"id":7}"""), Is.EqualTo(new byte[] { 8, 7 })); }
                catch (ObjectDisposedException) { break; }
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
        var allStarted = ready.Wait(TimeSpan.FromSeconds(10));
        start.Set();
        schema.Dispose();
        await Task.WhenAll(workers);
        Assert.That(allStarted, Is.True);
        Assert.Throws<ObjectDisposedException>(() => schema.EncodeJson("{}"));
    }
}
