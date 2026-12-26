using System.Net;
using System.Net.Sockets;
using Databricks.Zerobus.Native;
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

    private const string FetchWorkspaceUrl = "http://127.0.0.1:1";
    private const string FetchTableName = "main.analytics.events";

    [Test]
    public void FetchAsyncRejectsNullAndNulArgumentsAtTheCall()
    {
        Assert.That(Assert.Throws<ArgumentNullException>(() =>
            ProtoSchema.FetchAsync(null!, FetchTableName, "id", "secret"))!.ParamName, Is.EqualTo("workspaceUrl"));
        Assert.That(Assert.Throws<ArgumentNullException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, null!, "id", "secret"))!.ParamName, Is.EqualTo("tableName"));
        Assert.That(Assert.Throws<ArgumentNullException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, null!, "secret"))!.ParamName, Is.EqualTo("clientId"));
        Assert.That(Assert.Throws<ArgumentNullException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", null!))!.ParamName, Is.EqualTo("clientSecret"));

        Assert.That(Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl + '\0', FetchTableName, "id", "secret"))!.ParamName, Is.EqualTo("workspaceUrl"));
        var tableNul = Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName + '\0', "id", "secret"))!;
        Assert.That(tableNul.ParamName, Is.EqualTo("tableName"));
        Assert.That(tableNul.Message, Does.StartWith("TableName must not contain a NUL character."));
        Assert.That(Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id\0", "secret"))!.ParamName, Is.EqualTo("clientId"));
        var secretNul = Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", "sec\0ret"))!;
        Assert.That(secretNul.ParamName, Is.EqualTo("clientSecret"));
        Assert.That(secretNul.Message, Does.StartWith("Value must not contain a NUL character."));

        Assert.That(Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "", "secret"))!.ParamName, Is.EqualTo("clientId"));
        Assert.That(Assert.Throws<ArgumentException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", ""))!.ParamName, Is.EqualTo("clientSecret"));
    }

    [Test]
    public void FetchAsyncRejectsTimeoutOutsideRange()
    {
        foreach (var timeout in new[] { TimeSpan.Zero, TimeSpan.FromMilliseconds(-1), TimeSpan.FromTicks(-1) })
        {
            var ex = Assert.Throws<ArgumentOutOfRangeException>(() =>
                ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", "secret",
                    new SchemaFetchOptions { Timeout = timeout }));
            Assert.That(ex!.Message, Does.Contain("greater than zero"));
        }

        var tooLong = TimeSpan.FromTicks((long)uint.MaxValue * TimeSpan.TicksPerMillisecond + 1);
        var over = Assert.Throws<ArgumentOutOfRangeException>(() =>
            ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", "secret",
                new SchemaFetchOptions { Timeout = tooLong }));
        Assert.That(over!.Message, Does.Contain("4294967295"));
    }

    [Test]
    public void FetchAsyncAcceptedTimeoutRoundsUpToWholeMilliseconds()
    {
        Assert.That(ProtoSchema.ToTimeoutMilliseconds(null), Is.Zero);
        Assert.That(ProtoSchema.ToTimeoutMilliseconds(TimeSpan.FromTicks(1)), Is.EqualTo(1));
        Assert.That(ProtoSchema.ToTimeoutMilliseconds(TimeSpan.FromMilliseconds(1)), Is.EqualTo(1));
        Assert.That(ProtoSchema.ToTimeoutMilliseconds(TimeSpan.FromMilliseconds(1) + TimeSpan.FromTicks(1)), Is.EqualTo(2));
        Assert.That(ProtoSchema.ToTimeoutMilliseconds(TimeSpan.FromMilliseconds(uint.MaxValue)), Is.EqualTo(uint.MaxValue));
    }

    [Test]
    public void FetchAsyncPreCanceledTokenCancelsWithoutNativeWork()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var nativeCalls = 0;
#if DEBUG
        NativeInterop.BeforeProtoSchemaFetchForTest = () => Interlocked.Increment(ref nativeCalls);
#endif
        try
        {
            // The workspace URL is invalid. A native call would fault the task instead of canceling it.
            var task = ProtoSchema.FetchAsync("ftp://example.com", FetchTableName, "id", "secret", cancellationToken: cts.Token);
            Assert.That(task.IsCanceled, Is.True);
            Assert.That(nativeCalls, Is.Zero);
        }
        finally
        {
#if DEBUG
            NativeInterop.BeforeProtoSchemaFetchForTest = null;
#endif
        }
    }

    [Test]
    public async Task FetchAsyncCancelWhileInFlightCancelsTheTask()
    {
        // The listener accepts the connection but never answers, so the fetch stays in flight.
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var options = new SchemaFetchOptions { Timeout = TimeSpan.FromSeconds(30) };
            using var cts = new CancellationTokenSource();
            var task = ProtoSchema.FetchAsync($"http://127.0.0.1:{port}", FetchTableName, "id", "secret", options, cts.Token);
            using var accepted = await listener.AcceptTcpClientAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(task.IsCompleted, Is.False);

            cts.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await task.WaitAsync(TimeSpan.FromSeconds(10)));
        }
        finally
        {
            listener.Stop();
        }
    }

    [Test]
    public void FetchAsyncInvalidTableNameIsNotRetryable()
    {
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
            await ProtoSchema.FetchAsync(FetchWorkspaceUrl, "bad", "id", "secret"));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidTableName));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.RawMessage, Does.Contain("catalog.schema.table"));
    }

    [Test]
    public void FetchAsyncNonHttpsNonLoopbackUrlIsNotRetryable()
    {
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
            await ProtoSchema.FetchAsync("http://example.com", FetchTableName, "id", "secret"));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidUcEndpoint));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [Test]
    public void FetchAsyncUnreachableLoopbackIsRetryable()
    {
        var options = new SchemaFetchOptions { Timeout = TimeSpan.FromSeconds(5) };
        var ex = Assert.ThrowsAsync<ZerobusException>(async () =>
            await ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", "secret", options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.TokenFetch));
        Assert.That(ex.IsRetryable, Is.True);
    }

    [Test]
    public void FetchAsyncCanceledWaitDisposesLateSchema()
    {
        var fetch = new TaskCompletionSource<ProtoSchema>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var task = ProtoSchema.AwaitFetchAsync(fetch.Task, cts.Token);

        cts.Cancel();
        Assert.ThrowsAsync<TaskCanceledException>(async () => await task);

        var late = ProtoSchema.FromUnityCatalogJson(TableJson);
        fetch.SetResult(late);
        SpinWait.SpinUntil(() => IsDisposed(late), TimeSpan.FromSeconds(10));
        Assert.That(IsDisposed(late), Is.True);
    }

    private static bool IsDisposed(ProtoSchema schema)
    {
        try
        {
            schema.EncodeJson("""{"id":1}""");
            return false;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }

#if DEBUG
    // Uses the DEBUG-only NativeInterop test hook.
    [Test]
    public void FetchAsyncMissingExportReportsRequiredFfi()
    {
        try
        {
            NativeInterop.BeforeProtoSchemaFetchForTest = () => throw new EntryPointNotFoundException();
            var ex = Assert.Throws<ZerobusException>(() =>
                ProtoSchema.FetchAsync(FetchWorkspaceUrl, FetchTableName, "id", "secret"));
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(ex.Message, Does.Contain("does not export zerobus_proto_schema_fetch_async:")
                .And.Contain($"FetchAsync needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
            Assert.That(ex.InnerException, Is.InstanceOf<EntryPointNotFoundException>());
        }
        finally
        {
            NativeInterop.BeforeProtoSchemaFetchForTest = null;
        }
    }
#endif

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
