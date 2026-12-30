#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class AsyncContractTests
{
    private sealed class Provider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    [Test]
    public void AvroFactoriesRejectInvalidTimeoutAtCall()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var table = new TableProperties("table") { AvroSchema = """{"type":"record","name":"r","fields":[]}""" };
        var options = StreamConfigurationOptions.Default with { FlushTimeout = TimeSpan.FromSeconds(-1) };
        var auth = StreamAuth.Headers(new Provider());
        var sync = Assert.Throws<ArgumentOutOfRangeException>(() => sdk.CreateAvroStream(table, auth, options));
        var asyncError = Assert.Throws<ArgumentOutOfRangeException>(() => _ = sdk.CreateAvroStreamAsync(table, auth, options));
        Assert.That(sync!.ParamName, Is.EqualTo("options"));
        Assert.That(asyncError!.Message, Is.EqualTo(sync.Message));
    }

    [TestCase("untyped", false)]
    [TestCase("untyped", true)]
    [TestCase("json", false)]
    [TestCase("json", true)]
    [TestCase("proto", false)]
    [TestCase("proto", true)]
    public void AvroSchemaOnNonAvroStreamThrowsAtCall(string format, bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var schema = """{"type":"record","name":"r","fields":[]}""";
        var table = format == "proto"
            ? new TableProperties("table", new byte[] { 1 }) { AvroSchema = schema }
            : new TableProperties("table") { AvroSchema = schema };
        var auth = StreamAuth.OAuth("id", "secret");
        Action call = (format, useAsync) switch
        {
            ("untyped", false) => () => sdk.CreateStream(table, auth),
            ("untyped", true) => () => _ = sdk.CreateStreamAsync(table, auth),
            ("json", false) => () => sdk.CreateJsonStream(table, auth),
            ("json", true) => () => _ = sdk.CreateJsonStreamAsync(table, auth),
            ("proto", false) => () => sdk.CreateProtoStream(table, auth),
            _ => () => _ = sdk.CreateProtoStreamAsync(table, auth),
        };
        var ex = Assert.Throws<ArgumentException>(() => call());
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(ex.Message, Does.StartWith("AvroSchema applies only to Avro streams."));
    }

    [TestCase("auth", "untyped")]
    [TestCase("auth", "json")]
    [TestCase("auth", "proto")]
    [TestCase("oauth", "untyped")]
    [TestCase("oauth", "json")]
    [TestCase("oauth", "proto")]
    [TestCase("headers", "untyped")]
    [TestCase("headers", "json")]
    [TestCase("headers", "proto")]
    [TestCase("pat", "untyped")]
    [TestCase("pat", "json")]
    [TestCase("pat", "proto")]
    public void CreateAsync_NullTable_ThrowsAtCall(string kind, string format)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        var provider = new Provider();
        Task Call() => (kind, format) switch
        {
            ("auth", "untyped") => sdk.CreateStreamAsync(null!, auth),
            ("auth", "json") => sdk.CreateJsonStreamAsync(null!, auth),
            ("auth", "proto") => sdk.CreateProtoStreamAsync(null!, auth),
            ("oauth", "untyped") => sdk.CreateStreamAsync(null!, "id", "secret"),
            ("oauth", "json") => sdk.CreateJsonStreamAsync(null!, "id", "secret"),
            ("oauth", "proto") => sdk.CreateProtoStreamAsync(null!, [1], "id", "secret"),
            ("headers", "untyped") => sdk.CreateStreamWithHeadersProviderAsync(null!, provider),
            ("headers", "json") => sdk.CreateJsonStreamWithHeadersProviderAsync(null!, provider),
            ("headers", "proto") => sdk.CreateProtoStreamWithHeadersProviderAsync(null!, [1], provider),
            ("pat", "untyped") => sdk.CreateStreamWithPersonalAccessTokenAsync(null!, "token"),
            ("pat", "json") => sdk.CreateJsonStreamWithPersonalAccessTokenAsync(null!, "token"),
            ("pat", "proto") => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(null!, "token"),
            _ => throw new InvalidOperationException(),
        };
        var parameter = format == "untyped" || kind is "auth" or "pat" ? "tableProperties" : "tableName";
        var ex = Assert.Throws<ArgumentNullException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo($"Value cannot be null. (Parameter '{parameter}')"));
    }

    [Test]
    public void Create_NulInTableName_ThrowsAtCall(
        [Values("auth", "oauth", "headers", "pat")] string kind,
        [Values("untyped", "json", "proto")] string format,
        [Values(false, true)] bool asyncCall)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        const string name = "catalog.schema.table\0other";
        var table = format == "json" ? new TableProperties(name) : new TableProperties(name, new byte[] { 1 });
        var auth = StreamAuth.OAuth("id", "secret");
        var provider = new Provider();
        object Call() => (kind, format, asyncCall) switch
        {
            ("auth", "untyped", false) => sdk.CreateStream(table, auth),
            ("auth", "untyped", true) => sdk.CreateStreamAsync(table, auth),
            ("auth", "json", false) => sdk.CreateJsonStream(table, auth),
            ("auth", "json", true) => sdk.CreateJsonStreamAsync(table, auth),
            ("auth", "proto", false) => sdk.CreateProtoStream(table, auth),
            ("auth", "proto", true) => sdk.CreateProtoStreamAsync(table, auth),
            ("oauth", "untyped", false) => sdk.CreateStream(table, "id", "secret"),
            ("oauth", "untyped", true) => sdk.CreateStreamAsync(table, "id", "secret"),
            ("oauth", "json", false) => sdk.CreateJsonStream(name, "id", "secret"),
            ("oauth", "json", true) => sdk.CreateJsonStreamAsync(name, "id", "secret"),
            ("oauth", "proto", false) => sdk.CreateProtoStream(name, [1], "id", "secret"),
            ("oauth", "proto", true) => sdk.CreateProtoStreamAsync(name, [1], "id", "secret"),
            ("headers", "untyped", false) => sdk.CreateStreamWithHeadersProvider(table, provider),
            ("headers", "untyped", true) => sdk.CreateStreamWithHeadersProviderAsync(table, provider),
            ("headers", "json", false) => sdk.CreateJsonStreamWithHeadersProvider(name, provider),
            ("headers", "json", true) => sdk.CreateJsonStreamWithHeadersProviderAsync(name, provider),
            ("headers", "proto", false) => sdk.CreateProtoStreamWithHeadersProvider(name, [1], provider),
            ("headers", "proto", true) => sdk.CreateProtoStreamWithHeadersProviderAsync(name, [1], provider),
            ("pat", "untyped", false) => sdk.CreateStreamWithPersonalAccessToken(table, "token"),
            ("pat", "untyped", true) => sdk.CreateStreamWithPersonalAccessTokenAsync(table, "token"),
            ("pat", "json", false) => sdk.CreateJsonStreamWithPersonalAccessToken(table, "token"),
            ("pat", "json", true) => sdk.CreateJsonStreamWithPersonalAccessTokenAsync(table, "token"),
            ("pat", "proto", false) => sdk.CreateProtoStreamWithPersonalAccessToken(table, "token"),
            ("pat", "proto", true) => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(table, "token"),
            _ => throw new InvalidOperationException(),
        };
        var parameter = format == "untyped" || kind is "auth" or "pat" ? "tableProperties" : "tableName";
        var ex = Assert.Throws<ArgumentException>(() => _ = Call());
        Assert.That(ex!.ParamName, Is.EqualTo(parameter));
        Assert.That(ex.Message, Does.StartWith("TableName must not contain a NUL character."));
    }

    [Test]
    public void Create_NulInCredential_ThrowsAtCall(
        [Values("clientId", "clientSecret", "token")] string parameter,
        [Values("untyped", "json", "proto")] string format,
        [Values(false, true)] bool asyncCall)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var table = format == "json" ? new TableProperties("table") : new TableProperties("table", new byte[] { 1 });
        var id = parameter == "clientId" ? "id\0other" : "id";
        var secret = parameter == "clientSecret" ? "secret\0other" : "secret";
        const string token = "token\0other";
        object Call() => (parameter == "token", format, asyncCall) switch
        {
            (false, "untyped", false) => sdk.CreateStream(table, id, secret),
            (false, "untyped", true) => sdk.CreateStreamAsync(table, id, secret),
            (false, "json", false) => sdk.CreateJsonStream("table", id, secret),
            (false, "json", true) => sdk.CreateJsonStreamAsync("table", id, secret),
            (false, "proto", false) => sdk.CreateProtoStream("table", [1], id, secret),
            (false, "proto", true) => sdk.CreateProtoStreamAsync("table", [1], id, secret),
            (true, "untyped", false) => sdk.CreateStreamWithPersonalAccessToken(table, token),
            (true, "untyped", true) => sdk.CreateStreamWithPersonalAccessTokenAsync(table, token),
            (true, "json", false) => sdk.CreateJsonStreamWithPersonalAccessToken(table, token),
            (true, "json", true) => sdk.CreateJsonStreamWithPersonalAccessTokenAsync(table, token),
            (true, "proto", false) => sdk.CreateProtoStreamWithPersonalAccessToken(table, token),
            (true, "proto", true) => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(table, token),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentException>(() => _ = Call());
        Assert.That(ex!.ParamName, Is.EqualTo(parameter));
        Assert.That(ex.Message, Does.StartWith("Value must not contain a NUL character."));
    }

    [TestCase("oauth")]
    [TestCase("headers")]
    [TestCase("pat")]
    public void CreateAsync_UntypedLegacyJsonWithDescriptor_ThrowsAtCall(string kind)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var tableProperties = new TableProperties("table", new byte[] { 1 });
        var options = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };
        Task Call() => kind switch
        {
            "oauth" => sdk.CreateStreamAsync(tableProperties, "id", "secret", options),
            "headers" => sdk.CreateStreamWithHeadersProviderAsync(tableProperties, new Provider(), options),
            "pat" => sdk.CreateStreamWithPersonalAccessTokenAsync(tableProperties, "token", options),
            _ => throw new InvalidOperationException(),
        };

        var ex = Assert.Throws<ArgumentException>(() => _ = Call());
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
    }

    [TestCase("auth")]
    [TestCase("oauth")]
    [TestCase("headers")]
    [TestCase("pat")]
    public void CreateProtoAsync_EmptyDescriptor_ThrowsAtCall(string kind)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        Task Call() => kind switch
        {
            "auth" => sdk.CreateProtoStreamAsync(new TableProperties("table", new byte[] { }), auth),
            "oauth" => sdk.CreateProtoStreamAsync("table", [], "id", "secret"),
            "headers" => sdk.CreateProtoStreamWithHeadersProviderAsync("table", [], new Provider()),
            "pat" => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties("table", new byte[] { }), "token"),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo("Proto streams require a non-empty DescriptorProto. Use TableProperties(tableName, descriptorProto). (Parameter 'tableProperties')"));
    }

    [Test]
    public void Create_NegativeCallbackMaxWaitTime_ThrowsAtCall(
        [Values("oauth", "headers")] string kind,
        [Values(false, true)] bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var options = StreamConfigurationOptions.Default with
        {
            CallbackMaxWaitTime = TimeSpan.FromMilliseconds(-2),
        };
        var table = new TableProperties("table", new byte[] { 1 });
        object Call() => (kind, useAsync) switch
        {
            ("oauth", false) => sdk.CreateProtoStream(table, StreamAuth.OAuth("id", "secret"), options),
            ("oauth", true) => sdk.CreateProtoStreamAsync(table, StreamAuth.OAuth("id", "secret"), options),
            ("headers", false) => sdk.CreateProtoStream(table, StreamAuth.Headers(new Provider()), options),
            ("headers", true) => sdk.CreateProtoStreamAsync(table, StreamAuth.Headers(new Provider()), options),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() => _ = Call());
        Assert.That(ex!.Message, Does.StartWith("CallbackMaxWaitTime must be non-negative or Timeout.InfiniteTimeSpan."));
    }

    [Test]
    public void Create_NegativeDuration_AllFactoriesThrowAtCall(
        [Values("auth", "oauth", "headers", "pat")] string kind,
        [Values("untyped", "json", "proto")] string format,
        [Values(false, true)] bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        var provider = new Provider();
        var options = StreamConfigurationOptions.Default with
        {
            RecordType = RecordType.Json,
            RecoveryTimeout = TimeSpan.FromTicks(-1),
        };
        var table = new TableProperties("table");
        object Call() => (kind, format, useAsync) switch
        {
            ("auth", "untyped", false) => sdk.CreateStream(table, auth, options),
            ("auth", "untyped", true) => sdk.CreateStreamAsync(table, auth, options),
            ("auth", "json", false) => sdk.CreateJsonStream(new TableProperties("table"), auth, options),
            ("auth", "json", true) => sdk.CreateJsonStreamAsync(new TableProperties("table"), auth, options),
            ("auth", "proto", false) => sdk.CreateProtoStream(new TableProperties("table", new byte[] { 1 }), auth, options),
            ("auth", "proto", true) => sdk.CreateProtoStreamAsync(new TableProperties("table", new byte[] { 1 }), auth, options),
            ("oauth", "untyped", false) => sdk.CreateStream(table, "id", "secret", options),
            ("oauth", "untyped", true) => sdk.CreateStreamAsync(table, "id", "secret", options),
            ("oauth", "json", false) => sdk.CreateJsonStream("table", "id", "secret", options),
            ("oauth", "json", true) => sdk.CreateJsonStreamAsync("table", "id", "secret", options),
            ("oauth", "proto", false) => sdk.CreateProtoStream("table", [1], "id", "secret", options),
            ("oauth", "proto", true) => sdk.CreateProtoStreamAsync("table", [1], "id", "secret", options),
            ("headers", "untyped", false) => sdk.CreateStreamWithHeadersProvider(table, provider, options),
            ("headers", "untyped", true) => sdk.CreateStreamWithHeadersProviderAsync(table, provider, options),
            ("headers", "json", false) => sdk.CreateJsonStreamWithHeadersProvider("table", provider, options),
            ("headers", "json", true) => sdk.CreateJsonStreamWithHeadersProviderAsync("table", provider, options),
            ("headers", "proto", false) => sdk.CreateProtoStreamWithHeadersProvider("table", [1], provider, options),
            ("headers", "proto", true) => sdk.CreateProtoStreamWithHeadersProviderAsync("table", [1], provider, options),
            ("pat", "untyped", false) => sdk.CreateStreamWithPersonalAccessToken(table, "token", options),
            ("pat", "untyped", true) => sdk.CreateStreamWithPersonalAccessTokenAsync(table, "token", options),
            ("pat", "json", false) => sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties("table"), "token", options),
            ("pat", "json", true) => sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties("table"), "token", options),
            ("pat", "proto", false) => sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties("table", new byte[] { 1 }), "token", options),
            ("pat", "proto", true) => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties("table", new byte[] { 1 }), "token", options),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo(
            $"RecoveryTimeout must be non-negative. (Parameter 'options'){Environment.NewLine}Actual value was {TimeSpan.FromTicks(-1)}."));
    }

    [Test]
    public void CreateAsync_NativeSchedulingFailure_ReturnsFaultedTask()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var task = sdk.CreateJsonStreamAsync(new TableProperties("table"), StreamAuth.OAuth("id", "secret"));
        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await task);
        Assert.That(ex!.RawMessage, Is.EqualTo("SDK pointer is null"));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [TestCase("untyped")]
    [TestCase("json")]
    [TestCase("proto")]
    public void RecreateAsync_NullStream_ThrowsAtCall(string format)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        Task Call() => format switch
        {
            "untyped" => sdk.RecreateStreamAsync((ZerobusStream)null!),
            "json" => sdk.RecreateStreamAsync((JsonZerobusStream)null!),
            "proto" => sdk.RecreateStreamAsync((ProtoZerobusStream)null!),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentNullException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo("Value cannot be null. (Parameter 'stream')"));
    }

    [TestCase("untyped")]
    [TestCase("json")]
    [TestCase("proto")]
    public void RecreateAsync_DisposedStream_ThrowsAtCall(string format)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var stream = new ZerobusStream(IntPtr.Zero, null);
        stream.Dispose();
        Task Call() => format switch
        {
            "untyped" => sdk.RecreateStreamAsync(stream),
            "json" => sdk.RecreateStreamAsync(new JsonZerobusStream(stream)),
            "proto" => sdk.RecreateStreamAsync(new ProtoZerobusStream(stream)),
            _ => throw new InvalidOperationException(),
        };
        Assert.Throws<ObjectDisposedException>(() => _ = Call());
    }

    [Test]
    public void RecreateArrowAsync_ValidatesBeforeCancellation()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var ex = Assert.Throws<ArgumentNullException>(() => _ = sdk.RecreateStreamAsync((ZerobusArrowStream)null!, cts.Token));
        Assert.That(ex!.ParamName, Is.EqualTo("stream"));
        var disposed = new ZerobusArrowStream(IntPtr.Zero);
        disposed.Dispose();
        Assert.Throws<ObjectDisposedException>(() => _ = sdk.RecreateStreamAsync(disposed, cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = sdk.RecreateStreamAsync(disposed));
        using var stream = new ZerobusArrowStream(IntPtr.Zero);
        Assert.That(sdk.RecreateStreamAsync(stream, cts.Token).IsCanceled, Is.True);
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => _ = sdk.RecreateStreamAsync(stream, cts.Token));
    }

    [Test]
    public void StreamAsync_NullInputs_ThrowAtCall()
    {
        using var stream = new ZerobusStream(IntPtr.Zero, null);
        var ex = Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordAsync((string)null!));
        Assert.That(ex!.Message, Is.EqualTo("Value cannot be null. (Parameter 'payload')"));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordAsync((byte[])null!));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync((string[])null!));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync((byte[][])null!));
    }
    [TestCase("oauth")]
    [TestCase("headers")]
    [TestCase("pat")]
    public void CreateSync_NullTableName_ThrowsArgumentNullException(string kind)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var tableProperties = new TableProperties(null!);
        void Call()
        {
            switch (kind)
            {
                case "oauth": sdk.CreateStream(tableProperties, "id", "secret"); break;
                case "headers": sdk.CreateStreamWithHeadersProvider(tableProperties, new Provider()); break;
                case "pat": sdk.CreateStreamWithPersonalAccessToken(tableProperties, "token"); break;
            }
        }
        var ex = Assert.Throws<ArgumentNullException>(Call);
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
    }

    [TestCase("oauth", "json")]
    [TestCase("oauth", "proto")]
    [TestCase("headers", "json")]
    [TestCase("headers", "proto")]
    public void CreateTypedSync_Disposed_ThrowsObjectDisposedException(string kind, string format)
    {
        var sdk = new ZerobusSdk(IntPtr.Zero);
        sdk.Dispose();
        void Call()
        {
            switch (kind, format)
            {
                case ("oauth", "json"): sdk.CreateJsonStream("table", "id", "secret"); break;
                case ("oauth", "proto"): sdk.CreateProtoStream("table", [1], "id", "secret"); break;
                case ("headers", "json"): sdk.CreateJsonStreamWithHeadersProvider("table", new Provider()); break;
                case ("headers", "proto"): sdk.CreateProtoStreamWithHeadersProvider("table", [1], new Provider()); break;
            }
        }
        Assert.Throws<ObjectDisposedException>(Call);
    }

    [TestCase("oauth", "json")]
    [TestCase("oauth", "proto")]
    [TestCase("headers", "json")]
    [TestCase("headers", "proto")]
    public void CreateTypedAsync_Disposed_ThrowsAtCall(string kind, string format)
    {
        var sdk = new ZerobusSdk(IntPtr.Zero);
        sdk.Dispose();
        void Call()
        {
            switch (kind, format)
            {
                case ("oauth", "json"): _ = sdk.CreateJsonStreamAsync("table", "id", "secret"); break;
                case ("oauth", "proto"): _ = sdk.CreateProtoStreamAsync("table", [1], "id", "secret"); break;
                case ("headers", "json"): _ = sdk.CreateJsonStreamWithHeadersProviderAsync("table", new Provider()); break;
                case ("headers", "proto"): _ = sdk.CreateProtoStreamWithHeadersProviderAsync("table", [1], new Provider()); break;
            }
        }
        Assert.Throws<ObjectDisposedException>(Call);
    }

    [Test]
    public void AsyncStreamOperations_Disposed_ThrowAtCall()
    {
        var stream = new ZerobusStream(IntPtr.Zero, null);
        var json = new JsonZerobusStream(stream);
        var proto = new ProtoZerobusStream(stream);
        stream.Dispose();

        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordAsync("{}"));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordAsync(Array.Empty<byte>()));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordsAsync(Array.Empty<string>()));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordsAsync(Array.Empty<byte[]>()));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.WaitForOffsetAsync(0));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.FlushAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.CloseAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = stream.GetUnackedRecordsAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = json.GetUnackedRecordsAsync());
        Assert.Throws<ObjectDisposedException>(() => _ = proto.GetUnackedRecordsAsync());
    }

    [Test]
    public void CreateAsync_PreCanceledToken_ValidationStillThrowsAtCall(
        [Values("auth", "oauth", "headers", "pat")] string kind,
        [Values("untyped", "json", "proto")] string format)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        var provider = new Provider();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Task Call() => (kind, format) switch
        {
            ("auth", "untyped") => sdk.CreateStreamAsync(null!, auth, null, cts.Token),
            ("auth", "json") => sdk.CreateJsonStreamAsync(null!, auth, null, cts.Token),
            ("auth", "proto") => sdk.CreateProtoStreamAsync(null!, auth, null, cts.Token),
            ("oauth", "untyped") => sdk.CreateStreamAsync(null!, "id", "secret", null, cts.Token),
            ("oauth", "json") => sdk.CreateJsonStreamAsync(null!, "id", "secret", null, cts.Token),
            ("oauth", "proto") => sdk.CreateProtoStreamAsync(null!, [1], "id", "secret", null, cts.Token),
            ("headers", "untyped") => sdk.CreateStreamWithHeadersProviderAsync(null!, provider, null, cts.Token),
            ("headers", "json") => sdk.CreateJsonStreamWithHeadersProviderAsync(null!, provider, null, cts.Token),
            ("headers", "proto") => sdk.CreateProtoStreamWithHeadersProviderAsync(null!, [1], provider, null, cts.Token),
            ("pat", "untyped") => sdk.CreateStreamWithPersonalAccessTokenAsync(null!, "token", null, cts.Token),
            ("pat", "json") => sdk.CreateJsonStreamWithPersonalAccessTokenAsync(null!, "token", null, cts.Token),
            ("pat", "proto") => sdk.CreateProtoStreamWithPersonalAccessTokenAsync(null!, "token", null, cts.Token),
            _ => throw new InvalidOperationException(),
        };
        var parameter = format == "untyped" || kind is "auth" or "pat" ? "tableProperties" : "tableName";
        var ex = Assert.Throws<ArgumentNullException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo($"Value cannot be null. (Parameter '{parameter}')"));
    }

    [TestCase("auth")]
    [TestCase("oauth")]
    [TestCase("headers")]
    [TestCase("pat")]
    public void CreateAsync_PreCanceledToken_ValidatesThenCancelsWithoutNativeWork(string kind)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var tableProperties = new TableProperties("table", new byte[] { 1 });
        var jsonOptions = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Task Call(StreamConfigurationOptions? options) => kind switch
        {
            "auth" => sdk.CreateStreamAsync(tableProperties, StreamAuth.OAuth("id", "secret"), options, cts.Token),
            "oauth" => sdk.CreateStreamAsync(tableProperties, "id", "secret", options, cts.Token),
            "headers" => sdk.CreateStreamWithHeadersProviderAsync(tableProperties, new Provider(), options, cts.Token),
            "pat" => sdk.CreateStreamWithPersonalAccessTokenAsync(tableProperties, "token", options, cts.Token),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentException>(() => _ = Call(jsonOptions));
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(Call(null).IsCanceled, Is.True);
    }

    [TestCase("untyped")]
    [TestCase("json")]
    [TestCase("proto")]
    public void RecreateAsync_PreCanceledToken_ValidationStillThrowsAtCall(string format)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var disposed = new ZerobusStream(IntPtr.Zero, null);
        disposed.Dispose();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Task Call() => format switch
        {
            "untyped" => sdk.RecreateStreamAsync((ZerobusStream)null!, cts.Token),
            "json" => sdk.RecreateStreamAsync((JsonZerobusStream)null!, cts.Token),
            "proto" => sdk.RecreateStreamAsync((ProtoZerobusStream)null!, cts.Token),
            _ => throw new InvalidOperationException(),
        };
        var ex = Assert.Throws<ArgumentNullException>(() => _ = Call());
        Assert.That(ex!.Message, Is.EqualTo("Value cannot be null. (Parameter 'stream')"));

        Task CallDisposed() => format switch
        {
            "untyped" => sdk.RecreateStreamAsync(disposed, cts.Token),
            "json" => sdk.RecreateStreamAsync(new JsonZerobusStream(disposed), cts.Token),
            "proto" => sdk.RecreateStreamAsync(new ProtoZerobusStream(disposed), cts.Token),
            _ => throw new InvalidOperationException(),
        };
        Assert.Throws<ObjectDisposedException>(() => _ = CallDisposed());
    }

    [Test]
    public void StreamAsync_PreCanceledToken_NullInputs_ThrowAtCall()
    {
        using var stream = new ZerobusStream(IntPtr.Zero, null);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var ex = Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordAsync((string)null!, cts.Token));
        Assert.That(ex!.Message, Is.EqualTo("Value cannot be null. (Parameter 'payload')"));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordAsync((byte[])null!, cts.Token));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync((string[])null!, cts.Token));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync((byte[][])null!, cts.Token));
        var record = Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(new[] { "{}", null! }, cts.Token));
        Assert.That(record!.Message, Is.EqualTo("Batch record at index 1 is null. (Parameter 'records')"));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(new byte[][] { null! }, cts.Token));
    }

    [Test]
    public void StreamAsync_PreCanceledToken_ValidArgs_CancelsWithoutNativeWork()
    {
        using var stream = new ZerobusStream(IntPtr.Zero, null);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Assert.That(stream.IngestRecordAsync("{}", cts.Token).IsCanceled, Is.True);
        Assert.That(stream.IngestRecordAsync(Array.Empty<byte>(), cts.Token).IsCanceled, Is.True);
        Assert.That(stream.IngestRecordsAsync(Array.Empty<string>(), cts.Token).IsCanceled, Is.True);
        Assert.That(stream.IngestRecordsAsync(Array.Empty<byte[]>(), cts.Token).IsCanceled, Is.True);
        Assert.That(stream.WaitForOffsetAsync(0, cts.Token).IsCanceled, Is.True);
        Assert.That(stream.FlushAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(stream.CloseAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(stream.GetUnackedRecordsAsync(cts.Token).IsCanceled, Is.True);
    }

    [Test]
    public void TypedStreamAsync_PreCanceledToken_ValidArgs_CancelsWithoutNativeWork()
    {
        using var inner = new ZerobusStream(IntPtr.Zero, null);
        var json = new JsonZerobusStream(inner);
        var proto = new ProtoZerobusStream(inner);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Assert.That(json.IngestRecordAsync("{}", cts.Token).IsCanceled, Is.True);
        Assert.That(json.IngestRecordsAsync(Array.Empty<string>(), cts.Token).IsCanceled, Is.True);
        Assert.That(json.WaitForOffsetAsync(0, cts.Token).IsCanceled, Is.True);
        Assert.That(json.FlushAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(json.CloseAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(json.GetUnackedRecordsAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(proto.IngestRecordAsync(Array.Empty<byte>(), cts.Token).IsCanceled, Is.True);
        Assert.That(proto.IngestRecordsAsync(Array.Empty<byte[]>(), cts.Token).IsCanceled, Is.True);
        Assert.That(proto.WaitForOffsetAsync(0, cts.Token).IsCanceled, Is.True);
        Assert.That(proto.FlushAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(proto.CloseAsync(cts.Token).IsCanceled, Is.True);
        Assert.That(proto.GetUnackedRecordsAsync(cts.Token).IsCanceled, Is.True);
    }

    [Test]
    public void StreamAsync_DisposedWithCanceledToken_ThrowsDisposedAtCall()
    {
        var stream = new ZerobusStream(IntPtr.Zero, null);
        var json = new JsonZerobusStream(stream);
        var proto = new ProtoZerobusStream(stream);
        stream.Dispose();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordAsync("{}", cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordAsync(Array.Empty<byte>(), cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordsAsync(Array.Empty<string>(), cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.IngestRecordsAsync(Array.Empty<byte[]>(), cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.WaitForOffsetAsync(0, cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.FlushAsync(cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.CloseAsync(cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = stream.GetUnackedRecordsAsync(cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = json.GetUnackedRecordsAsync(cts.Token));
        Assert.Throws<ObjectDisposedException>(() => _ = proto.GetUnackedRecordsAsync(cts.Token));
    }

}

#pragma warning restore ZEROBUS0001
