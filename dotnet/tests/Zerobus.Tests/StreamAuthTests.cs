#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using System.Buffers;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamAuthTests
{
    [Test]
    public void AsyncFactoriesValidateSuppliers()
    {
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Headers(null!, CancellationToken.None));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Federated((Func<CancellationToken, Task<string>>)null!));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Federated((Func<CancellationToken, Task<string>>)null!, "clientId"));
        Assert.Throws<ArgumentException>(() => StreamAuth.Federated(_ => Task.FromResult("external"), " "));
    }

    // Compile-level check: the async and sync Federated overloads resolve for lambdas,
    // method groups and named arguments without ambiguity.
    [Test]
    public void FederatedOverloadsResolveForSyncAndAsyncSuppliers()
    {
        static string Sync() => "external";
        static Task<string> Async(CancellationToken _) => Task.FromResult("external");
        var token = CancellationToken.None;
        Assert.That(StreamAuth.Federated(Sync), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(() => "external"), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(Sync, "clientId"), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(Async), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(_ => Task.FromResult("external")), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(Async, "clientId"), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(Async, cancellationToken: token), Is.InstanceOf<StreamAuth.FederatedAuth>());
        Assert.That(StreamAuth.Federated(Async, "clientId", token), Is.InstanceOf<StreamAuth.FederatedAuth>());
    }

    [TestCase(null, "secret", "clientId", true)]
    [TestCase("id", null, "clientSecret", true)]
    [TestCase("", "secret", "clientId", false)]
    [TestCase("id", "", "clientSecret", false)]
    [TestCase("a\0b", "secret", "clientId", false)]
    [TestCase("id", "a\0b", "clientSecret", false)]
    public void OAuth_InvalidArgument_ThrowsWithParameterName(string? id, string? secret, string parameter, bool isNull)
    {
        var ex = isNull
            ? Assert.Throws<ArgumentNullException>(() => StreamAuth.OAuth(id!, secret!))
            : Assert.Throws<ArgumentException>(() => StreamAuth.OAuth(id!, secret!));
        Assert.That(ex!.ParamName, Is.EqualTo(parameter));
        if ((id?.Contains('\0') ?? false) || (secret?.Contains('\0') ?? false))
            Assert.That(ex.Message, Is.EqualTo($"Value must not contain a NUL character. (Parameter '{parameter}')"));
    }

    [TestCase(null, true)]
    [TestCase("", false)]
    [TestCase(" ", false)]
    [TestCase("\t\r\n", false)]
    [TestCase("a\0b", false)]
    public void PersonalAccessToken_InvalidArgument_ThrowsWithParameterName(string? token, bool isNull)
    {
        var ex = isNull
            ? Assert.Throws<ArgumentNullException>(() => StreamAuth.PersonalAccessToken(token!))
            : Assert.Throws<ArgumentException>(() => StreamAuth.PersonalAccessToken(token!));
        Assert.That(ex!.ParamName, Is.EqualTo("token"));
        if (token?.Contains('\0') == true)
            Assert.That(ex.Message, Is.EqualTo("Value must not contain a NUL character. (Parameter 'token')"));
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public void Federated_NullSupplier_ThrowsWithParameterName(bool withClientId, bool asyncSupplier)
    {
        var ex = Assert.Throws<ArgumentNullException>(() =>
        {
            if (asyncSupplier && withClientId) StreamAuth.Federated((Func<CancellationToken, Task<string>>)null!, "id");
            else if (asyncSupplier) StreamAuth.Federated((Func<CancellationToken, Task<string>>)null!);
            else if (withClientId) StreamAuth.Federated((Func<string>)null!, "id");
            else StreamAuth.Federated((Func<string>)null!);
        });
        Assert.That(ex!.ParamName, Is.EqualTo("idpTokenSupplier"));
    }

    [TestCase(null, true, false)]
    [TestCase("", false, false)]
    [TestCase(" ", false, false)]
    [TestCase("\t\r\n", false, false)]
    [TestCase("a\0b", false, false)]
    [TestCase(null, true, true)]
    [TestCase("", false, true)]
    [TestCase(" ", false, true)]
    [TestCase("\t\r\n", false, true)]
    [TestCase("a\0b", false, true)]
    public void Federated_InvalidClientId_ThrowsWithParameterName(string? clientId, bool isNull, bool asyncSupplier)
    {
        TestDelegate create = asyncSupplier
            ? () => StreamAuth.Federated(_ => Task.FromResult("jwt"), clientId!)
            : () => StreamAuth.Federated(() => "jwt", clientId!);
        var ex = isNull
            ? Assert.Throws<ArgumentNullException>(create)
            : Assert.Throws<ArgumentException>(create);
        Assert.That(ex!.ParamName, Is.EqualTo("clientId"));
        if (clientId?.Contains('\0') == true)
            Assert.That(ex.Message, Is.EqualTo("Value must not contain a NUL character. (Parameter 'clientId')"));
    }

    [Test]
    public void ToString_PatAndFederated_HideSecretsWithoutCallingSupplier()
    {
        var calls = 0;
        var auth = StreamAuth.Federated(() => { calls++; return "jwt"; }, "id");
        var identity = ((StreamAuth.FederatedAuth)auth).CacheIdentity;
        Assert.That(StreamAuth.PersonalAccessToken("dapi-s3cr3t").ToString(), Does.Not.Contain("dapi-s3cr3t"));
        Assert.That(auth.ToString(), Does.Not.Contain(identity));
        Assert.That(calls, Is.Zero);
    }

    [Test]
    public void Headers_NullProvider_ThrowsWithParameterName()
    {
        var ex = Assert.Throws<ArgumentNullException>(() => StreamAuth.Headers(null!));
        Assert.That(ex!.ParamName, Is.EqualTo("provider"));
    }

    [Test]
    public void ToString_OAuth_HidesSecret()
    {
        var text = StreamAuth.OAuth("client-1", "s3cr3t-value").ToString();
        Assert.Multiple(() =>
        {
            Assert.That(text, Does.Contain("ClientId = client-1"));
            Assert.That(text, Does.Not.Contain("s3cr3t-value"));
        });
    }

    [Test]
    public void Constructors_ExternalInheritance_IsNotAllowed()
    {
        var constructors = typeof(StreamAuth).GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        Assert.That(constructors.Any(c => c.IsPublic || c.IsFamily || c.IsFamilyOrAssembly), Is.False);
    }

    [Test]
    public void CreateStream_DeprecatedOverloads_HaveObsoleteAttributes()
    {
        var obsoleteMethods = new List<MethodInfo>();
        foreach (var (prefix, firstParameters) in new (string, Type[])[]
        {
            ("CreateStream", [typeof(TableProperties)]),
            ("CreateJsonStream", [typeof(string)]),
            ("CreateProtoStream", [typeof(string), typeof(byte[])]),
        })
        {
            foreach (var suffix in new[] { "", "Async" })
            {
                var replacementName = prefix + suffix;
                // Only the async overloads take the CancellationToken parameter.
                var cancellation = suffix == "Async" ? [typeof(CancellationToken)] : Array.Empty<Type>();
                var oauthParameters = firstParameters.Concat([typeof(string), typeof(string), typeof(StreamConfigurationOptions)]).Concat(cancellation).ToArray();
                var headersParameters = firstParameters.Concat([typeof(IHeadersProvider), typeof(StreamConfigurationOptions)]).Concat(cancellation).ToArray();
                var authParameters = new[] { typeof(TableProperties) }.Concat([typeof(StreamAuth), typeof(StreamConfigurationOptions)]).Concat(cancellation).ToArray();
                var oauth = typeof(ZerobusSdk).GetMethod(replacementName, oauthParameters);
                var headers = typeof(ZerobusSdk).GetMethod(prefix + "WithHeadersProvider" + suffix, headersParameters);
                var auth = typeof(ZerobusSdk).GetMethod(replacementName, authParameters);
                Assert.That(oauth, Is.Not.Null);
                Assert.That(headers, Is.Not.Null);
                Assert.That(auth, Is.Not.Null);
                foreach (var (method, authHint) in new[] { (oauth!, "StreamAuth.OAuth("), (headers!, "StreamAuth.Headers(") })
                {
                    var attribute = method.GetCustomAttribute<ObsoleteAttribute>();
                    Assert.That(attribute, Is.Not.Null);
                    Assert.That(attribute!.IsError, Is.False);
                    Assert.That(attribute.DiagnosticId, Is.EqualTo("ZEROBUS0001"));
                    // The untyped CreateStream overloads are obsolete too, so their replacements name the typed creates.
                    var expectedStart = prefix == "CreateStream"
                        ? $"Use CreateJsonStream{suffix} or CreateProtoStream{suffix} with "
                        : $"Use {replacementName}(new TableProperties(tableName{(prefix == "CreateProtoStream" ? ", descriptorProto" : "")}), ";
                    Assert.That(attribute.Message, Does.StartWith(expectedStart));
                    Assert.That(attribute.Message, Does.Contain(authHint));
                    Assert.That(attribute.Message, Does.Contain("2.0.0"));
                    obsoleteMethods.Add(method);
                }
                Assert.That(auth!.GetCustomAttribute<ObsoleteAttribute>() is not null, Is.EqualTo(prefix == "CreateStream"));
            }
        }
        var actual = typeof(ZerobusSdk).GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(method => method.GetCustomAttribute<ObsoleteAttribute>() != null).ToArray();
        Assert.That(actual, Has.Length.EqualTo(18));
        Assert.That(actual, Is.SupersetOf(obsoleteMethods));
        Assert.That(typeof(ZerobusStream).GetCustomAttribute<ObsoleteAttribute>()!.Message, Does.Contain("2.0.0"));
        var recordTypeObsolete = typeof(StreamConfigurationOptions).GetProperty(nameof(StreamConfigurationOptions.RecordType))!.GetCustomAttribute<ObsoleteAttribute>();
        Assert.That(recordTypeObsolete, Is.Not.Null);
        Assert.That(recordTypeObsolete!.IsError, Is.False);
        Assert.That(recordTypeObsolete.DiagnosticId, Is.EqualTo("ZEROBUS0001"));
        Assert.That(recordTypeObsolete.Message, Is.EqualTo("The typed CreateJsonStream and CreateProtoStream set the record type. This property will be removed in 2.0.0."));
        foreach (var name in new[] { "CreateStream", "CreateStreamAsync", "CreateStreamWithPersonalAccessToken", "CreateStreamWithPersonalAccessTokenAsync", "RecreateStream", "RecreateStreamAsync" })
        {
            var methods = actual.Where(m => m.Name == name && (m.ReturnType == typeof(ZerobusStream) || m.ReturnType == typeof(Task<ZerobusStream>)));
            Assert.That(methods.Any(m => m.GetCustomAttribute<ObsoleteAttribute>()!.Message!.Contains("2.0.0")), Is.True, name);
        }
        foreach (var prefix in new[] { "CreateJsonStream", "CreateProtoStream", "CreateJsonStreamWithPersonalAccessToken", "CreateProtoStreamWithPersonalAccessToken" })
            foreach (var suffix in new[] { "", "Async" })
            {
                var methods = typeof(ZerobusSdk).GetMethods().Where(m => m.Name == prefix + suffix && m.GetCustomAttribute<ObsoleteAttribute>() is null).ToArray();
                Assert.That(methods, Has.Length.EqualTo(1));
                Assert.That(methods[0].GetParameters()[0].ParameterType, Is.EqualTo(typeof(TableProperties)));
            }
    }

    [TestCase(false, false, false)]
    [TestCase(false, false, true)]
    [TestCase(false, true, false)]
    [TestCase(false, true, true)]
    [TestCase(true, false, false)]
    [TestCase(true, false, true)]
    [TestCase(true, true, false)]
    [TestCase(true, true, true)]
    public void TypedCreate_RejectsDescriptorMismatchAtCall(bool pat, bool json, bool asyncCall)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var table = json ? new TableProperties("table", new byte[] { 1 }) : new TableProperties("table");
        var auth = StreamAuth.OAuth("id", "secret");
        var ex = Assert.Throws<ArgumentException>(() =>
        {
            if (pat && json && asyncCall) _ = sdk.CreateJsonStreamWithPersonalAccessTokenAsync(table, "token");
            else if (pat && json) _ = sdk.CreateJsonStreamWithPersonalAccessToken(table, "token");
            else if (pat && asyncCall) _ = sdk.CreateProtoStreamWithPersonalAccessTokenAsync(table, "token");
            else if (pat) _ = sdk.CreateProtoStreamWithPersonalAccessToken(table, "token");
            else if (json && asyncCall) _ = sdk.CreateJsonStreamAsync(table, auth);
            else if (json) _ = sdk.CreateJsonStream(table, auth);
            else if (asyncCall) _ = sdk.CreateProtoStreamAsync(table, auth);
            else _ = sdk.CreateProtoStream(table, auth);
        });
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(ex.Message, Does.StartWith(json ? "JSON streams cannot specify DescriptorProto." : "Proto streams require a non-empty DescriptorProto."));
    }

    [TestCase("workspaceUrl", "Value")]
    [TestCase("tableName", "TableName")]
    [TestCase("clientId", "Value")]
    [TestCase("clientSecret", "Value")]
    [TestCase("workspaceId", "Value")]
    public void GetToken_NulInArgument_ThrowsWithParameterName(string parameter, string name)
    {
        string Arg(string param, string value) => param == parameter ? value + "\0other" : value;
        var ex = Assert.Throws<ArgumentException>(() => ZerobusSdk.GetToken(
            Arg("workspaceUrl", "workspace-url"),
            Arg("tableName", "catalog.schema.table"),
            Arg("clientId", "id"),
            Arg("clientSecret", "secret"),
            Arg("workspaceId", "workspace-id")));
        Assert.That(ex!.ParamName, Is.EqualTo(parameter));
        Assert.That(ex.Message, Is.EqualTo($"{name} must not contain a NUL character. (Parameter '{parameter}')"));
    }

    [TestCase(true)]
    [TestCase(false)]
    public void TableProperties_EmptyOrNullArray_NormalizesForJsonAndProto(bool nullArray)
    {
        byte[] descriptor = nullArray ? null! : [];
        var table = new TableProperties("table", descriptor);
        Assert.That(table.DescriptorProto, Is.Null);
        Assert.That(new TableProperties("table", new byte[] { 1 }).DescriptorProto!.Value.Length, Is.EqualTo(1));

        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        var jsonTask = sdk.CreateJsonStreamAsync(table, auth, cancellationToken: canceled.Token);
        Assert.That(jsonTask.IsCanceled, Is.True);
        var jsonOptions = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };
        var legacyJsonTask = sdk.CreateStreamAsync(table, auth, jsonOptions, canceled.Token);
        Assert.That(legacyJsonTask.IsCanceled, Is.True);
        var ex = Assert.Throws<ArgumentException>(() => sdk.CreateProtoStreamAsync(table, auth));
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(ex.Message, Does.StartWith("Proto streams require a non-empty DescriptorProto."));
    }

    [Test]
    public void TableProperties_EmptyDescriptorInCopy_NormalizesToNull()
    {
        byte[] nullArray = null!;
        var table = new TableProperties("table", new byte[] { 1 }) with { DescriptorProto = ReadOnlyMemory<byte>.Empty };
        Assert.That(table.DescriptorProto, Is.Null);
        Assert.That(table, Is.EqualTo(new TableProperties("table")));
        Assert.That((table with { DescriptorProto = nullArray }).DescriptorProto, Is.Null);

        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.OAuth("id", "secret");
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        var jsonTask = sdk.CreateJsonStreamAsync(table, auth, cancellationToken: canceled.Token);
        Assert.That(jsonTask.IsCanceled, Is.True);
        var ex = Assert.Throws<ArgumentException>(() => sdk.CreateProtoStream(table, auth));
        Assert.That(ex!.ParamName, Is.EqualTo("tableProperties"));
        Assert.That(ex.Message, Does.StartWith("Proto streams require a non-empty DescriptorProto."));
    }

    [TestCase("generic", false, "auth")]
    [TestCase("generic", true, "auth")]
    [TestCase("json", false, "auth")]
    [TestCase("proto", false, "auth")]
    [TestCase("generic", false, "tableProperties")]
    [TestCase("generic", true, "tableProperties")]
    [TestCase("json", false, "tableProperties")]
    [TestCase("proto", false, "tableProperties")]
    [TestCase("json", false, "tableObject")]
    [TestCase("proto", false, "tableObject")]
    public void CreateStream_NullArgument_ThrowsSynchronously(string format, bool useAsync, string parameter)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = parameter == "auth" ? null! : StreamAuth.OAuth("id", "secret");
        var ex = Assert.Throws<ArgumentNullException>(() => InvokeSync(sdk, format, useAsync, auth, parameter));
        Assert.That(ex!.ParamName, Is.EqualTo(parameter == "tableObject" ? "tableProperties" : parameter));
    }

    [TestCase("json", "auth")]
    [TestCase("proto", "auth")]
    [TestCase("json", "tableProperties")]
    [TestCase("proto", "tableProperties")]
    [TestCase("json", "tableObject")]
    [TestCase("proto", "tableObject")]
    public void CreateStreamAsync_NullArgument_ThrowsAtCall(string format, string parameter)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = parameter == "auth" ? null! : StreamAuth.OAuth("id", "secret");
        var ex = Assert.Throws<ArgumentNullException>(() => InvokeAsync(sdk, format, auth, parameter));
        Assert.That(ex!.ParamName, Is.EqualTo(parameter == "tableObject" ? "tableProperties" : parameter));
    }

    [TestCase("generic", false)]
    [TestCase("generic", true)]
    [TestCase("json", false)]
    [TestCase("proto", false)]
    public void CreateStream_Disposed_ThrowsSynchronously(string format, bool useAsync)
    {
        var sdk = new ZerobusSdk(IntPtr.Zero);
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => InvokeSync(sdk, format, useAsync, StreamAuth.OAuth("id", "secret")));
    }

    [TestCase("json")]
    [TestCase("proto")]
    public void CreateStreamAsync_Disposed_ThrowsAtCall(string format)
    {
        var sdk = new ZerobusSdk(IntPtr.Zero);
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => InvokeAsync(sdk, format, StreamAuth.OAuth("id", "secret")));
    }

    private static void InvokeSync(ZerobusSdk sdk, string format, bool useAsync, StreamAuth auth, string? nullParameter = null)
    {
        var tableProperties = nullParameter == "tableProperties" ? null! : new TableProperties("table");
        var tableName = nullParameter == "tableProperties" ? null! : "table";
        byte[] descriptor = [1];
        var jsonTable = nullParameter == "tableObject" ? null! : new TableProperties(tableName);
        var protoTable = nullParameter == "tableObject" ? null! : new TableProperties(tableName, descriptor);
        switch (format)
        {
            case "generic" when useAsync: _ = sdk.CreateStreamAsync(tableProperties, auth); break;
            case "generic": sdk.CreateStream(tableProperties, auth); break;
            case "json": sdk.CreateJsonStream(jsonTable, auth); break;
            case "proto": sdk.CreateProtoStream(protoTable, auth); break;
        }
    }

    private static Task InvokeAsync(ZerobusSdk sdk, string format, StreamAuth auth, string? nullParameter = null)
    {
        var tableName = nullParameter == "tableProperties" ? null! : "table";
        var jsonTable = nullParameter == "tableObject" ? null! : new TableProperties(tableName);
        var protoTable = nullParameter == "tableObject" ? null! : new TableProperties(tableName, new byte[] { 1 });
        return format switch
        {
            "json" => sdk.CreateJsonStreamAsync(jsonTable, auth),
            "proto" => sdk.CreateProtoStreamAsync(protoTable, auth),
            _ => throw new ArgumentOutOfRangeException(nameof(format)),
        };
    }

}

// The ownership hooks and counters exist only in Debug builds.
#if DEBUG
[TestFixture]
[NonParallelizable]
public class StreamAuthOwnershipTests
{
    private sealed class CountingProvider : IHeadersProvider
    {
        public int CallCount { get; private set; }
        public IDictionary<string, string> GetHeaders()
        {
            CallCount++;
            return new Dictionary<string, string>();
        }
    }

    private sealed class InvalidatableMemory : MemoryManager<byte>
    {
        private readonly byte[] _bytes = [1];
        public bool Invalid { get; set; }
        public override Span<byte> GetSpan() => Invalid ? throw new InvalidOperationException("Memory unavailable") : _bytes;
        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void LegacyHeadersCreate_InvalidDescriptorMemory_DoesNotLeakHandle(bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var provider = new CountingProvider();
        var memory = new InvalidatableMemory();
        var table = new TableProperties("table", memory.Memory);
        memory.Invalid = true;
        if (useAsync)
        {
            var task = sdk.CreateStreamWithHeadersProviderAsync(table, provider);
            Assert.ThrowsAsync<InvalidOperationException>(async () => await task);
        }
        else
        {
            Assert.Throws<InvalidOperationException>(() => sdk.CreateStreamWithHeadersProvider(table, provider));
        }
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
    }

    [TestCase(false)]
    [TestCase(true)]
    public void FailedAvroNativeCreateReleasesProvider(bool asyncCreate)
    {
        var weak = FailAvroCreate(asyncCreate);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False, "Avro create retained the provider after failure");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailAvroCreate(bool asyncCreate)
    {
        var provider = new CountingProvider();
        var weak = new WeakReference(provider);
        var auth = StreamAuth.Headers(provider);
        var options = NativeInterop.ConvertConfig(null);
        if (asyncCreate)
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateAvroStreamWithAuthAsync(
                IntPtr.Zero, "table", "{}", auth, ref options).GetAwaiter().GetResult());
        else
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateAvroStreamWithAuth(
                IntPtr.Zero, "table", "{}", auth, ref options));
        return weak;
    }

    [TestCase(false)]
    [TestCase(true)]
    public void ToNativeStreamAuth_OAuthOrHeaders_SetsOnlyVariantFields(bool headers)
    {
        var provider = new CountingProvider();
        var auth = headers ? StreamAuth.Headers(provider) : StreamAuth.OAuth("id", "secret");
        var native = NativeInterop.ToNativeStreamAuth(auth);
        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamAuth>()));
                Assert.That(native.Kind, Is.EqualTo(headers ? 1u : 2u));
                if (headers)
                {
                    Assert.That(native.ClientId, Is.EqualTo(IntPtr.Zero));
                    Assert.That(native.ClientSecret, Is.EqualTo(IntPtr.Zero));
                }
                else
                {
                    Assert.That(native.HeadersCallback, Is.EqualTo(IntPtr.Zero));
                    Assert.That(native.FreeUserData, Is.EqualTo(IntPtr.Zero));
                    Assert.That(native.UserData, Is.EqualTo(IntPtr.Zero));
                }
            });
        }
        finally
        {
            NativeInterop.FreeStreamAuthStrings(in native);
            HeadersProviderBridge.NativeFree(native.UserData);
        }
        Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
        Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
    }

    [TestCase("pat")]
    [TestCase("federated")]
    [TestCase("account")]
    public void ToNativeStreamAuth_PatOrFederated_SetsOnlyVariantFields(string kind)
    {
        Func<string> supplier = () => "jwt";
        var auth = kind switch
        {
            "pat" => StreamAuth.PersonalAccessToken("dapi-x"),
            "federated" => StreamAuth.Federated(supplier, "id"),
            _ => StreamAuth.Federated(supplier),
        };
        var native = NativeInterop.ToNativeStreamAuth(auth);
        try
        {
            Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamAuth>()));
            Assert.That(native.Kind, Is.EqualTo(kind == "pat" ? 3u : 4u));
            Assert.That(native.HeadersCallback, Is.EqualTo(IntPtr.Zero));
            Assert.That(native.ClientSecret, Is.EqualTo(IntPtr.Zero));
            if (kind == "pat")
            {
                Assert.That(Marshal.PtrToStringUTF8(native.Token), Is.EqualTo("dapi-x"));
                Assert.That(native.ClientId, Is.EqualTo(IntPtr.Zero));
                Assert.That(native.UserData, Is.EqualTo(IntPtr.Zero));
                Assert.That(native.FreeUserData, Is.EqualTo(IntPtr.Zero));
                Assert.That(native.IdpTokenCallback, Is.EqualTo(IntPtr.Zero));
                Assert.That(native.CacheIdentity, Is.EqualTo(IntPtr.Zero));
            }
            else
            {
                Assert.That(native.Token, Is.EqualTo(IntPtr.Zero));
                Assert.That(native.UserData, Is.Not.EqualTo(IntPtr.Zero));
                Assert.That(native.FreeUserData, Is.Not.EqualTo(IntPtr.Zero));
                Assert.That(native.IdpTokenCallback, Is.Not.EqualTo(IntPtr.Zero));
                Assert.That(native.CacheIdentity, Is.Not.EqualTo(IntPtr.Zero));
                if (kind == "account") Assert.That(native.ClientId, Is.EqualTo(IntPtr.Zero));
                else Assert.That(Marshal.PtrToStringUTF8(native.ClientId), Is.EqualTo("id"));
            }
        }
        finally
        {
            NativeInterop.FreeStreamAuthStrings(in native);
            IdpTokenBridge.NativeFree(native.UserData);
        }
    }

    [Test]
    public void ToNativeStreamAuth_Federated_CacheIdentityIsStableAndDistinct()
    {
        Func<string> supplier = () => "jwt";
        var firstAuth = StreamAuth.Federated(supplier);
        var first = NativeInterop.ToNativeStreamAuth(firstAuth);
        var second = NativeInterop.ToNativeStreamAuth(firstAuth);
        var third = NativeInterop.ToNativeStreamAuth(StreamAuth.Federated(supplier));
        try
        {
            var identity = Marshal.PtrToStringUTF8(first.CacheIdentity);
            Assert.That(identity, Does.StartWith("dotnet:"));
            Assert.That(Marshal.PtrToStringUTF8(second.CacheIdentity), Is.EqualTo(identity));
            Assert.That(Marshal.PtrToStringUTF8(third.CacheIdentity), Is.Not.EqualTo(identity));
        }
        finally
        {
            foreach (var native in new[] { first, second, third })
            {
                NativeInterop.FreeStreamAuthStrings(in native);
                IdpTokenBridge.NativeFree(native.UserData);
            }
        }
    }

    [TestCase("generic", false, 0ul)]
    [TestCase("generic", true, 0ul)]
    [TestCase("json", false, 0ul)]
    [TestCase("json", true, 0ul)]
    [TestCase("proto", false, 0ul)]
    [TestCase("proto", true, 0ul)]
    [TestCase("avro", false, 0ul)]
    [TestCase("avro", true, 0ul)]
    // 2 = ZEROBUS_FEATURE_EOS (1 << 1); FfiFeature has no EOS constant.
    [TestCase("generic", false, 2ul)]
    public void CreateStream_PatFeatureOff_RejectsBeforeNativeEntry(string format, bool useAsync, ulong features)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var reachedNativeCall = false;
        try
        {
            NativeInterop.FfiFeaturesOverrideForTest = features;
            NativeInterop.BeforeStreamAuthCreateCallForTest = () => reachedNativeCall = true;
            var auth = StreamAuth.PersonalAccessToken("dapi-secret");
            // FileDescriptorSet containing a file and one message, as in the integration fixture.
            byte[] descriptor = [0x0a, 0x10, 0x0a, 0x06, 0x74, 0x2e, 0x70, 0x72, 0x6f, 0x74, 0x22, 0x06, 0x0a, 0x04, 0x54, 0x65, 0x73, 0x74];
            var table = new TableProperties("table", descriptor);
            var avroTable = new TableProperties("table") { AvroSchema = """{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}""" };
            ZerobusException? ex;
            if (useAsync)
            {
                Task task = format switch
                {
                    "generic" => sdk.CreateStreamAsync(table, auth),
                    "json" => sdk.CreateJsonStreamAsync(new TableProperties("table"), auth),
                    "avro" => sdk.CreateAvroStreamAsync(avroTable, auth),
                    _ => sdk.CreateProtoStreamAsync(new TableProperties("table", descriptor), auth),
                };
                ex = Assert.ThrowsAsync<ZerobusException>(async () => await task);
            }
            else
            {
                ex = Assert.Throws<ZerobusException>(() =>
                {
                    switch (format)
                    {
                        case "generic": sdk.CreateStream(table, auth); break;
                        case "json": sdk.CreateJsonStream(new TableProperties("table"), auth); break;
                        case "avro": sdk.CreateAvroStream(avroTable, auth); break;
                        default: sdk.CreateProtoStream(new TableProperties("table", descriptor), auth); break;
                    }
                });
            }
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(ex.GrpcCode, Is.Null);
            Assert.That(ex.RawMessage, Is.EqualTo("The native Zerobus library was built without the 'pat-auth' feature. Rebuild it with --features pat-auth to use personal access token authentication."));
            Assert.That(ex.Message, Does.Not.Contain("dapi-secret"));
            Assert.That(reachedNativeCall, Is.False);
        }
        finally
        {
            NativeInterop.FfiFeaturesOverrideForTest = null;
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    [TestCase("pat", 1ul)]
    [TestCase("federated", 0ul)]
    public void CreateStream_PatFeatureCheck_LetsSupportedCreatesThrough(string kind, ulong features)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        try
        {
            NativeInterop.FfiFeaturesOverrideForTest = features;
            NativeInterop.BeforeStreamAuthCreateCallForTest = () => throw new InvalidOperationException("reached native call");
            var auth = kind == "pat" ? StreamAuth.PersonalAccessToken("dapi-secret") : StreamAuth.Federated(() => "jwt");
            var ex = Assert.Throws<InvalidOperationException>(() => sdk.CreateStream(new TableProperties("table", new byte[] { 1 }), auth));
            Assert.That(ex!.Message, Is.EqualTo("reached native call"));
        }
        finally
        {
            NativeInterop.FfiFeaturesOverrideForTest = null;
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void CreateStream_FederatedPreEntryFailure_FreesHandles(bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var calls = 0;
        Func<string> supplier = () => { calls++; return "jwt"; };
        try
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = () =>
            {
                Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(1));
                throw new InvalidOperationException("seam");
            };
            var auth = StreamAuth.Federated(supplier);
            var table = new TableProperties("table", new byte[] { 1 });
            if (useAsync)
            {
                var task = sdk.CreateStreamAsync(table, auth);
                Assert.ThrowsAsync<InvalidOperationException>(async () => await task);
            }
            else Assert.Throws<InvalidOperationException>(() => sdk.CreateStream(table, auth));
            Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
            Assert.That(IdpTokenBridge.UnmatchedFrees, Is.Zero);
            Assert.That(() => NativeInterop.LiveStreamAuthCompletionHandles, Is.EqualTo(0).After(5000, 10));
            Assert.That(calls, Is.Zero);
        }
        finally
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    [TestCase(false, 0)]
    [TestCase(true, 0)]
    [TestCase(false, -8)]
    [TestCase(true, -8)]
    public void CreateStream_SmallerNativeSize_RejectsBeforeAllocating(bool useAsync, int delta)
    {
        var managedSize = Marshal.SizeOf<CStreamAuth>();
        var nativeSize = delta == 0 ? 0 : managedSize + delta;
        var (ex, reachedNativeCall, provider) = CreateWithNativeStreamAuthSize((nuint)nativeSize, useAsync);
        var found = nativeSize == 0
            ? "it has no CStreamAuth"
            : $"expected CStreamAuth size of at least {managedSize}, found {nativeSize}";
        Assert.Multiple(() =>
        {
            Assert.That(ex.IsRetryable, Is.False);
            Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(ex.GrpcCode, Is.Null);
            Assert.That(ex.RawMessage, Is.EqualTo(
                $"The loaded zerobus_ffi native library is incompatible: {found}. Install the native library that matches this SDK version."));
            Assert.That(reachedNativeCall, Is.False);
            Assert.That(provider.CallCount, Is.Zero);
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
            Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
            Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public void CreateStream_LargerNativeSize_ReachesNativeCall(bool useAsync)
    {
        var nativeSize = (nuint)Marshal.SizeOf<CStreamAuth>() + 8;
        var (ex, reachedNativeCall, provider) = CreateWithNativeStreamAuthSize(nativeSize, useAsync);
        Assert.Multiple(() =>
        {
            Assert.That(reachedNativeCall, Is.True);
            Assert.That(ex.RawMessage, Does.Not.Contain("incompatible"));
            Assert.That(provider.CallCount, Is.Zero);
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
            Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
            Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
        });
    }

    // A NULL SDK also fails in the FFI after it frees the handle, so only the
    // hook shows whether the size check stopped the create.
    private static (ZerobusException Error, bool ReachedNativeCall, CountingProvider Provider)
        CreateWithNativeStreamAuthSize(nuint nativeSize, bool useAsync)
    {
        var provider = new CountingProvider();
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var reachedNativeCall = false;
        try
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = () => reachedNativeCall = true;
            NativeInterop.StreamAuthSizeOverrideForTest = nativeSize;
            var auth = StreamAuth.Headers(provider);
            var table = new TableProperties("table", new byte[] { 1 });
            ZerobusException? ex;
            if (useAsync)
            {
                var task = sdk.CreateStreamAsync(table, auth);
                ex = Assert.ThrowsAsync<ZerobusException>(async () => await task);
            }
            else
            {
                ex = Assert.Throws<ZerobusException>(() => sdk.CreateStream(table, auth));
            }
            return (ex!, reachedNativeCall, provider);
        }
        finally
        {
            NativeInterop.StreamAuthSizeOverrideForTest = null;
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    [TestCase("genericName", false, "tableProperties")]
    [TestCase("genericName", true, "tableProperties")]
    [TestCase("table", false, "tableProperties")]
    [TestCase("table", true, "tableProperties")]
    [TestCase("jsonName", false, "tableProperties")]
    [TestCase("jsonName", true, "tableProperties")]
    [TestCase("protoName", false, "tableProperties")]
    [TestCase("protoName", true, "tableProperties")]
    [TestCase("protoNull", false, "tableProperties")]
    [TestCase("protoNull", true, "tableProperties")]
    [TestCase("protoEmpty", false, "tableProperties")]
    [TestCase("protoEmpty", true, "tableProperties")]
    [TestCase("empty", false, "tableProperties")]
    [TestCase("empty", true, "tableProperties")]
    [TestCase("missing", false, "tableProperties")]
    [TestCase("missing", true, "tableProperties")]
    [TestCase("jsonDescriptor", false, "tableProperties")]
    [TestCase("jsonDescriptor", true, "tableProperties")]
    public void CreateStream_InvalidArguments_StopBeforeNative(string scenario, bool useAsync, string parameter)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var provider = new CountingProvider();
        var auth = StreamAuth.Headers(provider);
        var reachedNativeCall = false;
        try
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = () => reachedNativeCall = true;
            var errorType = scenario is "genericName" or "table" or "jsonName" or "protoName"
                ? typeof(ArgumentNullException) : typeof(ArgumentException);
            var ex = (ArgumentException)Assert.Throws(errorType, () =>
                InvokeInvalid(sdk, auth, scenario, useAsync))!;
            Assert.That(ex!.ParamName, Is.EqualTo(parameter));
            var message = scenario switch
            {
                "missing" or "protoNull" or "protoEmpty" or "empty" => "Proto streams require a non-empty DescriptorProto. Use TableProperties(tableName, descriptorProto).",
                "jsonDescriptor" => "JSON streams cannot specify DescriptorProto. Use TableProperties(tableName).",
                _ => null,
            };
            if (message is not null) Assert.That(ex.Message, Does.StartWith(message));
            Assert.Multiple(() =>
            {
                Assert.That(reachedNativeCall, Is.False);
                Assert.That(provider.CallCount, Is.Zero);
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
                Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
            });
        }
        finally
        {
            NativeInterop.BeforeStreamAuthCreateCallForTest = null;
        }
    }

    private static void InvokeInvalid(ZerobusSdk sdk, StreamAuth auth, string scenario, bool useAsync)
    {
        var jsonOptions = StreamConfigurationOptions.Default with { RecordType = RecordType.Json };
        if (scenario == "jsonName")
        {
            if (useAsync) _ = sdk.CreateJsonStreamAsync(null!, auth);
            else sdk.CreateJsonStream(null!, auth);
        }
        else if (scenario is "protoName" or "protoNull" or "protoEmpty")
        {
            var name = scenario == "protoName" ? null! : "table";
            byte[] descriptor = scenario == "protoNull" ? null! : scenario == "protoEmpty" ? [] : [1];
            var table = scenario == "protoEmpty"
                ? new TableProperties(name) with { DescriptorProto = ReadOnlyMemory<byte>.Empty }
                : new TableProperties(name, descriptor);
            if (useAsync) _ = sdk.CreateProtoStreamAsync(table, auth);
            else sdk.CreateProtoStream(table, auth);
        }
        else
        {
            TableProperties table = scenario switch
            {
                "genericName" => new TableProperties(null!, new byte[] { 1 }),
                "table" => null!,
                "empty" => new TableProperties("table") with { DescriptorProto = ReadOnlyMemory<byte>.Empty },
                "jsonDescriptor" => new TableProperties("table", new byte[] { 1 }),
                _ => new TableProperties("table"),
            };
            var options = scenario == "jsonDescriptor" ? jsonOptions : null;
            if (useAsync) _ = sdk.CreateStreamAsync(table, auth, options);
            else sdk.CreateStream(table, auth, options);
        }
    }

    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public void CreateStream_BindingFailureAfterEntry_FreesHandles(bool missingLibrary, bool useAsync)
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var provider = new CountingProvider();
        try
        {
            NativeInterop.AfterStreamAuthCreateEntryForTest = () =>
            {
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.EqualTo(1));
                if (useAsync) Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.EqualTo(1));
                throw missingLibrary ? new DllNotFoundException("binding seam") : new EntryPointNotFoundException("binding seam");
            };
            var auth = StreamAuth.Headers(provider);
            var table = new TableProperties("table", new byte[] { 1 });
            var expected = missingLibrary ? typeof(DllNotFoundException) : typeof(EntryPointNotFoundException);
            if (useAsync)
                Assert.ThrowsAsync(expected, async () => await sdk.CreateStreamAsync(table, auth));
            else
                Assert.Throws(expected, () => sdk.CreateStream(table, auth));
            Assert.Multiple(() =>
            {
                Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
                Assert.That(HeadersProviderBridge.UnmatchedFrees, Is.Zero);
                Assert.That(NativeInterop.LiveStreamAuthCompletionHandles, Is.Zero);
                Assert.That(provider.CallCount, Is.Zero);
            });
        }
        finally
        {
            NativeInterop.AfterStreamAuthCreateEntryForTest = null;
        }
    }

}
#endif

#pragma warning restore ZEROBUS0001
