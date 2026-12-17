using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class LegacyCreateValidationTests
{
    private sealed class Provider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    private static void AssertParam(Action action, string name)
        => Assert.That(Assert.Throws<ArgumentNullException>(() => action())!.ParamName, Is.EqualTo(name));

    private static void AssertParamAsync(Func<Task> action, string name)
        => Assert.That(Assert.ThrowsAsync<ArgumentNullException>(async () => await action())!.ParamName, Is.EqualTo(name));

#pragma warning disable CS0618
    [Test]
    public void GenericCredentialWrappersValidateNullsInOriginalOrder()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var table = new TableProperties("table");
        AssertParam(() => sdk.CreateStream(null!, null!, (string)null!), "tableProperties");
        AssertParam(() => sdk.CreateStream(table, null!, (string)null!), "clientId");
        AssertParam(() => sdk.CreateStream(table, "id", null!), "clientSecret");
        AssertParamAsync(async () => await sdk.CreateStreamAsync(null!, null!, (string)null!), "tableProperties");
        AssertParamAsync(async () => await sdk.CreateStreamAsync(table, null!, (string)null!), "clientId");
        AssertParamAsync(async () => await sdk.CreateStreamAsync(table, "id", null!), "clientSecret");
        AssertParam(() => sdk.CreateStreamWithHeadersProvider(null!, null!), "tableProperties");
        AssertParam(() => sdk.CreateStreamWithHeadersProvider(table, null!), "headersProvider");
        AssertParamAsync(async () => await sdk.CreateStreamWithHeadersProviderAsync(null!, null!), "tableProperties");
        AssertParamAsync(async () => await sdk.CreateStreamWithHeadersProviderAsync(table, null!), "headersProvider");
    }

    [Test]
    public void EachDeprecatedTypedWrapperChecksTableNameFirst()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        AssertParam(() => sdk.CreateJsonStream(null!, null!, (string)null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateJsonStreamAsync(null!, null!, (string)null!), "tableName");
        AssertParam(() => sdk.CreateJsonStreamWithHeadersProvider(null!, null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateJsonStreamWithHeadersProviderAsync(null!, null!), "tableName");
        AssertParam(() => sdk.CreateProtoStream(null!, null!, null!, (string)null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync(null!, null!, null!, (string)null!), "tableName");
        AssertParam(() => sdk.CreateProtoStreamWithHeadersProvider(null!, null!, null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateProtoStreamWithHeadersProviderAsync(null!, null!, null!), "tableName");
    }

    [Test]
    public void DeprecatedTypedWrappersPreserveRemainingNamesAndOrder()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        byte[] descriptor = [1];
        AssertParam(() => sdk.CreateJsonStream("table", null!, (string)null!), "clientId");
        AssertParam(() => sdk.CreateJsonStream("table", "id", null!), "clientSecret");
        AssertParamAsync(async () => await sdk.CreateJsonStreamAsync("table", null!, (string)null!), "clientId");
        AssertParamAsync(async () => await sdk.CreateJsonStreamAsync("table", "id", null!), "clientSecret");
        AssertParam(() => sdk.CreateJsonStreamWithHeadersProvider("table", null!), "headersProvider");
        AssertParamAsync(async () => await sdk.CreateJsonStreamWithHeadersProviderAsync("table", null!), "headersProvider");
        AssertParam(() => sdk.CreateProtoStream("table", null!, null!, (string)null!), "descriptorProto");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync("table", null!, null!, (string)null!), "descriptorProto");
        AssertParam(() => sdk.CreateProtoStream("table", descriptor, null!, (string)null!), "clientId");
        AssertParam(() => sdk.CreateProtoStream("table", descriptor, "id", null!), "clientSecret");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync("table", descriptor, null!, (string)null!), "clientId");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync("table", descriptor, "id", null!), "clientSecret");
        AssertParam(() => sdk.CreateProtoStreamWithHeadersProvider("table", null!, null!), "descriptorProto");
        AssertParamAsync(async () => await sdk.CreateProtoStreamWithHeadersProviderAsync("table", null!, null!), "descriptorProto");
        AssertParam(() => sdk.CreateProtoStreamWithHeadersProvider("table", descriptor, null!), "headersProvider");
        AssertParamAsync(async () => await sdk.CreateProtoStreamWithHeadersProviderAsync("table", descriptor, null!), "headersProvider");
    }

    [Test]
    public void DisposedGenericWrappersCheckDisposalBeforeArguments()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateStream(null!, null!, (string)null!));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateStreamAsync(null!, null!, (string)null!));
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateStreamWithHeadersProvider(null!, null!));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateStreamWithHeadersProviderAsync(null!, null!));
        AssertParam(() => sdk.CreateJsonStream(null!, null!, (string)null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateJsonStreamAsync(null!, null!, (string)null!), "tableName");
        AssertParam(() => sdk.CreateProtoStream(null!, null!, null!, (string)null!), "tableName");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync(null!, null!, null!, (string)null!), "tableName");
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateJsonStream("table", "id", "secret"));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateJsonStreamAsync("table", "id", "secret"));
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateProtoStream("table", [1], "id", "secret"));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateProtoStreamAsync("table", [1], "id", "secret"));
        var provider = new Provider();
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateJsonStreamWithHeadersProvider("table", provider));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateJsonStreamWithHeadersProviderAsync("table", provider));
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateProtoStreamWithHeadersProvider("table", [1], provider));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateProtoStreamWithHeadersProviderAsync("table", [1], provider));
    }
#pragma warning restore CS0618

    [Test]
    public void NewCreatesValidateNamesAndSupportNamedArguments()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var auth = StreamAuth.Headers(new Provider());
        AssertParam(() => sdk.CreateStream(tableProperties: null!, auth: auth), "tableProperties");
        AssertParamAsync(async () => await sdk.CreateStreamAsync(tableProperties: null!, auth: auth), "tableProperties");
        AssertParam(() => sdk.CreateJsonStream(tableName: null!, auth: auth), "tableName");
        AssertParamAsync(async () => await sdk.CreateJsonStreamAsync(tableName: null!, auth: auth), "tableName");
        AssertParam(() => sdk.CreateProtoStream(tableName: null!, descriptorProto: null!, auth: auth), "tableName");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync(tableName: null!, descriptorProto: null!, auth: auth), "tableName");
        AssertParam(() => sdk.CreateProtoStream(tableName: "table", descriptorProto: null!, auth: auth), "descriptorProto");
        AssertParamAsync(async () => await sdk.CreateProtoStreamAsync(tableName: "table", descriptorProto: null!, auth: auth), "descriptorProto");
        sdk.Dispose();
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateJsonStream("table", auth));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateJsonStreamAsync("table", auth));
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateProtoStream("table", [1], auth));
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.CreateProtoStreamAsync("table", [1], auth));
    }
}
