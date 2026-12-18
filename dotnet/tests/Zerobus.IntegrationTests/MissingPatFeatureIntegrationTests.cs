#pragma warning disable CS0618 // Exercise legacy untyped stream APIs.
using System.Runtime.InteropServices;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class MissingPatFeatureIntegrationTests : IntegrationTestBase
{
    private const string MissingFeatureMessage = "The native Zerobus library was built without the 'pat-auth' feature. Rebuild it with --features pat-auth to use personal access token authentication.";
    private const string MissingAuthFeatureMessage = "The native Zerobus library was built without the 'pat-auth' feature; personal access token authentication is not available.";

    [SetUp]
    public void RequireDefaultNativeLibrary()
    {
        if (Environment.GetEnvironmentVariable("ZEROBUS_TEST_FFI_NO_PAT") != "1")
            Assert.Ignore("This test requires a native library built without pat-auth.");

        var fileName = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
            ? "zerobus_ffi.dll"
            : RuntimeInformation.IsOSPlatform(OSPlatform.OSX)
                ? "libzerobus_ffi.dylib"
                : "libzerobus_ffi.so";
        var path = Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.RuntimeIdentifier, "native", fileName);
        var library = NativeLibrary.Load(path);
        try
        {
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_stream_with_pat", out _), Is.False);
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_stream_with_pat_async", out _), Is.False);
        }
        finally
        {
            NativeLibrary.Free(library);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task OAuthStream_WorksWithoutPatSymbols(bool useDeprecatedCreate)
    {
        await using var tokenEndpoint = await TokenEndpointFixture.StartAsync(
            200,
            """{"access_token":"oauth-test-token","token_type":"Bearer","expires_in":3600}""");
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("oauth_stream"),
            MockResponses.RecordAckResponse(0),
        ]);

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(tokenEndpoint.WorkspaceUrl)
            .DisableTls()
            .Build();
        using var stream = useDeprecatedCreate
            ? sdk.CreateJsonStream(TestTableName, "id", "secret", CreateDefaultOptions())
            : sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.OAuth("id", "secret"), CreateDefaultOptions());
        stream.IngestRecord("{\"message\":\"oauth\"}");
        stream.Flush();

        var headers = fixture.MockServer.GetLastRequestHeaders(TestTableName);
        Assert.That(headers.TryGetValue("authorization", out var authorization), Is.True);
        Assert.That(authorization, Is.EqualTo("Bearer oauth-test-token"));
    }

    [Test]
    public async Task PatFactories_WithoutPatSymbols_ThrowNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var descriptor = TestDescriptor.CreateTestDescriptorProto();
        var options = CreateDefaultOptions();

        var untyped = Assert.Throws<ZerobusException>(() => sdk.CreateStreamWithPersonalAccessToken(CreateTableProperties(), "pat", options));
        var json = Assert.Throws<ZerobusException>(() => sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(TestTableName), "pat", options));
        var proto = Assert.Throws<ZerobusException>(() => sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(TestTableName, descriptor), "pat", options));

        foreach (var error in new[] { untyped, json, proto })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.GrpcCode, Is.EqualTo(-1));
            Assert.That(error.RawMessage, Is.EqualTo(MissingFeatureMessage));
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task StreamAuthPat_WithoutPatFeature_ThrowsNonRetryableZerobusException(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.PersonalAccessToken("pat");
        var options = CreateDefaultOptions();
        var error = useAsync
            ? Assert.ThrowsAsync<ZerobusException>(async () => await sdk.CreateStreamAsync(CreateTableProperties(), auth, options))
            : Assert.Throws<ZerobusException>(() => sdk.CreateStream(CreateTableProperties(), auth, options));
        Assert.That(error!.IsRetryable, Is.False);
        Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(error.GrpcCode, Is.EqualTo(-1));
        Assert.That(error.RawMessage, Is.EqualTo(MissingAuthFeatureMessage));
    }

    [Test]
    public async Task PatFactoriesAsync_WithoutPatSymbols_ThrowNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var descriptor = TestDescriptor.CreateTestDescriptorProto();
        var options = CreateDefaultOptions();

        var untyped = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateStreamWithPersonalAccessTokenAsync(CreateTableProperties(), "pat", options);
        });
        var json = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateJsonStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName), "pat", options);
        });
        var proto = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateProtoStreamWithPersonalAccessTokenAsync(new TableProperties(TestTableName, descriptor), "pat", options);
        });

        foreach (var error in new[] { untyped, json, proto })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.GrpcCode, Is.EqualTo(-1));
            Assert.That(error.RawMessage, Is.EqualTo(MissingFeatureMessage));
        }
    }
}

#pragma warning restore CS0618
