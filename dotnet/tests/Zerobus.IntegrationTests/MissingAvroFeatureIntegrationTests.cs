#pragma warning disable ZEROBUS0001 // Avro uses the internal untyped stream and tests its compatibility path.
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class MissingAvroFeatureIntegrationTests : IntegrationTestBase
{
    private const string MissingFeatureMessage = "The native Zerobus library was built without the 'avro' feature. Rebuild it with --features avro to use Avro streams.";

    [SetUp]
    public void RequireDefaultNativeLibrary()
    {
        if (Environment.GetEnvironmentVariable("ZEROBUS_TEST_FFI_NO_AVRO") != "1")
            Assert.Ignore("This test requires a native library built without avro.");

        var fileName = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
            ? "zerobus_ffi.dll"
            : RuntimeInformation.IsOSPlatform(OSPlatform.OSX)
                ? "libzerobus_ffi.dylib"
                : "libzerobus_ffi.so";
        var path = Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.RuntimeIdentifier, "native", fileName);
        var library = NativeLibrary.Load(path);
        try
        {
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_avro_stream_with_auth", out _), Is.False);
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_avro_stream_with_auth_async", out _), Is.False);
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_stream_ingest_avro_record", out _), Is.False);
        }
        finally
        {
            NativeLibrary.Free(library);
        }
    }

    [Test]
    public async Task AvroFactories_WithoutAvroSymbols_ThrowNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var properties = CreateAvroTableProperties();
        var options = CreateDefaultOptions();

        var oauth = Assert.Throws<ZerobusException>(() => sdk.CreateAvroStream(properties, StreamAuth.OAuth("id", "secret"), options));
        var headers = Assert.Throws<ZerobusException>(
            () => sdk.CreateAvroStream(properties, StreamAuth.Headers(new TestHeadersProvider()), options));

        foreach (var error in new[] { oauth, headers })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.RawMessage, Is.EqualTo(MissingFeatureMessage));
        }
    }

    [Test]
    public async Task AvroFactoriesAsync_WithoutAvroSymbols_ThrowNonRetryableZerobusException()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var properties = CreateAvroTableProperties();
        var options = CreateDefaultOptions();

        var oauth = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateAvroStreamAsync(properties, StreamAuth.OAuth("id", "secret"), options);
        });
        var headers = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateAvroStreamAsync(properties, StreamAuth.Headers(new TestHeadersProvider()), options);
        });

        foreach (var error in new[] { oauth, headers })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(error.RawMessage, Is.EqualTo(MissingFeatureMessage));
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task MissingFeatureReleasesHeadersProvider(bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var weak = CreateWithMissingFeature(sdk, asyncCreate);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False, "Missing Avro symbol retained the provider");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference CreateWithMissingFeature(ZerobusSdk sdk, bool asyncCreate)
    {
        var provider = new TestHeadersProvider();
        var weak = new WeakReference(provider);
        var auth = StreamAuth.Headers(provider);
        if (asyncCreate)
            Assert.Throws<ZerobusException>(() => sdk.CreateAvroStreamAsync(CreateAvroTableProperties(), auth).GetAwaiter().GetResult());
        else
            Assert.Throws<ZerobusException>(() => sdk.CreateAvroStream(CreateAvroTableProperties(), auth));
        return weak;
    }

    private static TableProperties CreateAvroTableProperties() =>
        new(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema };
}
