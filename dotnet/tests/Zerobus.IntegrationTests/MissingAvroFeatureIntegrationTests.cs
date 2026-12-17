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
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_avro_stream", out _), Is.False);
            Assert.That(NativeLibrary.TryGetExport(library, "zerobus_sdk_create_avro_stream_async", out _), Is.False);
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

        var oauth = Assert.Throws<ZerobusException>(() => sdk.CreateAvroStream(properties, "id", "secret", options));
        var headers = Assert.Throws<ZerobusException>(
            () => sdk.CreateAvroStreamWithHeadersProvider(properties, new TestHeadersProvider(), options));

        foreach (var error in new[] { oauth, headers })
        {
            Assert.That(error!.IsRetryable, Is.False);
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
            await sdk.CreateAvroStreamAsync(properties, "id", "secret", options);
        });
        var headers = Assert.ThrowsAsync<ZerobusException>(async () =>
        {
            await sdk.CreateAvroStreamWithHeadersProviderAsync(properties, new TestHeadersProvider(), options);
        });

        foreach (var error in new[] { oauth, headers })
        {
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.RawMessage, Is.EqualTo(MissingFeatureMessage));
        }
    }

    private static TableProperties CreateAvroTableProperties() =>
        new(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema };
}
