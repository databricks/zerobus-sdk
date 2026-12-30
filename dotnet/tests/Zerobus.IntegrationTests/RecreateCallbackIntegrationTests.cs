#pragma warning disable ZEROBUS0001
using System.Reflection;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class RecreateCallbackIntegrationTests : IntegrationTestBase
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task SyncRecreateFromHeadersProviderFailsBeforeConsumingSource(bool asyncProvider)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("source"),
            MockResponses.CreateStreamResponse("other"),
            MockResponses.CreateStreamResponse("replacement"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var table = new TableProperties(TestTableName);
        var options = CreateDefaultOptions() with { RecordType = RecordType.Json };
        using var source = sdk.CreateStream(table, StreamAuth.Headers(new TestHeadersProvider()), options);
        source.Close();

        var provider = new RecreatingHeadersProvider(sdk, source, asyncProvider);
        using var other = await Task.Run(() => sdk.CreateStream(table, StreamAuth.Headers(provider), options))
            .WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(provider.Error?.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
        Assert.That(provider.Error!.IsRetryable, Is.False);
        Assert.That(provider.Error.RawMessage, Is.EqualTo(
            "Cannot recreate a stream synchronously from a native callback. Start RecreateStreamAsync on another thread and return from the callback without waiting for it."));
        using var replacement = sdk.RecreateStream(source);
    }

    private sealed class RecreatingHeadersProvider(ZerobusSdk sdk, ZerobusStream source, bool asyncProvider) : IHeadersProvider
    {
        public ZerobusException? Error { get; private set; }

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            if (asyncProvider) await Task.Yield();
            return GetHeaders();
        }

        public IDictionary<string, string> GetHeaders()
        {
            try
            {
                using var unexpected = sdk.RecreateStream(source);
            }
            catch (ZerobusException ex)
            {
                Error = ex;
            }
            return new TestHeadersProvider().GetHeaders();
        }
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task RecreateLetsHeadersProviderUseSource(bool dispose, bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.CreateStreamResponse("replacement"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new ReentrantHeadersProvider(dispose);
        using var source = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(provider), CreateDefaultOptions() with { RecordType = RecordType.Json });
        source.Close();
        provider.Source = source;

        var recreate = asyncRecreate
            ? sdk.RecreateStreamAsync(source)
            : Task.Run(() => sdk.RecreateStream(source));
        using var replacement = await recreate.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(provider.Reentered, Is.True);
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task HeadersProviderCanDisposeSdkDuringRecreate(bool asyncProvider, bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.CreateStreamResponse("replacement"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new DisposeSdkOnRecreateProvider(asyncProvider);
        using var source = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(provider), CreateDefaultOptions() with { RecordType = RecordType.Json });
        source.Close();
        provider.Sdk = sdk;

        var recreate = asyncRecreate
            ? sdk.RecreateStreamAsync(source)
            : Task.Run(() => sdk.RecreateStream(source));
        using var replacement = await recreate.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(provider.Disposed, Is.True);
        replacement.Flush();
    }

    private sealed class DisposeSdkOnRecreateProvider(bool asyncProvider) : IHeadersProvider
    {
        public ZerobusSdk? Sdk { get; set; }
        public bool Disposed { get; private set; }

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            if (asyncProvider) await Task.Yield();
            return GetHeaders();
        }

        public IDictionary<string, string> GetHeaders()
        {
            // Only the replacement's header call disposes the SDK. The bounded wait keeps a regression from hanging the callback.
            if (Sdk is { } sdk)
            {
                Sdk = null;
                if (!Task.Run(sdk.Dispose).Wait(TimeSpan.FromSeconds(5)))
                    throw new TimeoutException("SDK disposal timed out");
                Disposed = true;
            }
            return new TestHeadersProvider().GetHeaders();
        }
    }

    [Test]
    public async Task HeadersProviderCanDisposeSdkDuringCreate()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("created")]);
        using var sdk = CreateDefaultSdk(fixture);
        var provider = new DisposeSdkProvider(sdk);

        using var stream = await Task.Run(() => sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(provider), CreateDefaultOptions() with { RecordType = RecordType.Json }))
            .WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(provider.Disposed, Is.True);
        var sdkPtr = typeof(ZerobusSdk).GetField("_ptr", BindingFlags.Instance | BindingFlags.NonPublic)!;
        Assert.That((IntPtr)sdkPtr.GetValue(sdk)!, Is.EqualTo(IntPtr.Zero),
            "the last admitted create must free the native SDK");
        Assert.Throws<ObjectDisposedException>(() => sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(provider), CreateDefaultOptions() with { RecordType = RecordType.Json }));
    }

    private sealed class DisposeSdkProvider(ZerobusSdk sdk) : IHeadersProvider
    {
        public bool Disposed { get; private set; }

        public IDictionary<string, string> GetHeaders()
        {
            sdk.Dispose();
            Disposed = true;
            return new TestHeadersProvider().GetHeaders();
        }
    }

    private sealed class ReentrantHeadersProvider(bool dispose) : IHeadersProvider
    {
        public ZerobusStream? Source { get; set; }
        public bool Reentered { get; private set; }

        public IDictionary<string, string> GetHeaders()
        {
            if (Source is { } source)
            {
                // Bound the wait so a regression does not leave the native callback blocked forever.
                if (!Task.Run(dispose ? source.Dispose : source.Close).Wait(TimeSpan.FromSeconds(3)))
                    throw new TimeoutException("The source stream could not be used from the headers provider.");
                Reentered = true;
            }
            return new TestHeadersProvider().GetHeaders();
        }
    }

}
