using System.Reflection;
using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class RecreateLifetimeIntegrationTests : IntegrationTestBase
{
    private static readonly FieldInfo DisposedField = typeof(ZerobusStream).GetField(
        "_disposed", BindingFlags.Instance | BindingFlags.NonPublic)!;

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeSourceDuringRecreateWaitsForNativeCall(bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "replacement", WaitForSignal = gate.Task },
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions() with { RecordType = RecordType.Json });
        original.Close();
        var recreate = asyncRecreate
            ? sdk.RecreateStreamAsync(original)
            : Task.Run(() => sdk.RecreateStream(original));
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            var dispose = Task.Run(original.Dispose);
            await WaitUntilAsync(() => (int)DisposedField.GetValue(original)! != 0);
            Assert.That(dispose.IsCompleted, Is.False, "Source was freed before native recreation completed");
            gate.TrySetResult();
            using var recreated = await recreate.WaitAsync(TimeSpan.FromSeconds(10));
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            for (int i = 0; i < 2; i++) recreated.IngestRecord($$"""{"id":{{i}}}""");
            recreated.Flush();
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeDuringRecreateReturnsReplayedRecords(bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.Unavailable, "ack failure"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "replacement", WaitForSignal = gate.Task },
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions() with { RecordType = RecordType.Json });
        for (int i = 0; i < 2; i++) original.IngestRecord($$"""{"id":{{i}}}""");
        Assert.Throws<ZerobusException>(() => original.Flush());
        var unacked = original.GetUnackedRecords();
        Assert.That(unacked, Has.Length.EqualTo(2));
        var writesBeforeReplay = fixture.MockServer.GetWriteCount();
        var recreate = asyncRecreate
            ? sdk.RecreateStreamAsync(original)
            : Task.Run(() => sdk.RecreateStream(original));
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            var dispose = Task.Run(original.Dispose);
            await WaitUntilAsync(() => (int)DisposedField.GetValue(original)! != 0);
            gate.TrySetResult();
            using var recreated = await recreate.WaitAsync(TimeSpan.FromSeconds(10));
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            recreated.Flush();
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(writesBeforeReplay + (ulong)unacked.Length));
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [Test]
    public async Task ConcurrentRecreatesReplayUnackedRecordsOnlyOnce()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.Unavailable, "ack failure"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "replacement", WaitForSignal = gate.Task },
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions() with { RecordType = RecordType.Json });
        for (int i = 0; i < 2; i++) original.IngestRecord($$"""{"id":{{i}}}""");
        Assert.Throws<ZerobusException>(() => original.Flush());
        var unacked = original.GetUnackedRecords();
        Assert.That(unacked, Has.Length.EqualTo(2));
        var writesBeforeReplay = fixture.MockServer.GetWriteCount();
        var first = sdk.RecreateStreamAsync(original);
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            var second = sdk.RecreateStreamAsync(original);
            Assert.That(second.IsCompleted, Is.False);
            Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.EqualTo(2));
            gate.TrySetResult();
            using var result = await first.WaitAsync(TimeSpan.FromSeconds(10));
            result.Flush();
            Assert.ThrowsAsync<ObjectDisposedException>(async () => await second.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.EqualTo(2));
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(writesBeforeReplay + (ulong)unacked.Length));
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task FailedRecreateReleasesGateForRetry(bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.InvalidArgument, "recreate failed"),
            MockResponses.CreateStreamResponse("retry"),
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions() with { RecordType = RecordType.Json });
        original.Close();
        if (asyncRecreate)
            Assert.ThrowsAsync<ZerobusException>(async () => await sdk.RecreateStreamAsync(original));
        else
            Assert.Throws<ZerobusException>(() => sdk.RecreateStream(original));
        using var recreated = asyncRecreate
            ? await sdk.RecreateStreamAsync(original).WaitAsync(TimeSpan.FromSeconds(10))
            : sdk.RecreateStream(original);
        for (int i = 0; i < 2; i++) recreated.IngestRecord($$"""{"id":{{i}}}""");
        recreated.Flush();
    }

    [Test]
    public async Task FailedReplacementTransferReleasesNativeStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse("candidate")]);
        var (sdkPtr, candidate, provider) = CreateRawCandidate(fixture);
        var transferred = false;
        try
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.That(provider.IsAlive, Is.True, "The native candidate must own its provider before transfer");
            using var source = new ZerobusStream(IntPtr.Zero);
            var lifetimeLock = (ReaderWriterLockSlim)typeof(ZerobusStream).GetField(
                "_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source)!;
            lifetimeLock.Dispose();
            transferred = true;
            Assert.Throws<ObjectDisposedException>(() => source.CompleteRecreate(candidate));
        }
        finally
        {
            if (!transferred) NativeMethods.StreamFree(candidate);
            NativeMethods.SdkFree(sdkPtr);
        }

        for (int i = 0; i < 100 && provider.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            await Task.Delay(20);
        }
        Assert.That(provider.IsAlive, Is.False, "Failed transfer leaked the native stream and its provider");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (IntPtr Sdk, IntPtr Stream, WeakReference Provider) CreateRawCandidate(MockServerFixture fixture)
    {
        var provider = new TestHeadersProvider();
        var weak = new WeakReference(provider);
        var builder = NativeInterop.SdkBuilderNew();
        try
        {
            NativeMethods.SdkBuilderEndpoint(builder, fixture.ServerUrl);
            NativeMethods.SdkBuilderDisableTls(builder);
        }
        catch
        {
            NativeMethods.SdkBuilderFree(builder);
            throw;
        }

        var sdkPtr = NativeInterop.SdkBuilderBuild(builder);
        try
        {
            var options = NativeInterop.ConvertConfig(CreateDefaultOptions() with { RecordType = RecordType.Json });
            var ptr = NativeInterop.SdkCreateStreamWithAuth(sdkPtr, TestTableName, [], StreamAuth.Headers(provider), ref options);
            try
            {
                NativeInterop.StreamClose(ptr);
                return (sdkPtr, ptr, weak);
            }
            catch
            {
                NativeMethods.StreamFree(ptr);
                throw;
            }
        }
        catch
        {
            NativeMethods.SdkFree(sdkPtr);
            throw;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(10, timeout.Token);
    }
}
