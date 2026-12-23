using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[NonParallelizable]
public class NativeLoggingIntegrationTests : IntegrationTestBase
{
    private const string Core = "Databricks.Zerobus.Core";
    private const string Connection = Core + ".stream.grpc.connection";
    private const string Close = Core + ".stream.grpc.close";

    [Test]
    public async Task NativeEvents_ReachFactoryAndUnsetStopsDelivery()
    {
        var provider = new RecordingLoggerProvider();
        using var factory = LoggerFactory.Create(b => b.AddProvider(provider).AddFilter(Core, LogLevel.Information));
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        try
        {
            ZerobusSdk.SetLoggerFactory(factory);
            CreateAndDispose(fixture, sdk, "logging-open");
            WaitFor(() => provider.Has("logging-open", Connection) && provider.Has("logging-open", Close));
            Assert.That(provider.Entries.Any(e => e.Category == Connection && e.Level == LogLevel.Information && e.Message.Contains("stream_id=logging-open")), Is.True);
            Assert.That(provider.Entries.Any(e => e.Category == Close && e.Level == LogLevel.Information && e.Message.Contains("stream_id=logging-open")), Is.True);

            ZerobusSdk.SetLoggerFactory(null);
            CreateAndDispose(fixture, sdk, "logging-unset");
            Barrier(fixture, sdk, provider, "logging-unset", "logging-barrier-unset");
        }
        finally
        {
            ZerobusSdk.SetLoggerFactory(null);
        }
    }

    [Test]
    public async Task NativeMinimumLevel_UsesRootsRatherThanChildFilters()
    {
        var provider = new RecordingLoggerProvider();
        using var factory = LoggerFactory.Create(b => b.AddProvider(provider)
            .AddFilter(Core, LogLevel.Warning)
            .AddFilter(Core + ".stream", LogLevel.Information)
            .AddFilter("Databricks.Zerobus.Native", LogLevel.Warning));
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        try
        {
            ZerobusSdk.SetLoggerFactory(factory);
            CreateAndDispose(fixture, sdk, "logging-filtered");
            Barrier(fixture, sdk, provider, "logging-filtered", "logging-barrier-filtered");
        }
        finally
        {
            ZerobusSdk.SetLoggerFactory(null);
        }
    }

    [Test]
    public async Task Replacement_WaitsForCallbackAndRejectsContendedReentry()
    {
        using var entered = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        using var started = new ManualResetEventSlim();
        using var reentryReturned = new ManualResetEventSlim();
        var returned = 0;
        var lateCalls = 0;
        var blocked = 0;
        Exception? reentry = null;
        var first = new RecordingLoggerProvider();
        first.OnCreate = category =>
        {
            if (Volatile.Read(ref returned) != 0) Interlocked.Increment(ref lateCalls);
            if (category != Connection || Interlocked.Exchange(ref blocked, 1) != 0) return;
            entered.Set();
            gate.Wait();
            try { ZerobusSdk.SetLoggerFactory(null); }
            catch (Exception ex) { reentry = ex; }
            reentryReturned.Set();
        };
        first.OnLog = () => { if (Volatile.Read(ref returned) != 0) Interlocked.Increment(ref lateCalls); };
        var second = new RecordingLoggerProvider();
        using var factoryA = LoggerFactory.Create(b => b.AddProvider(first).AddFilter(Core, LogLevel.Information));
        using var factoryB = LoggerFactory.Create(b => b.AddProvider(second).AddFilter(Core, LogLevel.Information));
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        Task? setter = null;
        try
        {
            ZerobusSdk.SetLoggerFactory(factoryA);
            CreateAndDispose(fixture, sdk, "logging-blocked");
            Assert.That(entered.Wait(TimeSpan.FromSeconds(5)), Is.True);
            setter = Task.Run(() =>
            {
                started.Set();
                ZerobusSdk.SetLoggerFactory(factoryB);
                Volatile.Write(ref returned, 1);
            });
            Assert.That(started.Wait(TimeSpan.FromSeconds(5)), Is.True);
            // No observable "setter is blocked" state: a setter that returns
            // early would complete inside this window.
            Assert.That(setter.Wait(TimeSpan.FromMilliseconds(300)), Is.False);
            gate.Set();
            // Without the re-entry guard, the callback blocks on the lock the
            // setter holds while it waits for the callback.
            if (!reentryReturned.Wait(TimeSpan.FromSeconds(5))) Assert.Fail("callback deadlocked");
            await setter.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(reentry, Is.TypeOf<InvalidOperationException>());
            CreateAndDispose(fixture, sdk, "logging-replaced");
            WaitFor(() => second.Has("logging-replaced", Connection));
            Assert.That(lateCalls, Is.Zero);
        }
        finally
        {
            gate.Set();
            // A deadlocked setter holds the bridge lock, so unsetting would hang the run.
            if (setter is not null && !SpinWait.SpinUntil(() => setter.IsCompleted, TimeSpan.FromSeconds(5)))
                Assert.Fail("SetLoggerFactory deadlocked");
            ZerobusSdk.SetLoggerFactory(null);
        }
    }

    private static void CreateAndDispose(MockServerFixture fixture, ZerobusSdk sdk, string id)
    {
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.CreateStreamResponse(id)]);
        using var stream = sdk.CreateProtoStream(CreateTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
    }

    // The native forwarder delivers in FIFO order, so a leaked record of the
    // tested stream arrives before the barrier stream's close event.
    private static void Barrier(MockServerFixture fixture, ZerobusSdk sdk, RecordingLoggerProvider tested, string testedId, string barrierId)
    {
        var sentinel = new RecordingLoggerProvider();
        using var factory = LoggerFactory.Create(b => b.AddProvider(sentinel).SetMinimumLevel(LogLevel.Trace));
        try
        {
            ZerobusSdk.SetLoggerFactory(factory);
            CreateAndDispose(fixture, sdk, barrierId);
            WaitFor(() => sentinel.Has(barrierId, Close));
            Assert.That(tested.Has(testedId), Is.False);
            Assert.That(sentinel.Has(testedId), Is.False);
        }
        finally
        {
            ZerobusSdk.SetLoggerFactory(null);
        }
    }

    private static void WaitFor(Func<bool> predicate) =>
        Assert.That(SpinWait.SpinUntil(predicate, TimeSpan.FromSeconds(5)), Is.True);

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, string Message)> Entries { get; } = new();
        public Action<string>? OnCreate { get; set; }
        public Action? OnLog { get; set; }
        public bool Has(string id, string? category = null) => Entries.Any(e =>
            (category is null || e.Category == category) && e.Message.Contains("stream_id=" + id));
        public ILogger CreateLogger(string categoryName)
        {
            OnCreate?.Invoke(categoryName);
            return new RecordingLogger(this, categoryName);
        }
        public void Dispose() { }
        private sealed class RecordingLogger(RecordingLoggerProvider provider, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel level, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                provider.OnLog?.Invoke();
                provider.Entries.Enqueue((category, level, formatter(state, exception)));
            }
        }
    }
}
