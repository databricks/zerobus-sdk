using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture, NonParallelizable]
public class ObservabilityTests
{
    [Test]
    public async Task LoggerIsSharedUntilLastSdkDisposesAndProviderFailuresAreIsolated()
    {
        using var factory = new TestLogger();
        using var other = new TestLogger();
        using var first = Build(factory);
        using var second = Build(factory);
        first.Dispose();
        Assert.Throws<InvalidOperationException>(() => Build(other));
        var error = new InvalidOperationException("application error");
        NativeLogger.LogError("first", error);
        NativeLogger.LogError("second", error);
        var delivered = await factory.Received.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(delivered, Is.SameAs(error));
        second.Dispose();
        Assert.That(factory.Disposed, Is.False);
        using var replacement = Build(other);
    }

    [Test]
    public void BuilderReleasesRegistrationOnFailureAndValidatesFactory()
    {
        using var factory = new TestLogger();
        using var other = new TestLogger();
        using var builder = ZerobusSdk.CreateBuilder();
        Assert.Throws<ArgumentNullException>(() => builder.LoggerFactory(null!));
        Assert.Throws<ZerobusException>(() => builder.LoggerFactory(factory).Build());
        Assert.Throws<ObjectDisposedException>(() => builder.LoggerFactory(factory));
        using var replacement = Build(other);
    }

    private static ZerobusSdk Build(ILoggerFactory factory) =>
        ZerobusSdk.CreateBuilder().Endpoint("https://localhost:1234").LoggerFactory(factory).Build();

    private sealed class TestLogger : ILoggerFactory, ILogger
    {
        internal bool Disposed { get; private set; }
        internal TaskCompletionSource<Exception> Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ILogger CreateLogger(string categoryName) => this;
        public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;
        public void Log<TState>(LogLevel logLevel, EventId id, TState state, Exception? error, Func<TState, Exception?, string> format)
        {
            if (error is null) return;
            if (format(state, error).Contains("first", StringComparison.Ordinal)) throw new InvalidOperationException("failed provider");
            Received.TrySetResult(error);
        }

        public void Dispose() => Disposed = true;
    }
}
