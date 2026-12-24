using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamDiagnosticsTests
{
    [Test]
    public void LogDisposeFailure_WithoutLoggerFactory_WritesToConsoleError()
    {
        var original = Console.Error;
        using var captured = new StringWriter();
        try
        {
            ZerobusSdk.SetLoggerFactory(null);
            Console.SetError(captured);
            var exception = new ZerobusException("close failed", false, ZerobusErrorCode.InvalidState, null);

            StreamDiagnostics.LogDisposeFailure(exception);
        }
        finally
        {
            Console.SetError(original);
        }

        var text = captured.ToString();
        Assert.That(text, Does.Contain("Zerobus stream close failed during disposal"));
        Assert.That(text, Does.Contain("close failed"));
    }

    [Test]
    public void LogDisposeFailure_ProviderThrows_FallsBackToConsoleError()
    {
        var original = Console.Error;
        using var captured = new StringWriter();
        try
        {
            ZerobusSdk.SetLoggerFactory(new ThrowOnLogFactory());
            Console.SetError(captured);
            var exception = new ZerobusException("close failed", false, ZerobusErrorCode.InvalidState, null);

            StreamDiagnostics.LogDisposeFailure(exception);
        }
        finally
        {
            Console.SetError(original);
            ZerobusSdk.SetLoggerFactory(null);
        }

        Assert.That(captured.ToString(), Does.Contain("close failed"));
    }

    private sealed class ThrowOnLogFactory : ILoggerFactory
    {
        public void AddProvider(ILoggerProvider provider) { }
        public void Dispose() { }
        public ILogger CreateLogger(string categoryName) => new ThrowOnLogLogger();

        private sealed class ThrowOnLogLogger : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter) => throw new InvalidOperationException("provider failed");
        }
    }
}
