using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture, NonParallelizable]
public class ManagedErrorLoggingTests
{
    [Test]
    public async Task CallbackExceptionsUseTheRegisteredFactoryWithoutBlockingDelivery()
    {
        using var factory = new TestLogger();
        var callback = new ThrowingCallback();
        var key = AckCallbackRegistry.Register(callback);
        ZerobusSdk.SetLoggerFactory(factory);
        try
        {
            var dispatch = Task.Run(() => AckCallbackRegistry.DispatchAck(key, 7));
            await factory.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await dispatch.WaitAsync(TimeSpan.FromSeconds(5));
            AckCallbackRegistry.DispatchError(key, 8, "rejection");
            factory.Release.TrySetResult();
            var error = await factory.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(error, Is.SameAs(callback.Second));
            Assert.That(factory.ReentrantRegistrationRejected, Is.True);
        }
        finally
        {
            factory.Release.TrySetResult();
            AckCallbackRegistry.Release(key);
            ZerobusSdk.SetLoggerFactory(null);
        }
    }

    private sealed class ThrowingCallback : IAckCallback
    {
        internal readonly Exception Second = new InvalidOperationException("second failure");
        public void OnAck(long offset) => throw new InvalidOperationException("first failure");
        public void OnError(long offset, string errorMessage) => throw Second;
    }

    private sealed class TestLogger : ILoggerFactory, ILogger
    {
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Exception> Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal bool ReentrantRegistrationRejected { get; private set; }

        public ILogger CreateLogger(string categoryName) => this;
        public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Error;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? error, Func<TState, Exception?, string> format)
        {
            if (error is null) return;
            if (Started.TrySetResult())
            {
                Release.Task.Wait(TimeSpan.FromSeconds(10));
                try { ZerobusSdk.SetLoggerFactory(null); }
                catch (InvalidOperationException) { ReentrantRegistrationRejected = true; }
                throw new InvalidOperationException("provider failed");
            }
            Received.TrySetResult(error);
        }

        public void Dispose() { }
    }
}
