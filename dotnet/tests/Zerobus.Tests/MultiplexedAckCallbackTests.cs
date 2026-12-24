using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

/// <summary>
/// The multiplexed ack bridge: the native trampolines and free hook.
/// </summary>
/// <remarks>
/// <see cref="MultiplexedAckCallbackRegistry.Count"/> is process-wide, so
/// these tests don't run in parallel with each other.
/// </remarks>
[TestFixture]
[NonParallelizable]
public class MultiplexedAckCallbackTests
{
    private sealed class RecordingCallback : IMultiplexedAckCallback
    {
        public List<long> Acks { get; } = [];
        public List<(long Id, string Message)> Errors { get; } = [];
        public bool ThrowOnce { get; set; }

        public void OnAck(long messageId)
        {
            if (TakeThrow())
                throw new InvalidOperationException("OnAck test exception");
            Acks.Add(messageId);
        }

        public void OnError(long messageId, string errorMessage)
        {
            if (TakeThrow())
                throw new InvalidOperationException("OnError test exception");
            Errors.Add((messageId, errorMessage));
        }

        private bool TakeThrow()
        {
            if (!ThrowOnce)
                return false;
            ThrowOnce = false;
            return true;
        }
    }

    // A lane-63 message ID: the sign bit is set, so it is negative.
    private const long NegativeId = (63L << 58) | 7;

    // The pointers NativeParameters returns pass IDs and messages through,
    // contain callback exceptions, and the free hook removes the entry once.
    [Test]
    public unsafe void NativeParameters_DispatchAndFreeOnce()
    {
        Assert.That(NegativeId, Is.LessThan(0));
        var callback = new RecordingCallback();
        var baseline = MultiplexedAckCallbackRegistry.Count;
        var key = MultiplexedAckCallbackRegistry.Register(callback);
        const string message = "échec: ошибка ✓";
        var nativeMessage = Marshal.StringToCoTaskMemUTF8(message);
        var log = new CapturingTraceListener();
        Trace.Listeners.Add(log);
        try
        {
            var (onAckPtr, onErrorPtr, userData, freePtr) = MultiplexedAckCallbackRegistry.NativeParameters(key);
            var onAck = (delegate* unmanaged[Cdecl]<long, IntPtr, void>)onAckPtr;
            var onError = (delegate* unmanaged[Cdecl]<long, IntPtr, IntPtr, void>)onErrorPtr;
            var free = (delegate* unmanaged[Cdecl]<IntPtr, void>)freePtr;
            Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline + 1));

            onAck(NegativeId, userData);
            onError(NegativeId, nativeMessage, userData);
            onError(5, IntPtr.Zero, userData);
            callback.ThrowOnce = true;
            Assert.DoesNotThrow(() => onAck(1, userData));
            onAck(2, userData);
            callback.ThrowOnce = true;
            Assert.DoesNotThrow(() => onError(3, nativeMessage, userData));

            Assert.That(callback.Acks, Is.EqualTo(new[] { NegativeId, 2L }));
            Assert.That(callback.Errors, Is.EqualTo(new[] { (NegativeId, message), (5L, string.Empty) }));
            // Each contained exception is reported with its method and ID.
            Assert.That(log.Text, Does.Contain("IMultiplexedAckCallback.OnAck(message ID 1) threw"));
            Assert.That(log.Text, Does.Contain("IMultiplexedAckCallback.OnError(message ID 3) threw"));

            free(userData);
            Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline), "the free hook removes the entry");
            free(userData);
            Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline), "a second free is a no-op");
            onAck(9, userData);
            Assert.That(callback.Acks, Is.EqualTo(new[] { NegativeId, 2L }), "no dispatch after the free");
        }
        finally
        {
            Trace.Listeners.Remove(log);
            Marshal.FreeCoTaskMem(nativeMessage);
            MultiplexedAckCallbackRegistry.Release(key);
        }
    }
}
