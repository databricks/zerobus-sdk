using System.Runtime.InteropServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class AckCallbackTests
{
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void AckOnAckDelegate(long offset, IntPtr userData);

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void AckOnErrorDelegate(long offset, IntPtr message, IntPtr userData);

    private sealed class RecordingCallback : IAckCallback
    {
        public List<long> Acks { get; } = [];
        public List<(long Offset, string Message)> Errors { get; } = [];
        public bool ThrowOnAck { get; set; }

        public void OnAck(long offset)
        {
            Acks.Add(offset);
            if (ThrowOnAck)
                throw new InvalidOperationException("callback failure");
        }

        public void OnError(long offset, string message)
        {
            Errors.Add((offset, message));
            throw new InvalidOperationException("callback failure");
        }
    }

    [TestCase(null, true, 5000UL)]
    [TestCase(0, true, 0UL)]
    [TestCase(250, true, 250UL)]
    public void ConvertConfig_CallbackMaxWaitTime_MapsToNativeFlagAndValue(int? millis, bool expectedHas, ulong expectedMs)
    {
        var options = StreamConfigurationOptions.Default with
        {
            CallbackMaxWaitTime = millis is { } ms ? TimeSpan.FromMilliseconds(ms) : null,
        };
        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.HasCallbackMaxWaitTimeMs, Is.EqualTo(expectedHas));
        Assert.That(native.CallbackMaxWaitTimeMs, Is.EqualTo(expectedMs));
    }

    [Test]
    public void ConvertConfig_InfiniteCallbackMaxWaitTime_ClearsNativeFlag()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default with
        {
            CallbackMaxWaitTime = Timeout.InfiniteTimeSpan,
        });

        Assert.That(native.HasCallbackMaxWaitTimeMs, Is.False);
    }

    [Test]
    public void ConvertConfig_WithoutCallback_LeavesCallbackPointersNull()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);

        Assert.That(native.AckOnAck, Is.EqualTo(IntPtr.Zero));
        Assert.That(native.AckOnError, Is.EqualTo(IntPtr.Zero));
        Assert.That(native.AckUserData, Is.EqualTo(IntPtr.Zero));
    }

    [Test]
    public void Attach_WithCallback_SetsPointersAndReleasesOnce()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);
        var callback = new RecordingCallback();

        var registration = AckCallbackRegistration.Attach(callback, ref native);

        Assert.That(registration, Is.Not.Null);
        Assert.That(native.AckOnAck, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(native.AckOnError, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(native.AckUserData, Is.Not.EqualTo(IntPtr.Zero));
        registration!.Release();
    }

    [Test]
    public void Attach_NullCallback_ReturnsNullAndLeavesPointersNull()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);

        var registration = AckCallbackRegistration.Attach(null, ref native);

        Assert.That(registration, Is.Null);
        Assert.That(native.AckOnAck, Is.EqualTo(IntPtr.Zero));
        Assert.That(native.AckUserData, Is.EqualTo(IntPtr.Zero));
    }

    [Test]
    public void Trampolines_DeliverOffsetsAndErrorText()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);
        var callback = new RecordingCallback();
        var registration = AckCallbackRegistration.Attach(callback, ref native)!;
        var onAck = Marshal.GetDelegateForFunctionPointer<AckOnAckDelegate>(native.AckOnAck);
        var onError = Marshal.GetDelegateForFunctionPointer<AckOnErrorDelegate>(native.AckOnError);
        var message = Marshal.StringToCoTaskMemUTF8("core failure");
        try
        {
            onAck(3, native.AckUserData);
            onError(4, message, native.AckUserData);
        }
        finally
        {
            Marshal.FreeCoTaskMem(message);
            registration.Release();
        }

        Assert.That(callback.Acks, Is.EqualTo(new long[] { 3 }));
        Assert.That(callback.Errors, Is.EqualTo(new[] { (4L, "core failure") }));
    }

    [Test]
    public void Trampolines_ContainCallbackExceptions_AndKeepDelivering()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);
        var callback = new RecordingCallback { ThrowOnAck = true };
        var registration = AckCallbackRegistration.Attach(callback, ref native)!;
        var onAck = Marshal.GetDelegateForFunctionPointer<AckOnAckDelegate>(native.AckOnAck);
        var onError = Marshal.GetDelegateForFunctionPointer<AckOnErrorDelegate>(native.AckOnError);
        var message = Marshal.StringToCoTaskMemUTF8("core failure");
        try
        {
            // Each call must return normally even though the callback throws.
            Assert.DoesNotThrow(() => onAck(1, native.AckUserData));
            Assert.DoesNotThrow(() => onError(2, message, native.AckUserData));
            callback.ThrowOnAck = false;
            Assert.DoesNotThrow(() => onAck(3, native.AckUserData));
        }
        finally
        {
            Marshal.FreeCoTaskMem(message);
            registration.Release();
        }

        Assert.That(callback.Acks, Is.EqualTo(new long[] { 1, 3 }));
    }

    [Test]
    public void Release_AfterLastReference_FreesHandleAndTrampolineIgnoresNull()
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);
        var callback = new RecordingCallback();
        var registration = AckCallbackRegistration.Attach(callback, ref native)!;
        var userData = native.AckUserData;
        var onAck = Marshal.GetDelegateForFunctionPointer<AckOnAckDelegate>(native.AckOnAck);

        registration.AddRef();
        registration.Release();
        onAck(1, userData);
        registration.Release();

        // A null user_data is ignored rather than dereferenced.
        Assert.DoesNotThrow(() => onAck(2, IntPtr.Zero));
        Assert.That(callback.Acks, Is.EqualTo(new long[] { 1 }));
    }
}
