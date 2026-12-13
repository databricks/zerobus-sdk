using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class IdpTokenBridgeTests
{
    [TestCase("jwt-1")]
    [TestCase("jwt-😀")]
    public void NativeCallback_ValidToken_ReturnsUtf8Token(string token)
    {
        var result = InvokeCallback(() => token);
        try
        {
            Assert.That(Marshal.PtrToStringUTF8(result.Token), Is.EqualTo(token));
            Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
        }
        finally
        {
            FreeResult(result);
        }
    }

    [TestCase(null)]
    [TestCase("")]
    [TestCase("a\0b")]
    public void NativeCallback_InvalidToken_ReturnsNonRetryableError(string? token)
    {
        var result = InvokeCallback(() => token!);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(result.IsRetryable, Is.Zero);
            if (!string.IsNullOrEmpty(token))
                Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Not.Contain(token));
        }
        finally
        {
            FreeResult(result);
        }
    }

    [TestCase("retryable", true)]
    [TestCase("permanent", false)]
    [TestCase("ordinary", true)]
    [TestCase("nul", true)]
    public void NativeCallback_Exception_ReturnsErrorAndRetryFlag(string kind, bool retryable)
    {
        Exception exception = kind switch
        {
            "retryable" => new ZerobusException("idp down", true),
            "permanent" => new ZerobusException("idp down", false),
            "ordinary" => new InvalidOperationException("idp down"),
            _ => new ZerobusException("a\0b", true),
        };
        var result = InvokeCallback(() => throw exception);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(result.IsRetryable, Is.EqualTo(retryable ? (byte)1 : (byte)0));
        }
        finally
        {
            FreeResult(result);
        }
    }

    private static CIdpToken InvokeCallback(Func<string> supplier)
    {
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier), supplier);
        try
        {
            return IdpTokenBridge.NativeCallback(handle);
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
        }
    }

    private static void FreeResult(CIdpToken result)
    {
        if (result.Token != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.Token);
        if (result.ErrorMessage != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.ErrorMessage);
    }
}

#if DEBUG
[TestFixture]
[NonParallelizable]
public class IdpTokenBridgeOwnershipTests
{
    [Test]
    public void NativeFree_ReleasesHandleAndBridge()
    {
        Func<string> supplier = () => "jwt";
        var unmatched = IdpTokenBridge.UnmatchedFrees;
        var (userData, weak) = AllocBridgeHandle(supplier);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(1));
        IdpTokenBridge.NativeFree(userData);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
        Assert.That(IdpTokenBridge.UnmatchedFrees, Is.EqualTo(unmatched));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (IntPtr userData, WeakReference weak) AllocBridgeHandle(Func<string> supplier)
    {
        var bridge = new IdpTokenBridge(supplier);
        return (IdpTokenBridge.AllocHandle(bridge, supplier), new WeakReference(bridge));
    }
}
#endif
