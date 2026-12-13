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

    private static IEnumerable<TestCaseData> InvalidTokens()
    {
        // Names avoid embedding a raw NUL byte in the discovered test name.
        yield return new TestCaseData(null, Array.Empty<string>()).SetArgDisplayNames("null");
        yield return new TestCaseData(string.Empty, Array.Empty<string>()).SetArgDisplayNames("empty");
        yield return new TestCaseData("s3cret\0tail", new[] { "s3cret", "tail" }).SetArgDisplayNames("interior NUL");
    }

    [TestCaseSource(nameof(InvalidTokens))]
    public void NativeCallback_InvalidToken_ReturnsNonRetryableError(string? token, string[] tokenParts)
    {
        var result = InvokeCallback(() => token!);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(result.IsRetryable, Is.Zero);
            foreach (var part in tokenParts)
                Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Not.Contain(part));
        }
        finally
        {
            FreeResult(result);
        }
    }

    [TestCase("retryable", true, "idp down")]
    [TestCase("permanent", false, "idp down")]
    [TestCase("ordinary", true, "idp down")]
    [TestCase("nul", true, "The identity-provider token supplier failed.")]
    public void NativeCallback_Exception_ReturnsErrorAndRetryFlag(string kind, bool retryable, string expectedMessage)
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
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo(expectedMessage));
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
