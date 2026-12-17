using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class StreamRecreateLifetimeTests
{
    [Test]
    public void DisposedSourceRejectsSyncRecreationBeforeNativeCall()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using var stream = new ZerobusStream(IntPtr.Zero);
        stream.Dispose();
        var called = false;
        Assert.Throws<ObjectDisposedException>(() => stream.Recreate(_ => { called = true; return IntPtr.Zero; }));
        Assert.That(called, Is.False);
        Assert.Throws<ObjectDisposedException>(() => sdk.RecreateStream(stream));
    }

    [Test]
    public void DisposedSourceRejectsAsyncRecreationBeforeNativeCall()
    {
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        using var stream = new ZerobusStream(IntPtr.Zero);
        stream.Dispose();
        var called = false;
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await stream.RecreateAsync(_ => { called = true; return Task.FromResult(IntPtr.Zero); }));
        Assert.That(called, Is.False);
        Assert.ThrowsAsync<ObjectDisposedException>(async () => await sdk.RecreateStreamAsync(stream));
    }
}
