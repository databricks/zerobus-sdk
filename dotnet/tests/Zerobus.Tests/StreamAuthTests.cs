using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class StreamAuthTests
{
    private sealed class Provider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    [Test]
    public void FactoriesValidateArgumentsAndDoNotExposeSecrets()
    {
        Assert.Throws<ArgumentNullException>(() => StreamAuth.OAuth(null!, "secret"));
        Assert.Throws<ArgumentException>(() => StreamAuth.OAuth("", "secret"));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.OAuth("id", null!));
        Assert.Throws<ArgumentException>(() => StreamAuth.OAuth("id", ""));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Headers(null!));
        Assert.That(StreamAuth.OAuth("id", "secret").ToString(), Does.Not.Contain("secret"));
        Assert.That(StreamAuth.Headers(new Provider()).ToString(), Is.EqualTo("StreamAuth.Headers"));
    }

    [Test]
    public void NativeMirrorInitializesOnlyFieldsForSelectedKind()
    {
        using var oauth = NativeStreamAuth.Create(StreamAuth.OAuth("id", "secret"));
        Assert.That(oauth.Value.Kind, Is.EqualTo(CStreamAuthKind.OAuth));
        Assert.That(oauth.Value.ClientId, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(oauth.Value.HeadersCallback, Is.EqualTo(IntPtr.Zero));
        using var headers = NativeStreamAuth.Create(StreamAuth.Headers(new Provider()));
        Assert.That(headers.Value.Kind, Is.EqualTo(CStreamAuthKind.HeadersProvider));
        Assert.That(headers.Value.HeadersCallback, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(headers.Value.UserData, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(headers.Value.FreeUserData, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(headers.Value.ClientId, Is.EqualTo(IntPtr.Zero));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void FailedNativeCreateReleasesProvider(bool asyncCreate)
    {
        var weak = FailCreate(asyncCreate);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False, "Native create retained the provider after failure");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailCreate(bool asyncCreate)
    {
        var provider = new Provider();
        var weak = new WeakReference(provider);
        var auth = StreamAuth.Headers(provider);
        var options = NativeInterop.ConvertConfig(null);
        if (asyncCreate)
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateStreamWithAuthAsync(
                IntPtr.Zero, "table", [], auth, ref options).GetAwaiter().GetResult());
        else
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateStreamWithAuth(
                IntPtr.Zero, "table", [], auth, ref options));
        return weak;
    }
    [TestCase(false)]
    [TestCase(true)]
    public void FailedAvroNativeCreateReleasesProvider(bool asyncCreate)
    {
        var weak = FailAvroCreate(asyncCreate);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False, "Avro create retained the provider after failure");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailAvroCreate(bool asyncCreate)
    {
        var provider = new Provider();
        var weak = new WeakReference(provider);
        var auth = StreamAuth.Headers(provider);
        var options = NativeInterop.ConvertConfig(null);
        if (asyncCreate)
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateAvroStreamWithAuthAsync(
                IntPtr.Zero, "table", "{}", auth, ref options).GetAwaiter().GetResult());
        else
            Assert.Throws<ZerobusException>(() => NativeInterop.SdkCreateAvroStreamWithAuth(
                IntPtr.Zero, "table", "{}", auth, ref options));
        return weak;
    }

}
