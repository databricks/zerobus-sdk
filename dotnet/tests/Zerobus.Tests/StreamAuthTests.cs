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
    public void AdditionalAuthenticationModesValidateAndRedactCredentials()
    {
        Assert.Throws<ArgumentNullException>(() => StreamAuth.HeadersAsync(null!));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.PersonalAccessToken(null!));
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Federated(null!));
        Assert.Throws<ArgumentException>(() => StreamAuth.Federated(() => "external", " "));
        Assert.Throws<ArgumentException>(() => StreamAuth.Federated(() => "external", "client\0id"));
        Assert.Throws<ArgumentException>(() => StreamAuth.OAuth("id", "prefix\0suffix"));
        Assert.Throws<ArgumentException>(() => StreamAuth.PersonalAccessToken("prefix\0suffix"));
        var blank = Assert.Throws<ZerobusException>(() => StreamAuth.PersonalAccessToken("   "));
        Assert.That(blank!.IsRetryable, Is.False);
        Assert.That(blank.RawMessage, Is.EqualTo("personal access token must not be empty"));
        Assert.That(StreamAuth.PersonalAccessToken("secret").ToString(), Does.Not.Contain("secret"));
        Assert.That(StreamAuth.Federated(() => "secret").ToString(), Does.Not.Contain("secret"));
    }

    [Test]
    public void AccountFederationKeepsAnIdentityPerAuthValue()
    {
        var auth = StreamAuth.Federated(() => "external");
        using var first = NativeStreamAuth.Create(auth);
        using var second = NativeStreamAuth.Create(auth);
        using var separate = NativeStreamAuth.Create(StreamAuth.Federated(() => "external"));
        var identity = System.Runtime.InteropServices.Marshal.PtrToStringUTF8(first.Value.CacheIdentity);
        Assert.That(identity, Is.Not.Null.And.Not.Empty);
        Assert.That(System.Runtime.InteropServices.Marshal.PtrToStringUTF8(second.Value.CacheIdentity), Is.EqualTo(identity));
        Assert.That(System.Runtime.InteropServices.Marshal.PtrToStringUTF8(separate.Value.CacheIdentity), Is.Not.EqualTo(identity));
        Assert.That(first.Value.ClientId, Is.EqualTo(IntPtr.Zero));
    }

    [Test]
    public void TokenRefreshBufferRequiresNonnegativeWholeMilliseconds()
    {
        using var builder = ZerobusSdk.CreateBuilder();
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.TokenRefreshBuffer(TimeSpan.FromTicks(1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.TokenRefreshBuffer(TimeSpan.FromSeconds(-1)));
        builder.Dispose();
        Assert.Throws<ObjectDisposedException>(() => builder.TokenCacheEnabled(true));
        Assert.Throws<ObjectDisposedException>(() => builder.TokenRefreshBuffer(TimeSpan.Zero));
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
