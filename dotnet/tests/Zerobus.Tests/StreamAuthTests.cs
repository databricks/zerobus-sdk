using Databricks.Zerobus;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class StreamAuthTests
{
    private sealed class FixedHeaders : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    [Test]
    public void OAuth_KeepsTheCredentials()
    {
        var auth = StreamAuth.OAuth("client-id", "client-secret");

        var oauth = auth as StreamAuth.OAuthCredentials;
        Assert.That(oauth, Is.Not.Null);
        Assert.That(oauth!.ClientId, Is.EqualTo("client-id"));
        Assert.That(oauth.ClientSecret, Is.EqualTo("client-secret"));
    }

    [Test]
    public void OAuth_ToStringHidesTheSecret()
    {
        var text = StreamAuth.OAuth("client-id", "client-secret").ToString();

        Assert.That(text, Is.EqualTo("StreamAuth.OAuth(ClientId = client-id, ClientSecret = ***)"));
        Assert.That(text, Does.Not.Contain("client-secret"));
    }

    [TestCase(null, "secret", typeof(ArgumentNullException))]
    [TestCase("", "secret", typeof(ArgumentException))]
    [TestCase("id", null, typeof(ArgumentNullException))]
    [TestCase("id", "", typeof(ArgumentException))]
    public void OAuth_RejectsMissingCredentials(string? clientId, string? clientSecret, Type expected)
    {
        var ex = Assert.Catch<ArgumentException>(() => StreamAuth.OAuth(clientId!, clientSecret!));

        Assert.That(ex, Is.TypeOf(expected));
    }

    [Test]
    public void Headers_KeepsTheProvider()
    {
        var provider = new FixedHeaders();

        var auth = StreamAuth.Headers(provider);

        var headers = auth as StreamAuth.HeadersProviderAuth;
        Assert.That(headers, Is.Not.Null);
        Assert.That(headers!.Provider, Is.SameAs(provider));
        Assert.That(auth.ToString(), Is.EqualTo("StreamAuth.Headers"));
    }

    [Test]
    public void Headers_RejectsNull()
    {
        Assert.Throws<ArgumentNullException>(() => StreamAuth.Headers(null!));
    }
}
