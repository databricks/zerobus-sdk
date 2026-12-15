using Databricks.Zerobus;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class SdkVersionTests
{
    [Test]
    public void DefaultSdkIdentifier_IsDotnetTokenWithPackageVersionOnly()
    {
        Assert.That(SdkVersion.DefaultSdkIdentifier,
            Does.Match(@"^zerobus-sdk-dotnet/\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$"));
    }

    [Test]
    public void DefaultSdkIdentifier_MatchesAssemblyVersion()
    {
        var expected = typeof(ZerobusSdk).Assembly.GetName().Version!.ToString(3);
        var versionPart = SdkVersion.DefaultSdkIdentifier["zerobus-sdk-dotnet/".Length..];

        // A prerelease suffix ("-rc.1") is not part of the assembly version.
        var majorMinorBuild = versionPart.Split('-')[0];

        Assert.That(majorMinorBuild, Is.EqualTo(expected));
    }
}
