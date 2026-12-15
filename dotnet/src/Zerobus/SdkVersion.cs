using System.Reflection;

namespace Databricks.Zerobus;

/// <summary>
/// The version of this SDK and the default SDK identifier that it sends in the
/// <c>User-Agent</c> header.
/// </summary>
internal static class SdkVersion
{
    /// <summary>The product token of the default SDK identifier.</summary>
    internal const string SdkIdentifierPrefix = "zerobus-sdk-dotnet";

    /// <summary>
    /// The package version, read once from the assembly. The <c>Version</c> property
    /// in <c>Zerobus.csproj</c> is the only source of this value.
    /// </summary>
    internal static readonly string Version = ReadVersion();

    /// <summary>
    /// The SDK identifier that <see cref="ZerobusSdkBuilder.Build"/> sends when the
    /// caller does not set one: <c>zerobus-sdk-dotnet/&lt;version&gt;</c>.
    /// </summary>
    internal static readonly string DefaultSdkIdentifier = SdkIdentifierPrefix + "/" + Version;

    private static string ReadVersion()
    {
        var assembly = typeof(SdkVersion).Assembly;

        // The informational version can carry build metadata ("0.1.0+<commit>").
        // The user agent keeps only the package version.
        var informational = assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?
            .InformationalVersion;
        if (!string.IsNullOrWhiteSpace(informational))
        {
            var plus = informational.IndexOf('+');
            var version = plus >= 0 ? informational[..plus] : informational;
            if (!string.IsNullOrWhiteSpace(version))
                return version.Trim();
        }

        var assemblyVersion = assembly.GetName().Version;
        if (assemblyVersion is not null)
            return $"{assemblyVersion.Major}.{assemblyVersion.Minor}.{Math.Max(assemblyVersion.Build, 0)}";

        return "unknown";
    }
}
