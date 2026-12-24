using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

public sealed partial class ZerobusSdkBuilder
{
    private delegate bool TlsSetting(IntPtr builder, ref CResult result);
    private List<TlsSetting>? _tlsSettings;

    private void ApplyTlsSettings(IntPtr builder)
    {
        if (_tlsSettings is null) return;
        foreach (var configure in _tlsSettings)
        {
            var result = CResult.Create();
            if (!configure(builder, ref result))
                throw NativeInterop.ToException(ref result) ?? new ZerobusException("Cannot configure TLS.", false);
        }
    }

    /// <summary>Trust an additional CA certificate in PEM format. May be called repeatedly.</summary>
    public ZerobusSdkBuilder TlsCaCertificatePem(string pem)
    {
        ThrowIfConsumed();
        NativeString.Validate(pem);
        ArgumentException.ThrowIfNullOrWhiteSpace(pem);
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.TlsCaCertificatePem(builder, pem, ref result));
        return this;
    }

    /// <summary>Trust a PEM CA file. The core checks the file again before connecting or reusing a channel.</summary>
    public ZerobusSdkBuilder TlsCaCertificateFile(string path)
    {
        ThrowIfConsumed();
        NativeString.Validate(path);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.TlsCaCertificateFile(builder, path, ref result));
        return this;
    }

    /// <summary>Set the client certificate chain and matching private key as PEM for mutual TLS.</summary>
    public ZerobusSdkBuilder TlsClientIdentityPem(string certificate, string privateKey)
    {
        ThrowIfConsumed();
        NativeString.Validate(certificate);
        ArgumentException.ThrowIfNullOrWhiteSpace(certificate);
        NativeString.Validate(privateKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(privateKey);
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.TlsClientIdentityPem(builder, certificate, privateKey, ref result));
        return this;
    }

    /// <summary>Set PEM file paths for mutual TLS. The core checks the files again on reconnect.</summary>
    public ZerobusSdkBuilder TlsClientIdentityFiles(string certificatePath, string privateKeyPath)
    {
        ThrowIfConsumed();
        NativeString.Validate(certificatePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(certificatePath);
        NativeString.Validate(privateKeyPath);
        ArgumentException.ThrowIfNullOrWhiteSpace(privateKeyPath);
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.TlsClientIdentityFiles(builder, certificatePath, privateKeyPath, ref result));
        return this;
    }

    /// <summary>Override the TLS server name used for certificate verification and SNI.</summary>
    public ZerobusSdkBuilder TlsDomainName(string domainName)
    {
        ThrowIfConsumed();
        NativeString.Validate(domainName);
        ArgumentException.ThrowIfNullOrWhiteSpace(domainName);
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.TlsDomainName(builder, domainName, ref result));
        return this;
    }

    /// <summary>Trust only explicitly supplied CAs, excluding operating system roots.</summary>
    public ZerobusSdkBuilder WithoutNativeRoots()
    {
        ThrowIfConsumed();
        (_tlsSettings ??= []).Add((IntPtr builder, ref CResult result) =>
            NativeMethods.WithoutNativeRoots(builder, ref result));
        return this;
    }
}
