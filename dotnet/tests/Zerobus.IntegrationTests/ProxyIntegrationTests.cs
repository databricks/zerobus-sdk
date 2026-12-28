using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

/// <summary>
/// Checks that the native core reads the proxy environment variables. The core reads them
/// when a channel opens, so each test sets them before it creates the SDK.
/// </summary>
[TestFixture]
[NonParallelizable]
public class ProxyIntegrationTests : IntegrationTestBase
{
    // The core reads these names in the order listed in the README. Each test clears all of them first.
    private static readonly string[] ProxyVariables =
    [
        "grpc_proxy", "GRPC_PROXY", "https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY",
        "no_grpc_proxy", "NO_GRPC_PROXY", "no_proxy", "NO_PROXY",
    ];

    // Only the CONNECT request names this port. The proxy never connects to it.
    private const int TargetPort = 8443;

    [Test]
    public async Task HttpsProxy_SendsConnectRequestForPlaintextEndpoint()
    {
        using var proxy = new TcpListener(IPAddress.Loopback, 0);
        proxy.Start();
        using var env = new ProxyEnvironmentScope();
        env.Set("HTTPS_PROXY", ProxyUrl(proxy));

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint($"http://localhost:{TargetPort}")
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .Build();

        var create = sdk.CreateJsonStreamAsync(
            new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()),
            ProxyTestOptions());

        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            using var client = await proxy.AcceptTcpClientAsync(cts.Token);
            var requestLine = await ReadLineAsync(client.GetStream(), cts.Token);
            Assert.That(requestLine, Is.EqualTo($"CONNECT localhost:{TargetPort} HTTP/1.1"));

            // Close the tunnel without a reply. The create must fail.
            client.Close();
            var ex = Assert.ThrowsAsync<ZerobusException>(async () => await create);
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        }
        finally
        {
            // On every path, stop the proxy and observe the create, so a failed accept
            // does not leave the create running or its exception unobserved.
            proxy.Stop();
            try
            {
                (await create).Dispose();
            }
            catch (ZerobusException)
            {
            }
        }
    }

    [Test]
    public async Task NoProxyLocalhost_ConnectsDirectlyToMockServer()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var mockPort = new Uri(fixture.ServerUrl).Port;
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("proxy_no_proxy_bypass"),
        ]);

        using var proxy = new TcpListener(IPAddress.Loopback, 0);
        proxy.Start();
        using var env = new ProxyEnvironmentScope();
        env.Set("HTTPS_PROXY", ProxyUrl(proxy));
        env.Set("NO_PROXY", "localhost");

        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint($"http://localhost:{mockPort}")
            .UnityCatalogUrl("https://mock-uc.com")
            .DisableTls()
            .Build();

        // Without the bypass, the proxy never answers and this wait times out.
        using var stream = await sdk.CreateJsonStreamAsync(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                ProxyTestOptions())
            .WaitAsync(TimeSpan.FromSeconds(20));

        Assert.That(proxy.Pending(), Is.False, "A bypassed host must not reach the proxy.");
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "The stream must reach the mock server.");
    }

    private static StreamConfigurationOptions ProxyTestOptions() =>
        StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 100,
            Recovery = false,
            CreateRetries = 0,
            RecoveryTimeout = TimeSpan.FromSeconds(5),
        };

    private static string ProxyUrl(TcpListener listener) =>
        $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";

    private static async Task<string> ReadLineAsync(NetworkStream stream, CancellationToken token)
    {
        var line = new StringBuilder();
        var one = new byte[1];
        while (line.Length < 1024)
        {
            var read = await stream.ReadAsync(one, token);
            if (read == 0 || one[0] == '\n')
                break;
            if (one[0] != '\r')
                line.Append((char)one[0]);
        }
        return line.ToString();
    }

    /// <summary>
    /// Sets proxy variables for one test and restores the saved values on dispose.
    /// Clears every proxy variable at construction, so only the test's own values apply.
    /// </summary>
    private sealed class ProxyEnvironmentScope : IDisposable
    {
        private readonly Dictionary<string, string?> _saved = [];

        public ProxyEnvironmentScope()
        {
            // Save all values before clearing any. On Windows the names are case-insensitive,
            // so clearing one name first would lose the saved value of its twin.
            foreach (var name in ProxyVariables)
                _saved[name] = NativeEnvironment.Get(name);
            foreach (var name in ProxyVariables)
                NativeEnvironment.Set(name, null);
        }

        public void Set(string name, string value) => NativeEnvironment.Set(name, value);

        public void Dispose()
        {
            foreach (var (name, value) in _saved)
                NativeEnvironment.Set(name, value);
        }
    }

    /// <summary>
    /// Reads and writes the process environment that native code sees. On Unix,
    /// <see cref="Environment.SetEnvironmentVariable(string, string?)"/> changes only the managed
    /// copy, so the variables go through libc. On Windows, the managed call reaches the process.
    /// </summary>
    private static class NativeEnvironment
    {
        [DllImport("libc", EntryPoint = "getenv")]
        private static extern IntPtr getenv(string name);

        [DllImport("libc", EntryPoint = "setenv", SetLastError = true)]
        private static extern int setenv(string name, string value, int overwrite);

        [DllImport("libc", EntryPoint = "unsetenv", SetLastError = true)]
        private static extern int unsetenv(string name);

        public static string? Get(string name)
        {
            if (OperatingSystem.IsWindows())
                return Environment.GetEnvironmentVariable(name);
            var value = getenv(name);
            return value == IntPtr.Zero ? null : Marshal.PtrToStringUTF8(value);
        }

        public static void Set(string name, string? value)
        {
            if (OperatingSystem.IsWindows())
            {
                Environment.SetEnvironmentVariable(name, value);
                return;
            }
            if (value is null)
            {
                unsetenv(name);
                return;
            }
            setenv(name, value, 1);
        }
    }
}
