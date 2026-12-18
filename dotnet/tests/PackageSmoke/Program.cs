using System.Runtime.InteropServices;
using Databricks.Zerobus;

// Building loads the platform library, checks the ABI and initializes the SDK.
// No credentials or live service are required.
using var sdk = ZerobusSdk.CreateBuilder().Endpoint("https://localhost:443").Build();
Console.WriteLine($"Loaded Databricks.Zerobus on {RuntimeInformation.RuntimeIdentifier}");
