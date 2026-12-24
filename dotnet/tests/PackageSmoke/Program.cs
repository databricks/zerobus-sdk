using System.Runtime.InteropServices;
using Databricks.Zerobus;

// No credentials or live service are required.
using var sdk = ZerobusSdk.CreateBuilder().Endpoint("https://localhost:443").Build();
using var schema = ProtoSchema.FromUnityCatalogJson("""
    {"name":"table","catalog_name":"catalog","schema_name":"schema",
     "columns":[{"name":"s","type_name":"STRING","type_text":"string","nullable":false,"position":0}]}
    """);
if (!schema.EncodeJson("""{"s":"é"}""").AsSpan().SequenceEqual(new byte[] { 10, 2, 0xc3, 0xa9 }))
    throw new InvalidOperationException("UTF-8 protobuf encoding failed.");

if (args.Contains("--callbacks"))
{
    try
    {
        await using var stream = await sdk.CreateJsonStreamAsync(new TableProperties("catalog.schema.table"),
            StreamAuth.Headers(new RejectingProvider()), new StreamConfigurationOptions { Recovery = false });
        throw new InvalidOperationException("Expected a headers provider failure.");
    }
    catch (ZerobusException ex) when (!ex.IsRetryable && ex.RawMessage.Contains("provider rejected"))
    {
        // Exercised a managed callback and its asynchronous native result.
    }
}

Console.WriteLine($"Loaded Databricks.Zerobus on {RuntimeInformation.RuntimeIdentifier}");

internal sealed class RejectingProvider : IHeadersProvider
{
    public IDictionary<string, string> GetHeaders() => throw new InvalidOperationException("provider rejected");
}
