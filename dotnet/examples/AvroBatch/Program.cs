using Avro;
using Avro.Generic;
using Avro.IO;
using Databricks.Zerobus;

// Get configuration from environment.
var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");

// The Avro writer schema the datums are encoded against. It must be compatible with
// the target table's schema and travels on the table properties (Avro is Beta).
const string schemaJson =
    """{"type":"record","name":"sensor_sample","namespace":"zerobus.examples","fields":[{"name":"device_name","type":"string"},{"name":"temp","type":"double"},{"name":"humidity","type":"double"}]}""";
var schema = Schema.Parse(schemaJson);
var datumWriter = new GenericDatumWriter<GenericRecord>(schema);

static byte[] EncodeDatum(GenericDatumWriter<GenericRecord> writer, GenericRecord record)
{
    // One raw binary datum per record — no Avro container or framing.
    using var output = new MemoryStream();
    writer.Write(record, new BinaryEncoder(output));
    return output.ToArray();
}

// Create SDK instance.
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// Configure stream options (optional).
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
};

// Create Avro stream; the writer schema is validated before any connection opens.
var tableProperties = new TableProperties(tableName) { AvroSchema = schemaJson };
using var stream = sdk.CreateAvroStream(tableProperties, StreamAuth.OAuth(clientId, clientSecret), options);

Console.WriteLine("Ingesting batch of Avro records...");

var batchRecords = new byte[5][];
for (int i = 0; i < batchRecords.Length; i++)
{
    var record = new GenericRecord((RecordSchema)schema);
    record.Add("device_name", $"sensor-{i + 1:000}");
    record.Add("temp", 20.0 + i);
    record.Add("humidity", 60.0 + i);
    batchRecords[i] = EncodeDatum(datumWriter, record);
}

stream.IngestRecords(batchRecords);
Console.WriteLine($"Queued batch of {batchRecords.Length} Avro records");

// Wait once for the entire batch to be acknowledged.
stream.Flush();
Console.WriteLine("Batch successfully acknowledged!");
