namespace Databricks.Zerobus;

/// <summary>
/// The target table and schema for an Arrow Flight stream.
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// </remarks>
/// <param name="TableName">
/// Fully qualified table name in the form <c>catalog.schema.table</c>. Must not be null or
/// empty; an empty name fails stream creation with a non-retryable <see cref="ZerobusException"/>
/// (<see cref="ZerobusErrorCode.InvalidArgument"/>).
/// </param>
/// <param name="SchemaIpc">
/// An Arrow IPC stream that contains only the schema message, with no record batches. Must not
/// be empty. The bytes must not change until the create call returns.
/// </param>
public sealed record ArrowTableProperties(string TableName, ReadOnlyMemory<byte> SchemaIpc);
