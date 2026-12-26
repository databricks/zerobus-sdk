using Apache.Arrow;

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
public sealed record ArrowTableProperties(string TableName, ReadOnlyMemory<byte> SchemaIpc)
{
    /// <summary>
    /// Creates table properties from an Apache.Arrow schema. The SDK writes the schema as an
    /// Arrow IPC stream into <see cref="SchemaIpc"/>.
    /// </summary>
    /// <param name="tableName">Fully qualified table name in the form <c>catalog.schema.table</c>.</param>
    /// <param name="schema">The Arrow schema of the batches. It must match the table.</param>
    /// <exception cref="ArgumentNullException"><paramref name="schema"/> is null.</exception>
    /// <exception cref="ZerobusException">
    /// The schema could not be written as Arrow IPC. The error is non-retryable
    /// (<see cref="ZerobusErrorCode.InvalidArgument"/>) and keeps the writer's exception as its inner exception.
    /// </exception>
    public ArrowTableProperties(string tableName, Schema schema)
        : this(
            tableName,
            ArrowIpc.SerializeSchema(schema ?? throw new ArgumentNullException(nameof(schema))))
    {
    }
}
