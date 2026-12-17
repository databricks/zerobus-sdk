using Databricks.Zerobus;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class RecordTypeTests
{
    [Test]
    public void EnumValues_MatchCBindings()
    {
        // These values must match the C enum used by the Rust FFI layer
        // (rust/ffi/src/common.rs c_record_type). 3 is reserved on the wire.
        Assert.That((int)RecordType.Unspecified, Is.EqualTo(0));
        Assert.That((int)RecordType.Proto, Is.EqualTo(1));
        Assert.That((int)RecordType.Json, Is.EqualTo(2));
        Assert.That((int)RecordType.Avro, Is.EqualTo(4));
    }
}
