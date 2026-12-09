//! Logical record -> SDK-native record conversion: the only place this harness
//! understands record bodies. The SDK does the final encoding on ingest.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, LargeStringArray, StringArray};
use arrow_ipc::reader::StreamReader;
use databricks_zerobus_ingest_sdk::{
    ArrowSchema, AvroRecord, DataType, DynamicMessage, MessageDescriptor, ProtoMessage, RecordBatch,
};
use prost::Message as _;
use prost_reflect::{DescriptorPool, DeserializeOptions};
use serde_json::{Map, Value};

/// Decode a serialized `google.protobuf.DescriptorProto`. A decode failure is a harness
/// fault (the orchestrator sent bytes that are not a DescriptorProto).
pub fn decode_descriptor(bytes: &[u8]) -> Result<prost_types::DescriptorProto, String> {
    prost_types::DescriptorProto::decode(bytes)
        .map_err(|e| format!("descriptor_proto_bytes is not a DescriptorProto: {e}"))
}

/// Resolve a decoded descriptor into a `MessageDescriptor` for the SDK. The message is
/// wrapped in a synthetic *proto3* file so proto3 implicit-default scalars are omitted on the
/// wire, matching the orchestrator's proto3 fixtures; a plain wrap defaults to proto2 and puts
/// those defaults on the wire. The file has no package, so a reference to a type in another
/// file is unresolved here (tracked for the descriptor-contract follow-up). A resolution
/// failure is a harness fault.
pub fn resolve_descriptor(
    proto: &prost_types::DescriptorProto,
) -> Result<MessageDescriptor, String> {
    let message_name = match proto.name.as_deref() {
        Some(name) if !name.is_empty() => name.to_string(),
        _ => "ZerobusDynamicMessage".to_string(),
    };
    let mut proto = proto.clone();
    proto.name = Some(message_name.clone());
    let file = prost_types::FileDescriptorProto {
        name: Some("zerobus_dynamic.proto".to_string()),
        syntax: Some("proto3".to_string()),
        message_type: vec![proto],
        ..Default::default()
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(file)
        .map_err(|e| format!("invalid protobuf descriptor: {e}"))?;
    pool.get_message_by_name(&message_name)
        .ok_or_else(|| format!("message '{message_name}' not found in descriptor pool"))
}

/// Parse `record_json` as a JSON object. Every format's record conversion starts here.
fn parse_object(record_json: &str) -> Result<Map<String, Value>, String> {
    match serde_json::from_str(record_json)
        .map_err(|e| format!("record_json is not valid JSON: {e}"))?
    {
        Value::Object(object) => Ok(object),
        _ => Err("record_json must be a JSON object".to_string()),
    }
}

/// Parse a canonical protobuf-JSON object (`record_json`) into a `DynamicMessage`
/// of `descriptor`. Unknown fields are rejected (prost-reflect's default), so a
/// fixture typo fails loudly instead of being silently dropped.
pub fn record_from_json(
    descriptor: &MessageDescriptor,
    record_json: &str,
) -> Result<DynamicMessage, String> {
    let object = parse_object(record_json)?;
    DynamicMessage::deserialize_with_options(
        descriptor.clone(),
        Value::Object(object),
        &DeserializeOptions::new(),
    )
    .map_err(|e| format!("record_json does not match the schema: {e}"))
}

/// Wrap a parsed record as SDK input. The SDK serializes it with its own encoder.
pub fn sdk_input(message: DynamicMessage) -> ProtoMessage<DynamicMessage> {
    ProtoMessage(message)
}

/// Parse the Avro writer schema (`CreateStreamRequest.avro_schema_json`).
pub fn avro_schema_from_json(schema_json: &str) -> Result<apache_avro::Schema, String> {
    apache_avro::Schema::parse_str(schema_json)
        .map_err(|e| format!("avro_schema_json is not a valid Avro schema: {e}"))
}

/// Parse a canonical JSON object into an Avro value shaped by `schema`; the SDK
/// encodes it against the same writer schema on ingest. Primitives map to their JSON
/// forms, bytes/fixed take a latin1 string (chars < 256), unions take the bare value
/// (first matching branch wins), and records reject unknown keys. Logical types and
/// named references are not supported yet.
pub fn avro_value_from_json(
    schema: &apache_avro::Schema,
    record_json: &str,
) -> Result<apache_avro::types::Value, String> {
    let object = parse_object(record_json)?;
    json_to_avro(schema, &Value::Object(object), "$")
}

/// Wrap a converted Avro value as SDK input. The SDK encodes it against the writer
/// schema on ingest (`AvroRecord` -> `PreparedInput::AvroObject`).
pub fn avro_sdk_input(value: apache_avro::types::Value) -> AvroRecord {
    AvroRecord(value)
}

/// Decode the Arrow schema the orchestrator ships in `CreateStreamRequest.arrow_schema_ipc`
/// (an Arrow IPC stream carrying just the schema). The SDK's `.arrow(schema)` needs it, and
/// it's reused to shape each ingested RecordBatch.
pub fn arrow_schema_from_ipc(bytes: &[u8]) -> Result<Arc<ArrowSchema>, String> {
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes.to_vec()), None)
        .map_err(|e| format!("arrow_schema_ipc is not a valid Arrow IPC stream: {e}"))?;
    Ok(reader.schema())
}

/// Build a `RecordBatch` with one row per `record_json`, shaped by `schema`. The SDK
/// encodes and sends it over Arrow Flight on ingest. Unknown JSON keys are rejected. Only
/// the column types the scenarios use are handled (int64, (large) utf8); others fail loudly.
pub fn record_batch_from_json<S: AsRef<str>>(
    schema: &Arc<ArrowSchema>,
    record_json: &[S],
) -> Result<RecordBatch, String> {
    let objects = record_json
        .iter()
        .map(|json| {
            let object = parse_object(json.as_ref())?;
            if let Some(unknown) = object.keys().find(|k| schema.field_with_name(k).is_err()) {
                return Err(format!("record_json has unknown field '{unknown}'"));
            }
            Ok(object)
        })
        .collect::<Result<Vec<_>, String>>()?;

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        let cells = objects.iter().map(|object| object.get(name));
        let column: ArrayRef = match field.data_type() {
            DataType::Int64 => {
                let values = cells
                    .map(|jv| match jv {
                        // Explicit JSON null behaves like a missing key: a null cell. try_new
                        // below rejects a null in a non-nullable column, so the harness never
                        // pre-judges nullability.
                        None | Some(Value::Null) => Ok(None),
                        Some(x) => x
                            .as_i64()
                            .map(Some)
                            .ok_or_else(|| format!("field '{name}': expected int64, got {x}")),
                    })
                    .collect::<Result<Vec<Option<i64>>, String>>()?;
                Arc::new(Int64Array::from(values))
            }
            DataType::Utf8 | DataType::LargeUtf8 => {
                let values = cells
                    .map(|jv| string_cell(jv, name))
                    .collect::<Result<Vec<Option<String>>, String>>()?;
                if matches!(field.data_type(), DataType::LargeUtf8) {
                    Arc::new(LargeStringArray::from(values))
                } else {
                    Arc::new(StringArray::from(values))
                }
            }
            other => {
                return Err(format!(
                    "field '{name}': arrow type {other:?} is not supported by the harness yet"
                ))
            }
        };
        columns.push(column);
    }

    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| format!("failed to build RecordBatch: {e}"))
}

fn string_cell(jv: Option<&Value>, name: &str) -> Result<Option<String>, String> {
    match jv {
        // Explicit JSON null behaves like a missing key (see the int64 path).
        None | Some(Value::Null) => Ok(None),
        Some(x) => Ok(Some(
            x.as_str()
                .ok_or_else(|| format!("field '{name}': expected string, got {x}"))?
                .to_string(),
        )),
    }
}

/// Schema-directed JSON -> Avro value. `path` names the position for error messages.
fn json_to_avro(
    schema: &apache_avro::Schema,
    json: &Value,
    path: &str,
) -> Result<apache_avro::types::Value, String> {
    use apache_avro::types::Value as AvroValue;
    use apache_avro::Schema;

    let mismatch = |want: &str| format!("{path}: expected {want}, got {json}");
    match schema {
        Schema::Null => match json {
            Value::Null => Ok(AvroValue::Null),
            _ => Err(mismatch("null")),
        },
        Schema::Boolean => json
            .as_bool()
            .map(AvroValue::Boolean)
            .ok_or_else(|| mismatch("boolean")),
        Schema::Int => json
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(AvroValue::Int)
            .ok_or_else(|| mismatch("int")),
        Schema::Long => json
            .as_i64()
            .map(AvroValue::Long)
            .ok_or_else(|| mismatch("long")),
        Schema::Float => json
            .as_f64()
            .map(|v| AvroValue::Float(v as f32))
            .ok_or_else(|| mismatch("float")),
        Schema::Double => json
            .as_f64()
            .map(AvroValue::Double)
            .ok_or_else(|| mismatch("double")),
        Schema::String => json
            .as_str()
            .map(|s| AvroValue::String(s.to_string()))
            .ok_or_else(|| mismatch("string")),
        Schema::Bytes => latin1_bytes(json, path).map(AvroValue::Bytes),
        Schema::Fixed(fixed) => {
            let bytes = latin1_bytes(json, path)?;
            if bytes.len() != fixed.size {
                return Err(format!(
                    "{path}: fixed expects {} bytes, got {}",
                    fixed.size,
                    bytes.len()
                ));
            }
            Ok(AvroValue::Fixed(fixed.size, bytes))
        }
        Schema::Enum(en) => {
            let symbol = json.as_str().ok_or_else(|| mismatch("enum symbol"))?;
            let index = en
                .symbols
                .iter()
                .position(|s| s == symbol)
                .ok_or_else(|| format!("{path}: '{symbol}' is not a symbol of the enum"))?;
            Ok(AvroValue::Enum(index as u32, symbol.to_string()))
        }
        Schema::Array(array) => {
            let items = json.as_array().ok_or_else(|| mismatch("array"))?;
            items
                .iter()
                .enumerate()
                .map(|(i, item)| json_to_avro(&array.items, item, &format!("{path}[{i}]")))
                .collect::<Result<Vec<_>, _>>()
                .map(AvroValue::Array)
        }
        Schema::Map(map) => {
            let entries = json.as_object().ok_or_else(|| mismatch("map"))?;
            entries
                .iter()
                .map(|(k, v)| {
                    json_to_avro(&map.types, v, &format!("{path}.{k}")).map(|v| (k.clone(), v))
                })
                .collect::<Result<_, _>>()
                .map(AvroValue::Map)
        }
        Schema::Record(record) => {
            let object = json.as_object().ok_or_else(|| mismatch("record object"))?;
            if let Some(unknown) = object
                .keys()
                .find(|k| !record.fields.iter().any(|f| &f.name == *k))
            {
                return Err(format!("{path}: unknown field '{unknown}'"));
            }
            record
                .fields
                .iter()
                .map(|field| {
                    let field_path = format!("{path}.{}", field.name);
                    let value = match object.get(&field.name) {
                        Some(v) => json_to_avro(&field.schema, v, &field_path)?,
                        None => match &field.default {
                            // Schema defaults are JSON; convert them like any other value.
                            Some(default) => json_to_avro(&field.schema, default, &field_path)?,
                            None => return Err(format!("{field_path}: missing required field")),
                        },
                    };
                    Ok((field.name.clone(), value))
                })
                .collect::<Result<Vec<_>, String>>()
                .map(AvroValue::Record)
        }
        Schema::Union(union) => {
            // First branch that accepts the value wins.
            for (index, branch) in union.variants().iter().enumerate() {
                if let Ok(value) = json_to_avro(branch, json, path) {
                    return Ok(AvroValue::Union(index as u32, Box::new(value)));
                }
            }
            Err(format!("{path}: value matches no union branch: {json}"))
        }
        other => Err(format!(
            "{path}: schema type {other:?} is not supported by the harness yet"
        )),
    }
}

/// Avro JSON byte strings: each char is one byte (code point < 256).
fn latin1_bytes(json: &Value, path: &str) -> Result<Vec<u8>, String> {
    let s = json
        .as_str()
        .ok_or_else(|| format!("{path}: expected a string of bytes, got {json}"))?;
    s.chars()
        .map(|c| u8::try_from(c as u32).map_err(|_| format!("{path}: char {c:?} is not a byte")))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{DescriptorProto, FieldDescriptorProto};

    /// `SimpleRecord { int64 id = 1; string message = 2; }`, the schema the scenarios use.
    fn simple_record() -> MessageDescriptor {
        let field = |name: &str, number: i32, ty: Type| FieldDescriptorProto {
            name: Some(name.to_string()),
            number: Some(number),
            r#type: Some(ty as i32),
            label: Some(Label::Optional as i32),
            ..Default::default()
        };
        let proto = DescriptorProto {
            name: Some("SimpleRecord".to_string()),
            field: vec![
                field("id", 1, Type::Int64),
                field("message", 2, Type::String),
            ],
            ..Default::default()
        };
        resolve_descriptor(&proto).expect("valid descriptor")
    }

    #[test]
    fn json_maps_to_proto_wire_bytes() {
        let desc = simple_record();
        let msg = record_from_json(&desc, r#"{"id": 1, "message": "hello"}"#).unwrap();
        // id=1 -> tag 0x08, varint 0x01; message="hello" -> tag 0x12, len 5, bytes.
        assert_eq!(
            msg.encode_to_vec(),
            vec![0x08, 0x01, 0x12, 0x05, b'h', b'e', b'l', b'l', b'o']
        );
    }

    #[test]
    fn proto3_default_scalar_is_omitted() {
        // The descriptor resolves as proto3, so a scalar left at its default (id=0) is not put
        // on the wire: only message (tag 0x12) appears, not id (tag 0x08).
        let desc = simple_record();
        let msg = record_from_json(&desc, r#"{"id": 0, "message": "x"}"#).unwrap();
        assert_eq!(msg.encode_to_vec(), vec![0x12, 0x01, b'x']);
    }

    #[test]
    fn unknown_field_is_rejected() {
        let desc = simple_record();
        assert!(record_from_json(&desc, r#"{"nope": 1}"#).is_err());
    }

    #[test]
    fn non_object_is_rejected() {
        let desc = simple_record();
        assert!(record_from_json(&desc, "[1, 2]").is_err());
    }

    const SIMPLE_RECORD_AVSC: &str = r#"{
        "type": "record", "name": "SimpleRecord", "namespace": "zerobus.conformance.fixtures",
        "fields": [{"name": "id", "type": "long"}, {"name": "message", "type": "string"}]
    }"#;

    #[test]
    fn avro_json_encodes_to_golden_datum() {
        // Same datum the SDK's encoder must produce: long 1 -> zigzag 0x02,
        // string "hello" -> length 0x0a, then the bytes.
        let schema = avro_schema_from_json(SIMPLE_RECORD_AVSC).unwrap();
        let value = avro_value_from_json(&schema, r#"{"id": 1, "message": "hello"}"#).unwrap();
        let datum = apache_avro::writer::datum::GenericDatumWriter::builder(&schema)
            .build()
            .unwrap()
            .write_value_to_vec(value)
            .unwrap();
        assert_eq!(datum, vec![0x02, 0x0a, b'h', b'e', b'l', b'l', b'o']);
    }

    #[test]
    fn avro_unknown_field_and_wrong_type_are_rejected() {
        let schema = avro_schema_from_json(SIMPLE_RECORD_AVSC).unwrap();
        assert!(avro_value_from_json(&schema, r#"{"id": 1, "nope": 2, "message": "x"}"#).is_err());
        assert!(avro_value_from_json(&schema, r#"{"id": "1", "message": "x"}"#).is_err());
        assert!(avro_value_from_json(&schema, r#"{"id": 1}"#).is_err());
    }

    #[test]
    fn arrow_explicit_null_matches_missing_key() {
        use arrow_array::Array;
        use databricks_zerobus_ingest_sdk::Field;
        // id is non-nullable, message is nullable -- matching how the orchestrator builds fields.
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]));
        // Explicit null and a missing key both produce a null cell in the nullable column.
        let explicit = record_batch_from_json(&schema, &[r#"{"id": 1, "message": null}"#]).unwrap();
        let missing = record_batch_from_json(&schema, &[r#"{"id": 1}"#]).unwrap();
        assert!(explicit.column(1).is_null(0));
        assert!(missing.column(1).is_null(0));
        // A null in the non-nullable column is rejected by RecordBatch::try_new, not pre-judged
        // by the harness as "expected int64, got null".
        let err =
            record_batch_from_json(&schema, &[r#"{"id": null, "message": "x"}"#]).unwrap_err();
        assert!(
            err.contains("RecordBatch"),
            "expected a try_new error, got: {err}"
        );
    }
}
