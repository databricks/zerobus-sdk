//! Logical record -> SDK-native record conversion: the only place this harness
//! understands record bodies. The SDK does the final encoding on ingest.

use std::collections::HashMap;
use std::sync::Arc;

// The SDK's Arrow re-exports keep the harness on the SDK's Arrow version.
use databricks_zerobus_ingest_sdk::arrow_array::{
    ArrayRef, Int64Array, LargeStringArray, StringArray,
};
use databricks_zerobus_ingest_sdk::arrow_ipc::reader::StreamReader;
use databricks_zerobus_ingest_sdk::{
    ArrowSchema, AvroRecord, DataType, DynamicMessage, MessageDescriptor, ProtoBytes, ProtoMessage,
    RecordBatch,
};
use prost::Message as _;
use prost_reflect::{DescriptorPool, DeserializeOptions};
use serde_json::{Map, Value};

/// Decode a serialized `google.protobuf.FileDescriptorProto`.
pub fn decode_descriptor(bytes: &[u8]) -> Result<prost_types::FileDescriptorProto, String> {
    prost_types::FileDescriptorProto::decode(bytes)
        .map_err(|e| format!("file_descriptor_proto_bytes is not a FileDescriptorProto: {e}"))
}

/// Resolve the first top-level message from the file.
pub fn resolve_descriptor(
    file: &prost_types::FileDescriptorProto,
) -> Result<MessageDescriptor, String> {
    let name = file
        .message_type
        .first()
        .and_then(|m| m.name.as_deref())
        .filter(|name| !name.is_empty())
        .ok_or("file_descriptor_proto_bytes has no top-level message")?;
    let full_name = match file.package.as_deref() {
        Some(package) if !package.is_empty() => format!("{package}.{name}"),
        _ => name.to_string(),
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(file.clone())
        .map_err(|e| format!("invalid protobuf descriptor: {e}"))?;
    pool.get_message_by_name(&full_name)
        .ok_or_else(|| format!("message '{full_name}' not found in descriptor pool"))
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

/// Parse `record_json` into a JSON object value for the SDK's object JSON ingest
/// (`JsonValue`); the SDK serializes it to JSON text.
pub fn json_value_from_json(record_json: &str) -> Result<Value, String> {
    Ok(Value::Object(parse_object(record_json)?))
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

/// Wrap pre-encoded proto wire bytes as SDK input; the SDK sends them unchanged.
pub fn proto_bytes_input(bytes: Vec<u8>) -> ProtoBytes {
    ProtoBytes(bytes)
}

/// Writer schema and its named definitions, prepared once per stream.
pub struct AvroSchema {
    schema: apache_avro::Schema,
    named: HashMap<String, (apache_avro::Schema, String)>,
}

/// Parse the Avro writer schema (`CreateStreamRequest.avro_schema_json`).
pub fn avro_schema_from_json(schema_json: &str) -> Result<AvroSchema, String> {
    let schema = apache_avro::Schema::parse_str(schema_json)
        .map_err(|e| format!("avro_schema_json is not a valid Avro schema: {e}"))?;
    let mut named = HashMap::new();
    collect_avro_names(&schema, "", &mut named);
    Ok(AvroSchema { schema, named })
}

/// Parse a canonical JSON object into an Avro value shaped by `schema`; the SDK
/// encodes it against the same writer schema on ingest. Primitives map to their JSON
/// forms, bytes/fixed take a latin1 string (chars < 256), unions take the bare value
/// (first matching branch wins), and records reject unknown keys. Logical types are
/// not supported yet.
pub fn avro_value_from_json(
    schema: &AvroSchema,
    record_json: &str,
) -> Result<apache_avro::types::Value, String> {
    let object = parse_object(record_json)?;
    json_to_avro(
        &schema.schema,
        &Value::Object(object),
        "$",
        "",
        &schema.named,
    )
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

// Index named definitions with their enclosing namespace, as in the Python harness.
fn collect_avro_names(
    schema: &apache_avro::Schema,
    namespace: &str,
    named: &mut HashMap<String, (apache_avro::Schema, String)>,
) {
    use apache_avro::Schema;
    match schema {
        Schema::Record(record) => {
            let fullname = record.name.fullname(Some(namespace));
            named.insert(fullname.clone(), (schema.clone(), namespace.to_string()));
            let inner = fullname.rsplit_once('.').map_or("", |(ns, _)| ns);
            for field in &record.fields {
                collect_avro_names(&field.schema, inner, named);
            }
        }
        Schema::Enum(en) => {
            named.insert(
                en.name.fullname(Some(namespace)),
                (schema.clone(), namespace.to_string()),
            );
        }
        Schema::Fixed(fixed) => {
            named.insert(
                fixed.name.fullname(Some(namespace)),
                (schema.clone(), namespace.to_string()),
            );
        }
        Schema::Array(array) => collect_avro_names(&array.items, namespace, named),
        Schema::Map(map) => collect_avro_names(&map.types, namespace, named),
        Schema::Union(union) => {
            for branch in union.variants() {
                collect_avro_names(branch, namespace, named);
            }
        }
        _ => {}
    }
}

/// Schema-directed JSON -> Avro value. `path` names the position for error messages.
fn json_to_avro(
    schema: &apache_avro::Schema,
    json: &Value,
    path: &str,
    namespace: &str,
    named: &HashMap<String, (apache_avro::Schema, String)>,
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
                .map(|(i, item)| {
                    json_to_avro(
                        &array.items,
                        item,
                        &format!("{path}[{i}]"),
                        namespace,
                        named,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map(AvroValue::Array)
        }
        Schema::Map(map) => {
            let entries = json.as_object().ok_or_else(|| mismatch("map"))?;
            entries
                .iter()
                .map(|(k, v)| {
                    json_to_avro(&map.types, v, &format!("{path}.{k}"), namespace, named)
                        .map(|v| (k.clone(), v))
                })
                .collect::<Result<_, _>>()
                .map(AvroValue::Map)
        }
        Schema::Record(record) => {
            let fullname = record.name.fullname(Some(namespace));
            let namespace = fullname.rsplit_once('.').map_or("", |(ns, _)| ns);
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
                        Some(v) => json_to_avro(&field.schema, v, &field_path, namespace, named)?,
                        None => match &field.default {
                            // Schema defaults are JSON; convert them like any other value.
                            Some(default) => {
                                json_to_avro(&field.schema, default, &field_path, namespace, named)?
                            }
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
                if let Ok(value) = json_to_avro(branch, json, path, namespace, named) {
                    return Ok(AvroValue::Union(index as u32, Box::new(value)));
                }
            }
            Err(format!("{path}: value matches no union branch: {json}"))
        }
        Schema::Ref { name } => {
            let fullname = name.fullname(Some(namespace));
            let found = named
                .get(&fullname)
                .or_else(|| named.get(&name.fullname(None)));
            match found {
                Some((definition, declared_in)) => {
                    json_to_avro(definition, json, path, declared_in, named)
                }
                None => Err(format!("{path}: unknown Avro reference '{fullname}'")),
            }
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
        resolve_descriptor(&prost_types::FileDescriptorProto {
            name: Some("simple.proto".into()),
            syntax: Some("proto3".into()),
            message_type: vec![proto],
            ..Default::default()
        })
        .expect("valid descriptor")
    }

    #[test]
    fn nested_message_resolves_and_encodes() {
        let field = FieldDescriptorProto {
            name: Some("value".into()),
            number: Some(1),
            r#type: Some(Type::String as i32),
            label: Some(Label::Optional as i32),
            ..Default::default()
        };
        let inner = DescriptorProto {
            name: Some("Inner".into()),
            field: vec![field],
            ..Default::default()
        };
        let nested = FieldDescriptorProto {
            name: Some("inner".into()),
            number: Some(1),
            r#type: Some(Type::Message as i32),
            label: Some(Label::Optional as i32),
            type_name: Some(".zerobus.conformance.fixtures.NestedRecord.Inner".into()),
            ..Default::default()
        };
        let record = DescriptorProto {
            name: Some("NestedRecord".into()),
            field: vec![nested],
            nested_type: vec![inner],
            ..Default::default()
        };
        let file = prost_types::FileDescriptorProto {
            name: Some("schema.proto".into()),
            package: Some("zerobus.conformance.fixtures".into()),
            syntax: Some("proto3".into()),
            message_type: vec![record],
            ..Default::default()
        };
        let bytes = file.encode_to_vec();
        let desc = resolve_descriptor(&decode_descriptor(&bytes).unwrap()).unwrap();
        let msg = record_from_json(&desc, r#"{"inner":{"value":"hi"}}"#).unwrap();
        assert_eq!(msg.encode_to_vec(), b"\x0a\x04\x0a\x02hi");
        assert!(record_from_json(&desc, r#"{"inner":{"bad":"hi"}}"#).is_err());
    }

    #[test]
    fn named_avro_fixture_encodes_refs() {
        let schema =
            avro_schema_from_json(include_str!("../../../schemas/named_avro/schema.avsc")).unwrap();
        let value =
            avro_value_from_json(&schema, r#"{"first":{"value":"a"},"second":{"value":"b"}}"#)
                .unwrap();
        let datum = apache_avro::writer::datum::GenericDatumWriter::builder(&schema.schema)
            .build()
            .unwrap()
            .write_value_to_vec(value)
            .unwrap();
        assert_eq!(datum, b"\x02a\x02b");
        assert!(
            avro_value_from_json(&schema, r#"{"first":{"value":"a"},"second":{"wrong":"b"}}"#)
                .is_err()
        );
    }

    #[test]
    fn avro_refs_resolve_namespaces_and_recursive_unions() {
        let schema = avro_schema_from_json(
            r#"{
          "type":"record", "name":"root.Outer", "namespace":"ignored",
          "fields":[
            {"name":"first", "type":{"type":"record", "name":"other.Inner", "fields":[
              {"name":"value", "type":"long"},
              {"name":"next", "type":["null", "other.Inner"], "default":null}
            ]}},
            {"name":"list", "type":{"type":"array", "items":"other.Inner"}}
          ]
        }"#,
        )
        .unwrap();
        let value = avro_value_from_json(
            &schema,
            r#"{"first":{"value":1,"next":{"value":2}},"list":[{"value":3}]}"#,
        )
        .unwrap();
        apache_avro::writer::datum::GenericDatumWriter::builder(&schema.schema)
            .build()
            .unwrap()
            .write_value_to_vec(value)
            .unwrap();
        assert!(avro_value_from_json(
            &schema,
            r#"{"first":{"value":1},"list":[{"value":3,"bad":0}]}"#
        )
        .is_err());
    }

    #[test]
    fn avro_enum_and_fixed_refs_resolve() {
        let schema = avro_schema_from_json(r#"{
          "type":"record", "name":"Outer", "namespace":"ns",
          "fields":[
            {"name":"first_enum", "type":{"type":"enum", "name":"Color", "symbols":["RED", "BLUE"]}},
            {"name":"second_enum", "type":"ns.Color"},
            {"name":"first_fixed", "type":{"type":"fixed", "name":"Code", "size":2}},
            {"name":"second_fixed", "type":"Code"}
          ]
        }"#).unwrap();
        let value = avro_value_from_json(
            &schema,
            r#"{"first_enum":"RED","second_enum":"BLUE","first_fixed":"ab","second_fixed":"cd"}"#,
        )
        .unwrap();
        let bytes = apache_avro::writer::datum::GenericDatumWriter::builder(&schema.schema)
            .build()
            .unwrap()
            .write_value_to_vec(value)
            .unwrap();
        assert_eq!(bytes, b"\x00\x02abcd");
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

    #[test]
    fn json_value_parses_object_and_rejects_non_object() {
        assert_eq!(
            json_value_from_json(r#"{"id": 1}"#).unwrap(),
            serde_json::json!({"id": 1})
        );
        assert!(json_value_from_json("[1, 2]").is_err());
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
        let datum = apache_avro::writer::datum::GenericDatumWriter::builder(&schema.schema)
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
        use databricks_zerobus_ingest_sdk::arrow_array::Array;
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
