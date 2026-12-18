//! Corrects apache-avro value coercions that would silently corrupt or wrongly reject user data,
//! applied to an `AvroValue` before `resolve` against the writer schema:
//!
//! - a string on a `decimal` field is rejected — apache-avro maps its code points to bytes and
//!   stores them as the unscaled integer, silently corrupting the value (Java/Python reject it);
//! - minimal-width two's-complement `bytes` decimals are sign-extended to the width the declared
//!   precision needs — apache-avro rejects spec-valid short bytes;
//! - a string `bytes`/`fixed` field default is materialized code point -> byte per the Avro spec —
//!   apache-avro would resolve it as UTF-8, so the default's bytes differ from an explicit value.
//!
//! The decision (`needs_prepare`) and the `Ref` name table are precomputed once per stream by
//! [`precompute`] and stored on `AvroSchema`; a schema with no decimal/bytes/fixed node skips the
//! pass entirely and resolves directly. When the pass does run, containers are rewritten in place
//! and leaves return themselves, so untouched subtrees keep their allocations.

use crate::{ZerobusError, ZerobusResult};
use apache_avro::schema::{
    DecimalSchema, InnerDecimalSchema, Name, RecordSchema, ResolvedSchema, Schema, UnionSchema,
};
use apache_avro::types::Value;
use std::collections::HashMap;

/// Named types resolved once per stream, owned so they don't borrow `parsed`.
pub(crate) type Names = HashMap<Name, Schema>;

const STRING_DECIMAL_MSG: &str = "Avro decimal field does not accept a string value; \
    provide the unscaled value as AvroValue::Decimal or AvroValue::Bytes";

/// Precomputes, once at stream creation, whether the pre-pass is needed and the owned name table
/// it requires. Kept off the per-record path; the schema is fixed for the stream's life.
pub(crate) fn precompute(parsed: &Schema) -> (bool, Names) {
    let (needs_prepare, has_ref) = scan(parsed);
    // `Ref` resolution needs the name table; nothing else does, so only build it then.
    let names = if needs_prepare && has_ref {
        ResolvedSchema::try_from(parsed)
            .map(|r| {
                r.get_names()
                    .iter()
                    .map(|(k, v)| (k.clone(), (*v).clone()))
                    .collect()
            })
            .unwrap_or_default()
    } else {
        Names::new()
    };
    (needs_prepare, names)
}

/// `(needs_prepare, has_ref)`: whether the tree has a decimal/bytes/fixed node the pre-pass might
/// rewrite, and whether it has any `Ref` (so the name table is worth building).
fn scan(schema: &Schema) -> (bool, bool) {
    let or = |a: (bool, bool), b: (bool, bool)| (a.0 || b.0, a.1 || b.1);
    match schema {
        Schema::Decimal(_) | Schema::BigDecimal | Schema::Bytes | Schema::Fixed(_) => (true, false),
        Schema::Ref { .. } => (false, true),
        Schema::Record(rec) => rec
            .fields
            .iter()
            .fold((false, false), |acc, f| or(acc, scan(&f.schema))),
        Schema::Array(arr) => scan(&arr.items),
        Schema::Map(map) => scan(&map.types),
        Schema::Union(union) => union
            .variants()
            .iter()
            .fold((false, false), |acc, v| or(acc, scan(v))),
        _ => (false, false),
    }
}

/// Rewrites an `AvroValue` in place before `resolve`. Untouched subtrees keep their allocations:
/// containers are mutated in place and leaves return themselves. Only reached when `needs_prepare`.
pub(crate) fn prepare(value: Value, schema: &Schema, names: &Names) -> ZerobusResult<Value> {
    match schema {
        Schema::Ref { name } => {
            let resolved = names.get(name).ok_or_else(|| {
                ZerobusError::AvroEncodingError(format!("unknown Avro named type {name}"))
            })?;
            prepare(value, resolved, names)
        }
        Schema::Decimal(dec) => prepare_decimal(value, dec),
        Schema::Record(rec) => prepare_record(value, rec, names),
        Schema::Union(union) => prepare_union(value, union, names),
        Schema::Array(arr) => {
            if let Value::Array(mut items) = value {
                for v in items.iter_mut() {
                    *v = prepare(std::mem::replace(v, Value::Null), &arr.items, names)?;
                }
                Ok(Value::Array(items))
            } else {
                Ok(value)
            }
        }
        Schema::Map(map) => {
            if let Value::Map(mut entries) = value {
                for v in entries.values_mut() {
                    *v = prepare(std::mem::replace(v, Value::Null), &map.types, names)?;
                }
                Ok(Value::Map(entries))
            } else {
                Ok(value)
            }
        }
        _ => Ok(value),
    }
}

fn prepare_decimal(value: Value, dec: &DecimalSchema) -> ZerobusResult<Value> {
    match value {
        Value::String(_) => Err(ZerobusError::AvroEncodingError(
            STRING_DECIMAL_MSG.to_string(),
        )),
        Value::Bytes(bytes) if matches!(dec.inner, InnerDecimalSchema::Bytes) => {
            Ok(Value::Bytes(sign_extend(bytes, dec.precision)))
        }
        other => Ok(other),
    }
}

fn prepare_record(value: Value, rec: &RecordSchema, names: &Names) -> ZerobusResult<Value> {
    let Value::Record(mut provided) = value else {
        return Ok(value);
    };
    // Rewrite provided fields in place; the Vec and every untouched entry are reused.
    for (name, v) in provided.iter_mut() {
        if let Some(&idx) = rec.lookup.get(name.as_str()) {
            *v = prepare(
                std::mem::replace(v, Value::Null),
                &rec.fields[idx].schema,
                names,
            )?;
        }
    }
    // Materialize a string bytes/fixed default ourselves; resolve would encode it as UTF-8.
    // Only fields that actually carry a string default do the (rare) presence check.
    for field in &rec.fields {
        let Some(serde_json::Value::String(s)) = &field.default else {
            continue;
        };
        if provided.iter().any(|(n, _)| n == &field.name) {
            continue;
        }
        if let Some(v) = string_default_as_bytes(s, &field.schema, names) {
            provided.push((field.name.clone(), v));
        }
    }
    Ok(Value::Record(provided))
}

fn prepare_union(value: Value, union: &UnionSchema, names: &Names) -> ZerobusResult<Value> {
    let variants = union.variants();
    match value {
        Value::Union(idx, mut inner) => {
            let branch = variants.get(idx as usize).ok_or_else(|| {
                ZerobusError::AvroEncodingError(format!("Avro union branch {idx} out of range"))
            })?;
            *inner = prepare(std::mem::replace(&mut *inner, Value::Null), branch, names)?;
            Ok(Value::Union(idx, inner))
        }
        // A bare value: apache-avro picks a text branch before a decimal one, so only a
        // decimal-without-text union would hit the corrupting string->decimal path.
        Value::String(s) => {
            let mut text = false;
            let mut decimal = false;
            for v in variants {
                match concrete(v, names) {
                    Schema::String | Schema::Enum(_) | Schema::Uuid(_) => text = true,
                    Schema::Decimal(_) | Schema::BigDecimal => decimal = true,
                    _ => {}
                }
            }
            if decimal && !text {
                return Err(ZerobusError::AvroEncodingError(
                    STRING_DECIMAL_MSG.to_string(),
                ));
            }
            Ok(Value::String(s))
        }
        Value::Bytes(bytes) => {
            for v in variants {
                if let Schema::Decimal(dec) = concrete(v, names) {
                    if matches!(dec.inner, InnerDecimalSchema::Bytes) {
                        return Ok(Value::Bytes(sign_extend(bytes, dec.precision)));
                    }
                }
            }
            Ok(Value::Bytes(bytes))
        }
        other => Ok(other),
    }
}

/// The schema a `Ref` points at, or the schema itself.
fn concrete<'a>(schema: &'a Schema, names: &'a Names) -> &'a Schema {
    match schema {
        Schema::Ref { name } => names.get(name).unwrap_or(schema),
        other => other,
    }
}

/// A string default as raw bytes (Avro maps code points 0-255 to byte values) for a `bytes` or
/// exactly-sized `fixed` field; `None` leaves other defaults to resolve.
fn string_default_as_bytes(s: &str, schema: &Schema, names: &Names) -> Option<Value> {
    let bytes: Vec<u8> = s
        .chars()
        .map(|c| u8::try_from(c as u32).ok())
        .collect::<Option<_>>()?;
    match concrete(schema, names) {
        Schema::Bytes => Some(Value::Bytes(bytes)),
        Schema::Fixed(f) if f.size == bytes.len() => Some(Value::Fixed(bytes.len(), bytes)),
        _ => None,
    }
}

/// Digits representable in `len` two's-complement bytes (mirrors apache-avro's length check).
fn max_prec_for_len(len: usize) -> usize {
    (2f64.powi(8 * len as i32 - 1) - 1.0).log10().floor() as usize
}

/// Sign-extends two's-complement `bytes` to the narrowest width whose capacity covers `precision`,
/// preserving the value; already-wide bytes are returned unchanged.
fn sign_extend(bytes: Vec<u8>, precision: usize) -> Vec<u8> {
    if bytes.is_empty() {
        return bytes;
    }
    let mut needed = bytes.len();
    while max_prec_for_len(needed) < precision {
        needed += 1;
    }
    if needed <= bytes.len() {
        return bytes;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut out = vec![fill; needed - bytes.len()];
    out.extend_from_slice(&bytes);
    out
}

#[cfg(test)]
mod tests {
    use super::{precompute, prepare};
    use crate::{ZerobusError, ZerobusResult};
    use apache_avro::types::Value;

    const DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
    const NULLABLE_DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;

    // Mirrors `encode_prepared`: run the pre-pass only when the schema needs it, then resolve and
    // write against the writer schema.
    fn encode(schema_str: &str, value: Value) -> ZerobusResult<Vec<u8>> {
        let schema = apache_avro::Schema::parse_str(schema_str).unwrap();
        let (needs_prepare, names) = precompute(&schema);
        let value = if needs_prepare {
            prepare(value, &schema, &names)?
        } else {
            value
        };
        value
            .resolve(&schema)
            .and_then(|r| {
                apache_avro::writer::datum::GenericDatumWriter::builder(&schema)
                    .build()?
                    .write_value_to_vec(r)
            })
            .map_err(|e| ZerobusError::AvroEncodingError(e.to_string()))
    }

    fn rec(field: &str, v: Value) -> Value {
        Value::Record(vec![(field.to_string(), v)])
    }

    // 591: a string on a decimal field is rejected (was silently stored as its ASCII bytes).
    #[test]
    fn rejects_string_on_decimal_field() {
        let err = encode(DEC, rec("d", Value::String("12345.67".into()))).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
        assert!(!err.is_retryable());
        assert_eq!(
            err.to_string(),
            "Avro record encoding failed: Avro decimal field does not accept a string value; \
             provide the unscaled value as AvroValue::Decimal or AvroValue::Bytes"
        );
    }

    #[test]
    fn rejects_string_on_nullable_decimal_field() {
        let err = encode(NULLABLE_DEC, rec("d", Value::String("1.23".into()))).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
    }

    // 594: spec-valid minimal-width decimal bytes are accepted and encode like full width.
    #[test]
    fn minwidth_decimal_bytes_match_full_width() {
        // 5.00 -> unscaled 500 = 0x01F4 (two bytes) vs the five bytes the precision would need.
        let min = encode(DEC, rec("d", Value::Bytes(vec![0x01, 0xF4]))).unwrap();
        let full = encode(DEC, rec("d", Value::Bytes(vec![0, 0, 0, 0x01, 0xF4]))).unwrap();
        assert_eq!(min, full);
        assert_eq!(min, vec![10, 0, 0, 0, 1, 244]);
    }

    #[test]
    fn minwidth_negative_decimal_bytes_sign_extend() {
        // -5.00 -> unscaled -500 = 0xFE0C (two bytes); sign-extends with 0xFF, not 0x00.
        let min = encode(DEC, rec("d", Value::Bytes(vec![0xFE, 0x0C]))).unwrap();
        let full = encode(
            DEC,
            rec("d", Value::Bytes(vec![0xFF, 0xFF, 0xFF, 0xFE, 0x0C])),
        )
        .unwrap();
        assert_eq!(min, full);
    }

    #[test]
    fn minwidth_decimal_bytes_in_nullable_union() {
        let bare = encode(NULLABLE_DEC, rec("d", Value::Bytes(vec![0x01, 0xF4]))).unwrap();
        let explicit = encode(
            NULLABLE_DEC,
            rec(
                "d",
                Value::Union(1, Box::new(Value::Bytes(vec![0, 0, 0, 0x01, 0xF4]))),
            ),
        )
        .unwrap();
        assert_eq!(bare, explicit);
    }

    // 592a: a string bytes default encodes to the same bytes as an explicit value (was UTF-8).
    #[test]
    fn string_bytes_default_matches_explicit() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"bytes","default":"ÿ"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        let explicit = encode(
            schema,
            Value::Record(vec![
                ("a".to_string(), Value::Long(1)),
                ("b".to_string(), Value::Bytes(vec![0xFF])),
            ]),
        )
        .unwrap();
        assert_eq!(defaulted, explicit);
        assert_eq!(defaulted, vec![2, 2, 255]);
    }

    // A schema with no decimal/bytes/fixed skips the pre-pass entirely and still round-trips; one
    // with a decimal node opts in.
    #[test]
    fn schema_without_decimal_bytes_fixed_skips_prepare() {
        let plain = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
        let parsed = apache_avro::Schema::parse_str(plain).unwrap();
        let (needs_prepare, names) = precompute(&parsed);
        assert!(
            !needs_prepare,
            "no decimal/bytes/fixed must skip the pre-pass"
        );
        assert!(names.is_empty());

        // The direct-resolve path still produces a valid datum.
        let got = encode(
            plain,
            Value::Record(vec![
                ("id".to_string(), Value::Long(7)),
                ("name".to_string(), Value::String("x".into())),
            ]),
        )
        .unwrap();
        assert!(!got.is_empty());

        // A decimal node opts in.
        let (dec_needs, _) = precompute(&apache_avro::Schema::parse_str(DEC).unwrap());
        assert!(dec_needs);
    }
}
