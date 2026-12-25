//! Corrects two apache-avro encode behaviors that would silently corrupt or diverge from the
//! Avro spec, applied to an `AvroValue` before `resolve` against the writer schema:
//!
//! - a string on a `decimal` field is rejected. apache-avro maps the string's code points to
//!   bytes and stores them as the unscaled integer, with no error, so the value is corrupted
//!   (Java and Python reject it).
//! - a top-level non-ASCII string default on a `bytes`/`fixed` field is materialized code point ->
//!   byte, per the Avro spec. apache-avro resolves such a default as UTF-8, so an omitted field
//!   gets different bytes from an explicit value. A non-ASCII string nested inside a composite
//!   default (a record, array, or map default) is left to `resolve`, since reading it would mean
//!   re-deriving the whole default-coercion path.
//!
//! apache-avro 0.23 accepts minimal-width two's-complement `decimal` bytes on its own, so this
//! pass does not widen them.
//!
//! The pass corrects a plain field and a nullable field (a union with one non-null branch). It
//! does not disambiguate a union with more than one non-null branch: `resolve` chooses that branch
//! from the value's kind, not from the `AvroValue::Union` tag, so the caller passes the exact
//! typed value there (the `encode_prepared` contract).
//!
//! [`precompute`] decides once per stream whether the pass runs, and builds the owned `Ref` name
//! table it needs. A schema with no `decimal` and no non-ASCII string `bytes`/`fixed` default
//! resolves directly, with no per-record work. The test is conservative: a schema that contains
//! such a node runs the pass even when a particular record would not change (for example a
//! `decimal` reachable only through a multi-branch union, which the pass leaves to `resolve`).
//! Making it exact would mean re-deriving `resolve`'s branch choice and walking the `Ref` graph,
//! which is the complexity this pass avoids; the wasted walk is bounded and allocation-free.
#![allow(clippy::result_large_err)]

use crate::{ZerobusError, ZerobusResult};
use apache_avro::schema::{Name, RecordField, RecordSchema, ResolvedSchema, Schema, UnionSchema};
use apache_avro::types::Value;
use std::collections::HashMap;

/// Named types for `Ref` resolution, owned so they do not borrow the parsed schema.
pub(crate) type Names = HashMap<Name, Schema>;

const STRING_DECIMAL_MSG: &str = "Avro decimal field does not accept a string value; \
    provide the unscaled value as AvroValue::Decimal or AvroValue::Bytes";

/// Decides once at stream creation whether the pass is needed and builds the name table it needs.
/// Kept off the per-record path; the schema is fixed for the stream's life.
pub(crate) fn precompute(parsed: &Schema) -> (bool, Names) {
    // `Ref` resolution needs the name table; nothing else does, so only build it then.
    let names: Names = if has_ref(parsed) {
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
    (changeable(parsed, &names, false), names)
}

/// Rewrites an `AvroValue` before `resolve`. Only reached when `precompute` found the pass needed.
/// Containers are mutated in place and leaves return themselves, so untouched subtrees keep their
/// allocations.
pub(crate) fn prepare(value: Value, schema: &Schema, names: &Names) -> ZerobusResult<Value> {
    // `resolve` strips a `Value::Union` wrapper when the schema is not a union, then matches the
    // inner value against the schema. Do the same first, so a tagged value (e.g. a `Some` on a
    // plain field) reaches the right arm and the box stays.
    if !matches!(schema, Schema::Union(_)) {
        if let Value::Union(idx, mut inner) = value {
            *inner = prepare(std::mem::replace(&mut *inner, Value::Null), schema, names)?;
            return Ok(Value::Union(idx, inner));
        }
    }
    match schema {
        Schema::Ref { name } => match names.get(name) {
            Some(resolved) => prepare(value, resolved, names),
            // A missing name is left to `resolve`, which holds the full table.
            None => Ok(value),
        },
        Schema::Decimal(_) => prepare_decimal(value),
        Schema::Record(rec) => prepare_record(value, rec, names),
        Schema::Union(union) => prepare_union(value, union, names),
        Schema::Array(arr) => {
            if let Value::Array(mut items) = value {
                if changeable(&arr.items, names, true) {
                    for v in items.iter_mut() {
                        *v = prepare(std::mem::replace(v, Value::Null), &arr.items, names)?;
                    }
                }
                Ok(Value::Array(items))
            } else {
                Ok(value)
            }
        }
        Schema::Map(map) => {
            if let Value::Map(mut entries) = value {
                if changeable(&map.types, names, true) {
                    for v in entries.values_mut() {
                        *v = prepare(std::mem::replace(v, Value::Null), &map.types, names)?;
                    }
                }
                Ok(Value::Map(entries))
            } else {
                Ok(value)
            }
        }
        _ => Ok(value),
    }
}

fn prepare_decimal(value: Value) -> ZerobusResult<Value> {
    match value {
        Value::String(_) => Err(ZerobusError::AvroEncodingError(
            STRING_DECIMAL_MSG.to_string(),
        )),
        other => Ok(other),
    }
}

fn prepare_record(value: Value, rec: &RecordSchema, names: &Names) -> ZerobusResult<Value> {
    match value {
        Value::Record(mut fields) => {
            for (name, v) in fields.iter_mut() {
                if let Some(field) = field_by_own_name(rec, name.as_str()) {
                    *v = prepare(std::mem::replace(v, Value::Null), &field.schema, names)?;
                }
            }
            // Materialize a missing non-ASCII string `bytes`/`fixed` default; `resolve` writes it
            // as UTF-8. Reuses the `Vec` and every untouched entry.
            for field in &rec.fields {
                let Some(s) = materializable_default(field, names) else {
                    continue;
                };
                if fields.iter().any(|(n, _)| n == &field.name) {
                    continue;
                }
                if let Some(v) = string_default_as_bytes(s, &field.schema, names) {
                    fields.push((field.name.clone(), v));
                }
            }
            Ok(Value::Record(fields))
        }
        // apache-avro turns a JSON object into a `Value::Map`, which `resolve` also takes for a
        // record schema. Correct it the same way, in place.
        Value::Map(mut entries) => {
            for (name, v) in entries.iter_mut() {
                if let Some(field) = field_by_own_name(rec, name.as_str()) {
                    *v = prepare(std::mem::replace(v, Value::Null), &field.schema, names)?;
                }
            }
            for field in &rec.fields {
                let Some(s) = materializable_default(field, names) else {
                    continue;
                };
                if entries.contains_key(field.name.as_str()) {
                    continue;
                }
                if let Some(v) = string_default_as_bytes(s, &field.schema, names) {
                    entries.insert(field.name.clone(), v);
                }
            }
            Ok(Value::Map(entries))
        }
        other => Ok(other),
    }
}

/// A union with one non-null branch routes any non-null value to that branch, so the pass can
/// correct it. A union with more than one non-null branch is left to `resolve`.
fn prepare_union(value: Value, union: &UnionSchema, names: &Names) -> ZerobusResult<Value> {
    let Some(branch) = sole_non_null(union) else {
        return Ok(value);
    };
    match value {
        // Keep the `Union` layer `resolve` strips; reuse the box.
        Value::Union(idx, mut inner) => {
            if !matches!(*inner, Value::Null) {
                *inner = prepare(std::mem::replace(&mut *inner, Value::Null), branch, names)?;
            }
            Ok(Value::Union(idx, inner))
        }
        Value::Null => Ok(Value::Null),
        other => prepare(other, branch, names),
    }
}

/// The field whose own name equals `name`; an alias key is skipped, since `resolve` writes only
/// the field's own name.
fn field_by_own_name<'a>(rec: &'a RecordSchema, name: &str) -> Option<&'a RecordField> {
    rec.lookup
        .get(name)
        .map(|&i| &rec.fields[i])
        .filter(|f| f.name == name)
}

/// The single non-null branch of a union, or `None` for zero or more than one.
fn sole_non_null(union: &UnionSchema) -> Option<&Schema> {
    let mut found = None;
    for v in union.variants() {
        if matches!(v, Schema::Null) {
            continue;
        }
        if found.is_some() {
            return None;
        }
        found = Some(v);
    }
    found
}

/// The JSON string a field default would materialize as bytes, if the field needs the pass: a
/// non-ASCII string default on a `bytes`/`fixed` type. An ASCII default needs nothing (its
/// code-point bytes equal its UTF-8 bytes), and apache-avro writes every other default correctly.
fn materializable_default<'a>(field: &'a RecordField, names: &Names) -> Option<&'a str> {
    let serde_json::Value::String(s) = field.default.as_ref()? else {
        return None;
    };
    if s.is_ascii() {
        return None;
    }
    matches!(
        default_target(&field.schema, names),
        Schema::Bytes | Schema::Fixed(_)
    )
    .then_some(s.as_str())
}

/// A string default as raw bytes (Avro maps code points 0-255 to byte values) for a `bytes` or
/// exactly-sized `fixed` field; `None` leaves any other default to `resolve`.
fn string_default_as_bytes(s: &str, schema: &Schema, names: &Names) -> Option<Value> {
    let bytes: Vec<u8> = s
        .chars()
        .map(|c| u8::try_from(c as u32).ok())
        .collect::<Option<_>>()?;
    match default_target(schema, names) {
        Schema::Bytes => Some(Value::Bytes(bytes)),
        Schema::Fixed(f) if f.size == bytes.len() => Some(Value::Fixed(bytes.len(), bytes)),
        _ => None,
    }
}

/// The type a field's JSON default encodes against: a `Ref` resolves to its named type, and a
/// union default binds to the union's first branch (per the Avro spec).
fn default_target<'a>(schema: &'a Schema, names: &'a Names) -> &'a Schema {
    match schema {
        Schema::Ref { name } => names
            .get(name)
            .map(|s| default_target(s, names))
            .unwrap_or(schema),
        Schema::Union(union) => union
            .variants()
            .first()
            .map(|s| default_target(s, names))
            .unwrap_or(schema),
        other => other,
    }
}

/// Whether the pass can change a value of this schema. Used to decide `needs_prepare` once, and to
/// skip a primitive collection per record. `refs` is the answer for a `Ref` node: `false` for the
/// whole-schema scan (a named type's `decimal` is seen at its inline definition), `true` for the
/// per-value collection gate (a value at a `Ref` position may need the referenced type's walk).
fn changeable(schema: &Schema, names: &Names, refs: bool) -> bool {
    match schema {
        Schema::Decimal(_) => true,
        Schema::Record(rec) => rec.fields.iter().any(|f| {
            materializable_default(f, names).is_some() || changeable(&f.schema, names, refs)
        }),
        Schema::Array(arr) => changeable(&arr.items, names, refs),
        Schema::Map(map) => changeable(&map.types, names, refs),
        Schema::Union(union) => union.variants().iter().any(|v| changeable(v, names, refs)),
        Schema::Ref { .. } => refs,
        _ => false,
    }
}

fn has_ref(schema: &Schema) -> bool {
    match schema {
        Schema::Ref { .. } => true,
        Schema::Record(rec) => rec.fields.iter().any(|f| has_ref(&f.schema)),
        Schema::Array(arr) => has_ref(&arr.items),
        Schema::Map(map) => has_ref(&map.types),
        Schema::Union(union) => union.variants().iter().any(has_ref),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{changeable, precompute};
    use crate::{AvroSchema, ZerobusError, ZerobusResult};
    use apache_avro::types::Value;

    const DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
    const NULLABLE_DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;

    // Goes through the real production path (`AvroSchema::new` + `AvroSchema::encode`), so these
    // tests fail if the ingest wiring stops running the pre-pass.
    fn encode(schema_str: &str, value: Value) -> ZerobusResult<Vec<u8>> {
        let parsed = apache_avro::Schema::parse_str(schema_str).unwrap();
        AvroSchema::new(schema_str.to_string(), parsed).encode(value)
    }

    fn rec(field: &str, v: Value) -> Value {
        Value::Record(vec![(field.to_string(), v)])
    }

    // A string on a decimal field is rejected (apache-avro stores its code points as the unscaled
    // integer, silently corrupting the value).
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

    // A string wrapped in a `Value::Union` on a plain decimal field is rejected. `resolve` strips
    // the wrapper and resolves the string against the decimal, so the pass looks through it too.
    #[test]
    fn rejects_union_wrapped_string_on_decimal_field() {
        let value = rec("d", Value::Union(1, Box::new(Value::String("1.23".into()))));
        let err = encode(DEC, value).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
    }

    // A string under a decimal field's alias is left to `resolve` (which ignores the alias on
    // write), not rejected as if it were the field's own value.
    #[test]
    fn string_under_alias_is_not_rejected() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","aliases":["old_d"],"type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
        let value = Value::Record(vec![
            ("d".to_string(), Value::Bytes(vec![0x01, 0xF4])),
            ("old_d".to_string(), Value::String("junk".into())),
        ]);
        assert!(encode(schema, value).is_ok());
    }

    // apache-avro 0.23 accepts minimal-width two's-complement decimal bytes directly; the pass
    // does not touch them. (On 0.22 these were rejected by byte length.)
    #[test]
    fn minwidth_decimal_bytes_accepted() {
        // 5.00 -> unscaled 500 = 0x01F4 (two bytes).
        let min = encode(DEC, rec("d", Value::Bytes(vec![0x01, 0xF4]))).unwrap();
        assert_eq!(min, vec![4, 1, 244]);
    }

    #[test]
    fn minwidth_negative_decimal_bytes_accepted() {
        // -5.00 -> unscaled -500 = 0xFE0C (two bytes, high bit set = negative).
        assert!(encode(DEC, rec("d", Value::Bytes(vec![0xFE, 0x0C]))).is_ok());
    }

    // A non-ASCII string default on a bytes field encodes to the same bytes as an explicit value
    // (apache-avro would write it as UTF-8).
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

    // The same, for a fixed field.
    #[test]
    fn string_fixed_default_matches_explicit() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"f","type":{"type":"fixed","name":"F","size":1},"default":"ÿ"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        let explicit = encode(
            schema,
            Value::Record(vec![
                ("a".to_string(), Value::Long(1)),
                ("f".to_string(), Value::Fixed(1, vec![0xFF])),
            ]),
        )
        .unwrap();
        assert_eq!(defaulted, explicit);
    }

    // A union default binds to the union's first branch, so a string default on a `["bytes","null"]`
    // field materializes against `bytes` (exercises `default_target`'s union arm).
    #[test]
    fn string_union_first_branch_default_matches_explicit() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":["bytes","null"],"default":"ÿ"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        let explicit = encode(
            schema,
            Value::Record(vec![
                ("a".to_string(), Value::Long(1)),
                (
                    "b".to_string(),
                    Value::Union(0, Box::new(Value::Bytes(vec![0xFF]))),
                ),
            ]),
        )
        .unwrap();
        assert_eq!(defaulted, explicit);
    }

    // A string on a decimal reached through an array item and a map value is rejected (exercises
    // the `Array` and `Map` arms of `prepare`).
    #[test]
    fn rejects_string_on_decimal_in_array_item() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"xs","type":{"type":"array","items":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}}]}"#;
        let value = rec("xs", Value::Array(vec![Value::String("1.23".into())]));
        assert!(encode(schema, value).is_err());
    }

    #[test]
    fn rejects_string_on_decimal_in_map_value() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"m","type":{"type":"map","values":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}}]}"#;
        let mut m = std::collections::HashMap::new();
        m.insert("k".to_string(), Value::String("1.23".into()));
        assert!(encode(schema, rec("m", Value::Map(m))).is_err());
    }

    // An ASCII string default needs no materialization (its code-point and UTF-8 bytes are equal).
    #[test]
    fn ascii_bytes_default_is_left_to_resolve() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"bytes","default":"xy"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        assert_eq!(defaulted, vec![2, 4, b'x', b'y']);
    }

    // A record given as a Value::Map (as a JSON object parses) is corrected the same way.
    #[test]
    fn map_record_decimal_string_is_rejected() {
        let mut m = std::collections::HashMap::new();
        m.insert("d".to_string(), Value::String("1.23".into()));
        assert!(encode(DEC, Value::Map(m)).is_err());
    }

    // A decimal in a record inside a nullable (one non-null branch) union is still corrected.
    #[test]
    fn rejects_string_in_decimal_inside_optional_record() {
        let schema = r#"{"type":"record","name":"O","fields":[{"name":"n","type":["null",{"type":"record","name":"N","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}]}]}"#;
        let value = rec("n", rec("d", Value::String("1.23".into())));
        assert!(encode(schema, value).is_err());
    }

    // A reused named type (second use is a Ref) with a string in its decimal field is rejected.
    #[test]
    fn rejects_string_on_decimal_behind_ref() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}},{"name":"b","type":"Inner"}]}"#;
        let value = Value::Record(vec![
            ("a".to_string(), rec("d", Value::Bytes(vec![0x01, 0xF4]))),
            ("b".to_string(), rec("d", Value::String("1.23".into()))),
        ]);
        assert!(encode(schema, value).is_err());
    }

    // A multi-non-null-branch union is left to resolve: a bare value routes by kind, and the pass
    // does not reject or rewrite it. A tagged bytes value on the decimal branch encodes fine.
    #[test]
    fn multi_branch_union_is_left_to_resolve() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"u","type":["null","long",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;
        // A long routes to the long branch, untouched.
        assert!(encode(schema, rec("u", Value::Long(7))).is_ok());
        // Bytes tagged onto the decimal branch (index 2) encode without the pass interfering.
        assert!(encode(
            schema,
            rec(
                "u",
                Value::Union(2, Box::new(Value::Bytes(vec![0x01, 0xF4])))
            )
        )
        .is_ok());
    }

    // A schema with no decimal and no non-ASCII bytes/fixed default skips the pass; a decimal
    // schema opts in.
    #[test]
    fn needs_prepare_is_scoped() {
        let plain = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
        let (plain_needs, names) = precompute(&apache_avro::Schema::parse_str(plain).unwrap());
        assert!(!plain_needs, "no decimal/default must skip the pass");
        assert!(names.is_empty());

        // An ASCII bytes default also skips.
        let ascii =
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"xy"}]}"#;
        let (ascii_needs, _) = precompute(&apache_avro::Schema::parse_str(ascii).unwrap());
        assert!(!ascii_needs);

        // A decimal node opts in; a non-ASCII bytes default opts in.
        let (dec_needs, _) = precompute(&apache_avro::Schema::parse_str(DEC).unwrap());
        assert!(dec_needs);
        let nonascii =
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"ÿ"}]}"#;
        let (nonascii_needs, _) = precompute(&apache_avro::Schema::parse_str(nonascii).unwrap());
        assert!(nonascii_needs);
    }

    // `changeable` as the per-value gate skips a primitive collection but walks one with a decimal.
    #[test]
    fn changeable_gates_collections() {
        let names = super::Names::new();
        let long = apache_avro::Schema::parse_str(r#""long""#).unwrap();
        assert!(!changeable(&long, &names, true));
        let dec = apache_avro::Schema::parse_str(
            r#"{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}"#,
        )
        .unwrap();
        assert!(changeable(&dec, &names, true));
    }
}
