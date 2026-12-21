//! Corrects apache-avro value coercions that would silently corrupt or wrongly reject user data,
//! applied to an `AvroValue` before `resolve` against the writer schema:
//!
//! - a string on a `decimal` field is rejected — apache-avro maps its code points to bytes and
//!   stores them as the unscaled integer, silently corrupting the value (Java/Python reject it);
//! - a minimal-width two's-complement `bytes` decimal is sign-extended to the width the declared
//!   precision needs — apache-avro rejects spec-valid short bytes. It stays a `Value::Bytes`, which
//!   `resolve` routes to the `bytes`-backed decimal branch of a union; a `Value::Decimal` would
//!   also match an earlier `fixed`-backed decimal branch and write the wrong one;
//! - a non-ASCII string `bytes`/`fixed` field default is materialized code point -> byte per the
//!   Avro spec — apache-avro would resolve it as UTF-8, so the default's bytes would differ from an
//!   explicit value (an ASCII default already encodes the same, so it is left alone).
//!
//! Inside a union the pass must act on the branch `resolve` will encode into. `resolve` ignores a
//! union value's tag index and re-selects the branch from the value's kind, so [`prepare_union`]
//! re-selects it the same way — see [`resolve_branch`] — rather than trusting the tag. That keeps
//! the pass and `resolve` on the same branch by construction.
//!
//! The decision (`needs_prepare`) and the name table are precomputed once per stream by
//! [`precompute`] and stored on `AvroSchema`; a schema the pass can't change skips it and resolves
//! directly. When the pass runs, containers are rewritten in place, so untouched subtrees keep
//! their allocations.

use crate::{ZerobusError, ZerobusResult};
use apache_avro::schema::{
    DecimalSchema, InnerDecimalSchema, Name, RecordField, RecordSchema, ResolvedSchema, Schema,
    UnionSchema,
};
use apache_avro::types::Value;
use std::collections::HashMap;

/// Named types resolved once per stream, owned so they don't borrow `parsed`.
pub(crate) type Names = HashMap<Name, Schema>;

const STRING_DECIMAL_MSG: &str = "Avro decimal field does not accept a string value; \
    provide the unscaled value as AvroValue::Decimal or AvroValue::Bytes";

/// Precomputes, once at stream creation, whether the pre-pass is needed and the owned name table
/// it uses. Kept off the per-record path; the schema is fixed for the stream's life. The name table
/// is built first so `changeable` can resolve a `Ref` field's default target, and dropped when the pass
/// won't run.
pub(crate) fn precompute(parsed: &Schema) -> (bool, Names) {
    // `changeable`/`default_targets_bytes` only consult the name table to resolve a `Ref`, so build
    // it only when the schema has one; a Ref-free schema (the common case) pays nothing.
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
    // `refs = false`: a `Ref` field's referenced type is defined inline elsewhere in the tree, so
    // its own definition decides; counting a `Ref` as changeable here would opt in a schema that
    // only references a changeable type by name.
    if changeable(parsed, &names, false) {
        (true, names)
    } else {
        (false, Names::new())
    }
}

/// Whether the schema tree contains any `Ref` node (so the name table is worth building). Does not
/// recurse through a `Ref`, so it is cycle-safe.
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

/// The field's non-ASCII string default if the pass should materialize it — i.e. a string default
/// on a `bytes`/`fixed` type (resolving a `Ref`). This is the cheap check; it allocates nothing, so
/// it runs before the `changeable` check and `string_default_as_bytes`.
fn materializable_default<'a>(field: &'a RecordField, names: &Names) -> Option<&'a str> {
    let Some(serde_json::Value::String(s)) = &field.default else {
        return None;
    };
    (!s.is_ascii() && default_targets_bytes(&field.schema, names)).then_some(s.as_str())
}

/// Whether a string field default would be materialized to bytes: a `bytes`/`fixed` type, or a
/// union whose first branch is one (Avro binds a union default to the first branch). A `Ref` is
/// resolved through [`concrete`].
fn default_targets_bytes(schema: &Schema, names: &Names) -> bool {
    match concrete(schema, names) {
        Schema::Bytes | Schema::Fixed(_) => true,
        Schema::Union(u) => matches!(
            u.variants().first().map(|v| concrete(v, names)),
            Some(Schema::Bytes | Schema::Fixed(_))
        ),
        _ => false,
    }
}

/// Rewrites an `AvroValue` in place before `resolve`. Untouched subtrees keep their allocations:
/// containers are mutated in place and leaves return themselves. Only reached when `needs_prepare`.
pub(crate) fn prepare(value: Value, schema: &Schema, names: &Names) -> ZerobusResult<Value> {
    prepare_in(value, schema, names, true)
}

/// `defaults` says whether an omitted field's default may be materialized here. It is false inside a
/// union branch that `find_schema` picked (see [`prepare_union`]): adding a field there could move
/// `resolve` to an earlier branch and silently drop the fields that branch lacks, so such defaults
/// are left to `resolve` — as the minimal-width decimal case already is.
fn prepare_in(
    value: Value,
    schema: &Schema,
    names: &Names,
    defaults: bool,
) -> ZerobusResult<Value> {
    // `resolve` strips a tagged value against a non-union schema (routing by the inner value's
    // kind), so a value wrapped in `AvroValue::Union` (e.g. built by `AvroValue::from(Some(..))`,
    // nested for `Some(Some(..))`) would otherwise slip past every correction below. Keep the layer
    // `resolve` strips and prepare what's inside it, so the recursion reaches the value at any
    // depth; a `Ref` only ever names a non-union type, so this is sound before the `Ref` arm too.
    let value = match value {
        Value::Union(idx, mut inner) if !matches!(schema, Schema::Union(_)) => {
            *inner = prepare_in(
                std::mem::replace(&mut *inner, Value::Null),
                schema,
                names,
                defaults,
            )?;
            return Ok(Value::Union(idx, inner));
        }
        other => other,
    };
    match schema {
        Schema::Ref { name } => {
            let resolved = names.get(name).ok_or_else(|| {
                ZerobusError::AvroEncodingError(format!("unknown Avro named type {name}"))
            })?;
            prepare_in(value, resolved, names, defaults)
        }
        Schema::Decimal(dec) => prepare_decimal(value, dec),
        Schema::Record(rec) => prepare_record(value, rec, names, defaults),
        // Run the union only when a branch can change; otherwise `resolve` handles the value as it
        // did before the pass, and `prepare_union` is spared a `find_schema` lookup `resolve` repeats.
        Schema::Union(union) if changeable(schema, names, true) => {
            prepare_union(value, union, names, defaults)
        }
        // Walk a collection only when its item type can actually be rewritten; a primitive
        // `array`/`map` (e.g. `array<long>`) is returned as is, with no per-item walk.
        Schema::Array(arr) if changeable(&arr.items, names, true) => {
            if let Value::Array(mut items) = value {
                for v in items.iter_mut() {
                    *v = prepare_item(
                        std::mem::replace(v, Value::Null),
                        &arr.items,
                        names,
                        defaults,
                    )?;
                }
                Ok(Value::Array(items))
            } else {
                Ok(value)
            }
        }
        Schema::Map(map) if changeable(&map.types, names, true) => {
            if let Value::Map(mut entries) = value {
                for v in entries.values_mut() {
                    *v = prepare_item(
                        std::mem::replace(v, Value::Null),
                        &map.types,
                        names,
                        defaults,
                    )?;
                }
                Ok(Value::Map(entries))
            } else {
                Ok(value)
            }
        }
        _ => Ok(value),
    }
}

/// Prepares one collection item, whose type the collection arm already cleared with [`changeable`].
/// A union item goes straight to [`prepare_union`], so the per-item walk does not re-run
/// `changeable` on the same schema once per item.
fn prepare_item(
    value: Value,
    items: &Schema,
    names: &Names,
    defaults: bool,
) -> ZerobusResult<Value> {
    match items {
        Schema::Union(union) => prepare_union(value, union, names, defaults),
        other => prepare_in(value, other, names, defaults),
    }
}

/// Whether `prepare` can change a value of `schema`. `refs` is the answer for a `Ref` node: `false`
/// when [`precompute`] scans the whole schema once (the referenced type's own definition is seen
/// elsewhere in the tree), `true` when gating a value per node (a `Ref` may name a decimal, and not
/// following it keeps this cycle-safe). The rest of the walk is the same, so a kind the pass learns
/// to rewrite is added in one place.
fn changeable(schema: &Schema, names: &Names, refs: bool) -> bool {
    match schema {
        Schema::Decimal(_) => true,
        Schema::Ref { .. } => refs,
        Schema::Record(rec) => rec.fields.iter().any(|f| {
            changeable(&f.schema, names, refs) || materializable_default(f, names).is_some()
        }),
        Schema::Array(arr) => changeable(&arr.items, names, refs),
        Schema::Map(map) => changeable(&map.types, names, refs),
        Schema::Union(union) => union.variants().iter().any(|v| changeable(v, names, refs)),
        _ => false,
    }
}

fn prepare_decimal(value: Value, dec: &DecimalSchema) -> ZerobusResult<Value> {
    match value {
        Value::String(_) => Err(ZerobusError::AvroEncodingError(
            STRING_DECIMAL_MSG.to_string(),
        )),
        // Sign-extend to the width the precision needs (apache-avro rejects shorter spec-valid
        // bytes), but keep it a `Value::Bytes`: `resolve` routes that to the `bytes`-backed decimal
        // branch of a union, whereas a `Value::Decimal` would also match an earlier `fixed`-backed
        // decimal branch and land in the wrong one. A union can't also hold a plain `bytes` branch.
        Value::Bytes(bytes) if matches!(dec.inner, InnerDecimalSchema::Bytes) => {
            Ok(Value::Bytes(sign_extend(bytes, dec.precision)))
        }
        other => Ok(other),
    }
}

fn prepare_record(
    value: Value,
    rec: &RecordSchema,
    names: &Names,
    defaults: bool,
) -> ZerobusResult<Value> {
    match value {
        Value::Record(mut fields) => {
            for (name, v) in fields.iter_mut() {
                if let Some(f) = field_by_own_name(rec, name) {
                    *v = prepare_in(
                        std::mem::replace(v, Value::Null),
                        &f.schema,
                        names,
                        defaults,
                    )?;
                }
            }
            for field in rec.fields.iter().filter(|_| defaults) {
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
        // `resolve` also takes a map for a record (a JSON object decodes to `Value::Map`); keep it
        // a map so `resolve` doesn't rebuild a `HashMap` from a `Value::Record`.
        Value::Map(mut entries) => {
            for (name, v) in entries.iter_mut() {
                if let Some(f) = field_by_own_name(rec, name) {
                    *v = prepare_in(
                        std::mem::replace(v, Value::Null),
                        &f.schema,
                        names,
                        defaults,
                    )?;
                }
            }
            for field in rec.fields.iter().filter(|_| defaults) {
                let Some(s) = materializable_default(field, names) else {
                    continue;
                };
                if entries.contains_key(&field.name) {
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

/// The record field a provided key names, by the field's *own* name. `rec.lookup` also maps each
/// alias, but `resolve` reads only the field's own name, so a value under an alias is left alone.
fn field_by_own_name<'a>(rec: &'a RecordSchema, name: &str) -> Option<&'a RecordField> {
    rec.lookup
        .get(name)
        .map(|&i| &rec.fields[i])
        .filter(|f| f.name == name)
}

fn prepare_union(
    value: Value,
    union: &UnionSchema,
    names: &Names,
    defaults: bool,
) -> ZerobusResult<Value> {
    // `resolve` drops one tag layer per union level (`Value::Union(_i, v) => *v`) and re-selects the
    // branch from the remaining value's *kind*. Keep the layer `resolve` would strip and re-select
    // the same way, so the pass never changes the branch — a double-wrapped value keeps its layer
    // count, and the tag index stays advisory (`resolve` ignores it).
    let prepare_inner = |inner: Value| match resolve_branch(&inner, union, names) {
        // Suppress defaults when `find_schema` chose the branch: materializing one adds a field, and
        // `resolve` re-runs the lookup, so a new field could move it to an earlier branch. A shortcut
        // branch is the sole match (or a decimal with no default), so it can't move.
        Some((branch, from_find_schema)) => {
            prepare_in(inner, branch, names, defaults && !from_find_schema)
        }
        // No branch matches the value's kind; nothing to rewrite, and `resolve` reports the mismatch.
        None => Ok(inner),
    };
    match value {
        // Reuse the caller's box instead of freeing it and allocating another: on the per-record
        // path `AvroValue::from` tags every `Option`, so a fresh box per nullable field would add
        // one free and one allocation to each record.
        Value::Union(idx, mut boxed) => {
            *boxed = prepare_inner(std::mem::replace(&mut *boxed, Value::Null))?;
            Ok(Value::Union(idx, boxed))
        }
        other => prepare_inner(other),
    }
}

/// The union branch `resolve` will encode `value` into, and whether
/// [`UnionSchema::find_schema_with_known_schemata`] chose it (the caller suppresses branch-moving
/// corrections under a `find_schema` branch).
///
/// A non-null value in a union with exactly one non-null branch can only go there, so route it
/// directly — before `find_schema`, which resolves a copy against each branch and so rejects a value
/// the pass has not fixed yet (such as a minimal-width decimal nested in a record). A minimal-width
/// `bytes` decimal in a wider union is the other value `find_schema` rejects early, so route it to
/// the union's unique `bytes`-backed decimal branch (the spec allows at most one `bytes` branch).
/// Both shortcuts are the branch `find_schema` would pick once the value is fixed, so they report
/// `false`. Every other value defers to `find_schema` — the function `resolve` itself uses — so the
/// branch matches by construction (map/record duality, named types, and numeric promotion included).
fn resolve_branch<'a>(
    value: &Value,
    union: &'a UnionSchema,
    names: &'a Names,
) -> Option<(&'a Schema, bool)> {
    if !matches!(value, Value::Null) {
        let mut non_null = union
            .variants()
            .iter()
            .filter(|v| !matches!(v, Schema::Null));
        if let (Some(branch), None) = (non_null.next(), non_null.next()) {
            return Some((branch, false));
        }
    }
    if matches!(value, Value::Bytes(_)) {
        if let Some(dec) = union.variants().iter().find(|v| {
            matches!(concrete(v, names), Schema::Decimal(d) if matches!(d.inner, InnerDecimalSchema::Bytes))
        }) {
            return Some((dec, false));
        }
    }
    union
        .find_schema_with_known_schemata(value, Some(names), None)
        .map(|(_, schema)| (schema, true))
}

/// The schema a `Ref` points at, or the schema itself.
fn concrete<'a>(schema: &'a Schema, names: &'a Names) -> &'a Schema {
    match schema {
        Schema::Ref { name } => names.get(name).unwrap_or(schema),
        other => other,
    }
}

/// A string default as raw bytes (Avro maps code points 0-255 to byte values) for a `bytes` or
/// exactly-sized `fixed` field, or a union whose first branch is one; `None` leaves other defaults
/// to resolve.
fn string_default_as_bytes(s: &str, schema: &Schema, names: &Names) -> Option<Value> {
    let bytes: Vec<u8> = s
        .chars()
        .map(|c| u8::try_from(c as u32).ok())
        .collect::<Option<_>>()?;
    match concrete(schema, names) {
        Schema::Bytes => Some(Value::Bytes(bytes)),
        Schema::Fixed(f) if f.size == bytes.len() => Some(Value::Fixed(bytes.len(), bytes)),
        // Avro binds a union field's default to its first branch.
        Schema::Union(u) => match u.variants().first().map(|v| concrete(v, names)) {
            Some(Schema::Bytes) => Some(Value::Union(0, Box::new(Value::Bytes(bytes)))),
            Some(Schema::Fixed(f)) if f.size == bytes.len() => {
                Some(Value::Union(0, Box::new(Value::Fixed(f.size, bytes))))
            }
            _ => None,
        },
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
    use super::precompute;
    use crate::{AvroSchema, ZerobusError, ZerobusResult};
    use apache_avro::types::Value;
    use std::collections::HashMap;

    const DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
    const NULLABLE_DEC: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;
    const STRING_DECIMAL_ERR: &str =
        "Avro record encoding failed: Avro decimal field does not accept a string value; \
         provide the unscaled value as AvroValue::Decimal or AvroValue::Bytes";

    // Encodes through the real `AvroSchema` path (precompute + the pre-pass + resolve), so the
    // `needs_prepare` wiring and the name table are exercised, not `prepare` in isolation.
    fn encode(schema_str: &str, value: Value) -> ZerobusResult<Vec<u8>> {
        let parsed = apache_avro::Schema::parse_str(schema_str).unwrap();
        AvroSchema::new(schema_str.to_string(), parsed).encode(value)
    }

    fn rec(field: &str, v: Value) -> Value {
        Value::Record(vec![(field.to_string(), v)])
    }

    // A string on a decimal field is rejected (apache-avro would store its code points as the
    // unscaled integer).
    #[test]
    fn rejects_string_on_decimal_field() {
        let err = encode(DEC, rec("d", Value::String("12345.67".into()))).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
        assert!(!err.is_retryable());
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A string tagged in a `Union` on a plain (non-union) decimal field is still rejected: `prepare`
    // keeps the layer `resolve` strips and prepares what's inside it, so a value built by
    // `AvroValue::from(Some(..))` can't smuggle a string past the check.
    #[test]
    fn rejects_tagged_string_on_decimal_field() {
        let err = encode(
            DEC,
            rec(
                "d",
                Value::Union(1, Box::new(Value::String("12345.67".into()))),
            ),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A string wrapped twice, as `AvroValue::from(Some(Some(s)))` builds it, is still rejected:
    // `prepare` keeps each `Union` layer and recurses into it, so the string is reached at any depth.
    #[test]
    fn rejects_double_wrapped_string_on_decimal_field() {
        let err = encode(DEC, rec("d", Value::from(Some(Some("1.23".to_string()))))).unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // `AvroValue::from(Some(s))` tags index 1; on a decimal-*first* union (`[decimal, "null"]`)
    // that index is `null`, so the tagged value would miss the decimal unless the tagged arm routes
    // a non-null value to the sole non-null branch. The string is still rejected.
    #[test]
    fn rejects_tagged_string_on_decimal_first_union() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":[{"type":"bytes","logicalType":"decimal","precision":10,"scale":2},"null"]}]}"#;
        let err = encode(schema, rec("d", Value::from(Some("1.23".to_string())))).unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A string tagged at a non-string index in a wider union that has a `string` branch is left to
    // `resolve`, which routes it to the `string` branch — matching the bare form, not rejected.
    // `AvroValue::from(Some("hello"))` tags index 1 (the decimal) here.
    #[test]
    fn keeps_tagged_string_when_union_has_a_text_branch() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2},"string"]}]}"#;
        assert!(encode(schema, rec("d", Value::from(Some("hello".to_string())))).is_ok());
    }

    // `resolve` never reads the tag, so an out-of-range one encodes like the bare value.
    #[test]
    fn leaves_out_of_range_tag_to_resolve() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2},"long"]}]}"#;
        let tagged = encode(schema, rec("d", Value::Union(7, Box::new(Value::Long(1))))).unwrap();
        assert_eq!(tagged, encode(schema, rec("d", Value::Long(1))).unwrap());
    }

    // A `Value::Map` in a union with both a record and a map branch is prepared against the branch
    // `resolve` picks by kind (map/record duality is first-in-union-order), not the tag index. So a
    // map default materialized on the record branch never leaks into a map, and a tagged value
    // encodes the same as the bare one. `R` has a non-ASCII `bytes` default so `needs_prepare`.
    const MAP_FIRST: &str = r#"{"type":"record","name":"Outer","fields":[{"name":"d","type":["null",{"type":"map","values":"bytes"},{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"ÿ"}]}]}]}"#;
    const RECORD_FIRST: &str = r#"{"type":"record","name":"Outer","fields":[{"name":"d","type":["null",{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"ÿ"}]},{"type":"map","values":"bytes"}]}]}"#;

    fn one_entry_map() -> Value {
        let mut m = HashMap::new();
        m.insert("k".to_string(), Value::Bytes(vec![0x09]));
        Value::Map(m)
    }

    // Map branch first: `resolve` routes the map to the map branch, so no record default is injected,
    // tagged (at the record index) encodes like bare, and the map carries only the caller's entry.
    #[test]
    fn tagged_map_follows_resolve_to_the_map_branch() {
        let tagged = encode(
            MAP_FIRST,
            rec("d", Value::Union(2, Box::new(one_entry_map()))),
        )
        .unwrap();
        let bare = encode(MAP_FIRST, rec("d", one_entry_map())).unwrap();
        assert_eq!(tagged, bare);
        // branch 1 (map, zigzag 2), one entry (count 2): "k" -> [0x09], then end (0). No `b`.
        assert_eq!(tagged, vec![2, 2, 2, 107, 2, 9, 0]);
    }

    // Record branch first: `resolve` routes the map to the record branch. The union has two non-null
    // branches, so the pass leaves `b`'s default to `resolve` rather than materialize it (which could
    // move the branch); tagged and bare still agree, on the record branch (index 1, zigzag 2).
    #[test]
    fn map_on_record_first_union_follows_the_record_branch() {
        let tagged = encode(
            RECORD_FIRST,
            rec("d", Value::Union(1, Box::new(one_entry_map()))),
        )
        .unwrap();
        let bare = encode(RECORD_FIRST, rec("d", one_entry_map())).unwrap();
        assert_eq!(tagged, bare);
        assert_eq!(tagged[0], 2);
    }

    #[test]
    fn rejects_string_on_nullable_decimal_field() {
        let err = encode(NULLABLE_DEC, rec("d", Value::String("1.23".into()))).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
    }

    // A record given as a `Value::Map` (how a JSON object decodes) is corrected like a
    // `Value::Record`, so the string-on-decimal reject still fires.
    #[test]
    fn rejects_string_on_decimal_field_given_as_map() {
        let mut m = HashMap::new();
        m.insert("d".to_string(), Value::String("12345.67".into()));
        let err = encode(DEC, Value::Map(m)).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
    }

    // A map-record's decimal is also corrected (not only rejected): minimal-width bytes encode the
    // same whether the record is a `Value::Map` or a `Value::Record`.
    #[test]
    fn map_record_decimal_is_corrected_like_a_record() {
        let mut m = HashMap::new();
        m.insert("d".to_string(), Value::Bytes(vec![0x01, 0xF4]));
        let from_map = encode(DEC, Value::Map(m)).unwrap();
        let from_rec = encode(DEC, rec("d", Value::Bytes(vec![0x01, 0xF4]))).unwrap();
        assert_eq!(from_map, from_rec);
    }

    // A decimal reached through a `Ref` (a named type used twice) is still corrected; this is the
    // only path that exercises the name-table lookup.
    #[test]
    fn rejects_string_on_decimal_field_through_ref() {
        let schema = r#"{"type":"record","name":"R","fields":[
            {"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}},
            {"name":"b","type":"Inner"}]}"#;
        let value = Value::Record(vec![
            ("a".to_string(), rec("d", Value::Bytes(vec![0x01, 0xF4]))),
            ("b".to_string(), rec("d", Value::String("1.23".into()))),
        ]);
        let err = encode(schema, value).unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A value under a field *alias* is left to `resolve` (which ignores it), not checked against the
    // field's own schema — so a string under a decimal field's alias does not wrongly fail.
    #[test]
    fn ignores_a_value_under_a_field_alias() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","aliases":["old_d"],"type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
        let value = Value::Record(vec![
            ("d".to_string(), Value::Bytes(vec![0x01, 0xF4])),
            ("old_d".to_string(), Value::String("not encoded".into())),
        ]);
        assert!(encode(schema, value).is_ok());
    }

    // A string in a decimal nested inside a nullable record (a bare, untagged value) is corrected:
    // the union has a single non-null branch, so the pre-pass recurses into it.
    #[test]
    fn rejects_string_in_decimal_inside_optional_record() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"n","type":["null",{"type":"record","name":"Inner","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}]}]}"#;
        let err = encode(schema, rec("n", rec("d", Value::String("1.23".into())))).unwrap_err();
        assert!(matches!(err, ZerobusError::AvroEncodingError(_)));
    }

    // A wider union with a text branch keeps apache-avro's choice: a bare string is not rejected.
    #[test]
    fn keeps_string_when_union_has_a_text_branch() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null","string",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;
        assert!(encode(schema, rec("d", Value::String("hi".into()))).is_ok());
    }

    // The gate skips a union whose branches the pass can't change. A wider union of decimal-free,
    // default-free records is not changeable, so the `Union` arm falls through and `prepare_union`
    // (and its `find_schema` lookup `resolve` would repeat) never runs. A decimal branch opts back in.
    #[test]
    fn changeable_gates_the_union_arm() {
        let parse = |s: &str| apache_avro::Schema::parse_str(s).unwrap();
        let names = super::Names::new();

        let plain = parse(
            r#"["null",{"type":"record","name":"A","fields":[{"name":"x","type":"long"}]},{"type":"record","name":"B","fields":[{"name":"y","type":"long"}]}]"#,
        );
        assert!(!super::changeable(&plain, &names, true));

        let with_decimal = parse(
            r#"["null",{"type":"record","name":"A","fields":[{"name":"x","type":"long"}]},{"type":"record","name":"B","fields":[{"name":"y","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}]"#,
        );
        assert!(super::changeable(&with_decimal, &names, true));
    }

    // Materializing a record's default must not move the record to an earlier union branch (which
    // would drop the fields that branch lacks). `find_schema` picks `B` (only `B` has `x`); injecting
    // `B`'s `b` default would make the earlier `A` match and drop `x`. The pass leaves the default to
    // `resolve`, so the value stays on `B`.
    #[test]
    fn record_default_does_not_move_union_branch() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"u","type":[{"type":"record","name":"A","fields":[{"name":"b","type":"bytes"}]},{"type":"record","name":"B","fields":[{"name":"b","type":"bytes","default":"ÿ"},{"name":"x","type":"long"}]}]}]}"#;
        let out = encode(schema, rec("u", rec("x", Value::Long(7)))).unwrap();
        // Union branch `B` is index 1 (zigzag 2); `A` (index 0) would be a leading 0 and drop `x`.
        assert_eq!(out[0], 2);
    }

    // In a wider union with no text branch, `find_schema` routes a bare string to the `decimal`
    // branch, and the pass rejects it there — the `AvroValue::Union` tag does not choose the branch.
    #[test]
    fn rejects_string_in_wider_union_resolving_to_decimal() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null","long",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;
        let err = encode(schema, rec("d", Value::String("1.23".into()))).unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // Spec-valid minimal-width decimal bytes are accepted and encode like full width.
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

    // In a nullable decimal, a bare minimal-width bytes value is widened and stays a `Value::Bytes`,
    // which `resolve` routes to the decimal branch — matching the explicitly tagged form.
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

    // A tagged minimal-width decimal is widened like the bare form (exercises the tagged `Union`
    // arm with a value that needs correction).
    #[test]
    fn widens_tagged_minwidth_decimal_bytes() {
        let tagged = encode(
            NULLABLE_DEC,
            rec(
                "d",
                Value::Union(1, Box::new(Value::Bytes(vec![0x01, 0xF4]))),
            ),
        )
        .unwrap();
        let bare = encode(NULLABLE_DEC, rec("d", Value::Bytes(vec![0x01, 0xF4]))).unwrap();
        assert_eq!(tagged, bare);
    }

    // On a union that lists a `fixed`-backed decimal before a `bytes`-backed one, a widened value
    // must stay a `Value::Bytes` so it lands on the tagged `bytes` branch (branch 1); a `Decimal`
    // would also match the earlier `fixed` branch and silently write the wrong one.
    #[test]
    fn widened_bytes_decimal_stays_on_its_union_branch() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":[{"type":"fixed","name":"F","size":5,"logicalType":"decimal","precision":10,"scale":0},{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}"#;
        // 5.00 -> unscaled 500 = 0x01F4, minimal-width, tagged for the bytes branch (index 1).
        let out = encode(
            schema,
            rec(
                "d",
                Value::Union(1, Box::new(Value::Bytes(vec![0x01, 0xF4]))),
            ),
        )
        .unwrap();
        // branch 1 (zigzag 2), then the five sign-extended bytes as a `bytes` value (length 5 -> 10).
        assert_eq!(out, vec![2, 10, 0, 0, 0, 0x01, 0xF4]);
    }

    // A minimal-width `bytes` decimal nested in a record that sits in a union is widened and encodes.
    // The sole non-null branch is chosen before `find_schema`, which would reject the record while
    // its decimal is still minimal-width, leaving the record unwidened for `resolve` to reject.
    #[test]
    fn minwidth_decimal_bytes_in_record_in_union() {
        let schema = r#"{"type":"record","name":"Outer","fields":[{"name":"r","type":["null",{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}]}]}"#;
        let minwidth = encode(schema, rec("r", rec("d", Value::Bytes(vec![0x01, 0xF4])))).unwrap();
        let explicit = encode(
            schema,
            rec("r", rec("d", Value::Bytes(vec![0, 0, 0, 0x01, 0xF4]))),
        )
        .unwrap();
        assert_eq!(minwidth, explicit);
    }

    // A double-wrapped value (`AvroValue::from(Some(Some(x)))` builds `Union(_, Union(_, x))`) encodes
    // on the branch `resolve` picks. The pass keeps each union layer, so it does not shift the branch;
    // before, it dropped the outer layer and `resolve` then routed the inner kind to another branch.
    // `d` (a decimal) makes the schema need the pass; `n` is a `["long","int"]` union.
    #[test]
    fn double_wrapped_value_keeps_resolves_branch() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]},{"name":"n","type":["long","int"]}]}"#;
        let out = encode(
            schema,
            Value::Record(vec![
                ("d".to_string(), Value::Union(0, Box::new(Value::Null))),
                ("n".to_string(), Value::from(Some(Some(5i32)))),
            ]),
        )
        .unwrap();
        // d: null branch (0). n: the `long` branch (0), then long 5 (zigzag 10) — not the `int`
        // branch (which would be a leading 2 before the 10).
        assert_eq!(out, vec![0, 0, 10]);
    }

    // A string in a decimal array item is rejected (exercises the array arm).
    #[test]
    fn rejects_string_in_decimal_array_item() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"ds","type":{"type":"array","items":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}}]}"#;
        let err = encode(
            schema,
            rec("ds", Value::Array(vec![Value::String("1.23".into())])),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A string in a decimal map value is rejected (exercises the map arm).
    #[test]
    fn rejects_string_in_decimal_map_value() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"dm","type":{"type":"map","values":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}}]}"#;
        let mut m = HashMap::new();
        m.insert("k".to_string(), Value::String("1.23".into()));
        let err = encode(schema, rec("dm", Value::Map(m))).unwrap_err();
        assert_eq!(err.to_string(), STRING_DECIMAL_ERR);
    }

    // A non-ASCII string bytes default encodes to the same bytes as an explicit value (apache-avro
    // would store it as UTF-8).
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

    // The same default materialization works when the record is a `Value::Map` (injected via
    // `contains_key`), matching the record form.
    #[test]
    fn string_bytes_default_matches_explicit_as_map() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"bytes","default":"ÿ"}]}"#;
        let mut m = HashMap::new();
        m.insert("a".to_string(), Value::Long(1));
        let from_map = encode(schema, Value::Map(m)).unwrap();
        assert_eq!(from_map, encode(schema, rec("a", Value::Long(1))).unwrap());
        assert_eq!(from_map, vec![2, 2, 255]);
    }

    // A non-ASCII string default on a `fixed` field (and on a `Ref` to a `fixed`) is materialized to
    // code-point bytes, matching an explicit `Value::Fixed`; apache-avro would store it as UTF-8,
    // whose byte length wouldn't fit the fixed size.
    #[test]
    fn string_fixed_default_matches_explicit() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"f","type":{"type":"fixed","name":"F","size":1},"default":"ÿ"},{"name":"g","type":"F","default":"þ"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        let explicit = encode(
            schema,
            Value::Record(vec![
                ("a".to_string(), Value::Long(1)),
                ("f".to_string(), Value::Fixed(1, vec![0xFF])),
                ("g".to_string(), Value::Fixed(1, vec![0xFE])),
            ]),
        )
        .unwrap();
        assert_eq!(defaulted, explicit);
    }

    // A non-ASCII string default on a union field whose first branch is bytes is materialized on
    // that branch, matching an explicit value.
    #[test]
    fn string_union_default_matches_explicit() {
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

    // The same, for a union whose first branch is `fixed` (exercises the `fixed`-first arm of
    // `string_default_as_bytes`, which the bytes-first test above does not reach).
    #[test]
    fn string_fixed_first_union_default_matches_explicit() {
        let schema = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":[{"type":"fixed","name":"F","size":1},"null"],"default":"ÿ"}]}"#;
        let defaulted = encode(schema, rec("a", Value::Long(1))).unwrap();
        let explicit = encode(
            schema,
            Value::Record(vec![
                ("a".to_string(), Value::Long(1)),
                (
                    "b".to_string(),
                    Value::Union(0, Box::new(Value::Fixed(1, vec![0xFF]))),
                ),
            ]),
        )
        .unwrap();
        assert_eq!(defaulted, explicit);
    }

    // A schema the pass can't change skips it (and still round-trips): no decimal, a plain bytes
    // field with no string default, an ASCII bytes default, and a big-decimal node all stay out; a
    // decimal and a non-ASCII bytes default opt in.
    #[test]
    fn needs_prepare_only_when_the_pass_can_change_something() {
        let needs = |s: &str| precompute(&apache_avro::Schema::parse_str(s).unwrap()).0;

        let plain = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
        let (plain_needs, names) = precompute(&apache_avro::Schema::parse_str(plain).unwrap());
        assert!(!plain_needs, "no decimal or string-default bytes: skip");
        assert!(names.is_empty());
        let got = encode(
            plain,
            Value::Record(vec![
                ("id".to_string(), Value::Long(7)),
                ("name".to_string(), Value::String("x".into())),
            ]),
        )
        .unwrap();
        assert!(!got.is_empty());

        // A plain bytes field with no string default does not need the pass.
        assert!(!needs(
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":"bytes"}]}"#
        ));
        // An ASCII bytes default encodes the same as code-point bytes, so the pass is a no-op.
        assert!(!needs(
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"hi"}]}"#
        ));
        // `prepare` has no big-decimal arm, so a big-decimal-only schema does not need the pass.
        assert!(!needs(
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":{"type":"bytes","logicalType":"big-decimal"}}]}"#
        ));

        // A decimal opts in; so does a non-ASCII string default on a bytes field.
        assert!(needs(DEC));
        assert!(needs(
            r#"{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"ÿ"}]}"#
        ));
    }
}
