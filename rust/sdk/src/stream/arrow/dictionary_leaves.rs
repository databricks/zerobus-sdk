//! String leaves of an Arrow schema, and the wire schema that sends some of them as
//! dictionaries.
//!
//! A string leaf is a `Utf8` or `LargeUtf8` field that a top-level column reaches through
//! struct children, list elements, and map keys or values. A nested leaf has no column of its
//! own, so the dictionary planner names each leaf that it samples or sends as a dictionary by
//! its [`LeafPath`].
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "staging module: the dictionary planner that calls it is not merged yet"
    )
)]

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};

use crate::schema::VARIANT_EXTENSION_NAME;

/// Deepest leaf searched, where a top-level field has depth 0. It stops recursion on very
/// deep schemas; it is not a cost limit.
const MAX_LEAF_DEPTH: usize = 8;

/// One step from a field down to one of its children.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum LeafStep {
    /// The child of a `Struct` at this index.
    StructChild(usize),
    /// The element of a `List` or `LargeList`.
    ListElement,
    /// The key of a `Map` entry.
    MapKey,
    /// The value of a `Map` entry.
    MapValue,
}

/// The path from a top-level column down to one string leaf.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct LeafPath {
    /// Index of the top-level field in the schema.
    pub(crate) column: usize,
    /// One step per depth level; empty for a top-level string field.
    pub(crate) steps: Vec<LeafStep>,
}

/// Returns the string leaves that the planner can send as dictionaries, depth-first in field
/// order.
///
/// The search does not enter VARIANT fields, whose layout the variant extension type fixes,
/// dictionaries that the caller built, or nested types other than struct, list, large list and
/// map. Leaves deeper than [`MAX_LEAF_DEPTH`] are not candidates.
pub(crate) fn candidate_leaves(schema: &Schema) -> Vec<LeafPath> {
    let mut leaves = Vec::new();
    for (column, field) in schema.fields().iter().enumerate() {
        let mut path = LeafPath {
            column,
            steps: Vec::new(),
        };
        push_candidate_leaves(field, &mut path, &mut leaves);
    }
    leaves
}

fn push_candidate_leaves(field: &Field, path: &mut LeafPath, leaves: &mut Vec<LeafPath>) {
    if field.extension_type_name() == Some(VARIANT_EXTENSION_NAME) {
        return;
    }
    match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => leaves.push(path.clone()),
        // A child would be deeper than the cap.
        _ if path.steps.len() >= MAX_LEAF_DEPTH => {}
        DataType::Struct(children) => {
            for (index, child) in children.iter().enumerate() {
                push_child_candidate_leaves(LeafStep::StructChild(index), child, path, leaves);
            }
        }
        DataType::List(element) | DataType::LargeList(element) => {
            push_child_candidate_leaves(LeafStep::ListElement, element, path, leaves);
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(entry) = entries.data_type() {
                if let [key, value] = &entry[..] {
                    push_child_candidate_leaves(LeafStep::MapKey, key, path, leaves);
                    push_child_candidate_leaves(LeafStep::MapValue, value, path, leaves);
                }
            }
        }
        _ => {}
    }
}

fn push_child_candidate_leaves(
    step: LeafStep,
    child: &Field,
    path: &mut LeafPath,
    leaves: &mut Vec<LeafPath>,
) {
    path.steps.push(step);
    push_candidate_leaves(child, path, leaves);
    path.steps.pop();
}

/// Returns the values of the string leaf at `path` for exactly the rows of `batch`, which can
/// be a slice.
///
/// A sliced list or map column keeps its whole child, so its byte count includes values of
/// rows outside the slice. These are only the values that the rows reference. Values under a
/// null parent row stay, because the IPC writer sends them too.
pub(crate) fn leaf_values(batch: &RecordBatch, path: &LeafPath) -> Result<ArrayRef, ArrowError> {
    let mut values = batch.columns().get(path.column).map(Arc::clone);
    for step in &path.steps {
        values = values.and_then(|values| child_values(&values, *step));
    }
    match values {
        Some(values) if matches!(values.data_type(), DataType::Utf8 | DataType::LargeUtf8) => {
            Ok(values)
        }
        _ => Err(not_a_candidate_leaf(path)),
    }
}

/// The values of the child at `step` for exactly the rows of `values`.
fn child_values(values: &ArrayRef, step: LeafStep) -> Option<ArrayRef> {
    match step {
        // Struct children are already sliced to the struct's rows.
        LeafStep::StructChild(index) => {
            values.as_struct_opt()?.columns().get(index).map(Arc::clone)
        }
        LeafStep::ListElement => {
            if let Some(list) = values.as_list_opt::<i32>() {
                referenced_values(list.value_offsets(), list.values())
            } else {
                let list = values.as_list_opt::<i64>()?;
                referenced_values(list.value_offsets(), list.values())
            }
        }
        LeafStep::MapKey => {
            let map = values.as_map_opt()?;
            referenced_values(map.value_offsets(), map.keys())
        }
        LeafStep::MapValue => {
            let map = values.as_map_opt()?;
            referenced_values(map.value_offsets(), map.values())
        }
    }
}

/// The part of a list or map child that the rows with these `offsets` reference.
fn referenced_values<O: OffsetSizeTrait>(offsets: &[O], child: &ArrayRef) -> Option<ArrayRef> {
    let start = offsets.first()?.as_usize();
    let end = offsets.last()?.as_usize();
    Some(child.slice(start, end - start))
}

/// Returns `schema` with each planned leaf retyped to `Dictionary(Int32, LargeUtf8)`. Field
/// names, nullability and metadata, schema metadata, and map sortedness stay as they are.
///
/// A planned path that is not one of the schema's [`candidate_leaves`] is an error.
pub(crate) fn wire_schema(
    schema: &Schema,
    planned_leaves: &[LeafPath],
) -> Result<SchemaRef, ArrowError> {
    let candidates: HashSet<LeafPath> = candidate_leaves(schema).into_iter().collect();
    let mut fields = schema.fields().to_vec();
    for path in planned_leaves {
        if !candidates.contains(path) {
            return Err(not_a_candidate_leaf(path));
        }
        let field = with_dictionary_leaf(&fields[path.column], &path.steps)
            .ok_or_else(|| not_a_candidate_leaf(path))?;
        fields[path.column] = Arc::new(field);
    }
    Ok(Arc::new(
        Schema::new(fields).with_metadata(schema.metadata().clone()),
    ))
}

/// `field` with the leaf at `steps` below it retyped to the wire type, or `None` when the
/// steps do not fit the field.
fn with_dictionary_leaf(field: &Field, steps: &[LeafStep]) -> Option<Field> {
    let Some((step, below)) = steps.split_first() else {
        return Some(field.clone().with_data_type(wire_leaf_type()));
    };
    let data_type = match (step, field.data_type()) {
        (LeafStep::StructChild(index), DataType::Struct(children)) => {
            DataType::Struct(with_dictionary_child(children, *index, below)?)
        }
        (LeafStep::ListElement, DataType::List(element)) => {
            DataType::List(Arc::new(with_dictionary_leaf(element, below)?))
        }
        (LeafStep::ListElement, DataType::LargeList(element)) => {
            DataType::LargeList(Arc::new(with_dictionary_leaf(element, below)?))
        }
        (LeafStep::MapKey | LeafStep::MapValue, DataType::Map(entries, sorted)) => {
            let DataType::Struct(entry) = entries.data_type() else {
                return None;
            };
            let index = if *step == LeafStep::MapKey { 0 } else { 1 };
            let entry = DataType::Struct(with_dictionary_child(entry, index, below)?);
            let entries = entries.as_ref().clone().with_data_type(entry);
            DataType::Map(Arc::new(entries), *sorted)
        }
        _ => return None,
    };
    Some(field.clone().with_data_type(data_type))
}

/// `children` with the leaf at `steps` below child `index` retyped to the wire type.
fn with_dictionary_child(children: &Fields, index: usize, steps: &[LeafStep]) -> Option<Fields> {
    let mut children = children.to_vec();
    let child = children.get_mut(index)?;
    *child = Arc::new(with_dictionary_leaf(child, steps)?);
    Some(children.into())
}

/// The type of a planned leaf on the wire. Its `LargeUtf8` values match the server's string
/// type.
fn wire_leaf_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8))
}

fn not_a_candidate_leaf(path: &LeafPath) -> ArrowError {
    ArrowError::InvalidArgumentError(format!("{path:?} is not a candidate string leaf"))
}

/// Converts `batch` to `wire_schema`, which [`wire_schema`] built from the batch's schema:
/// one cast per column whose type changed, and the other columns shared as they are.
pub(crate) fn to_wire_batch(
    batch: &RecordBatch,
    wire_schema: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .zip(wire_schema.fields())
        .map(|(column, wire_field)| {
            if column.data_type() == wire_field.data_type() {
                Ok(Arc::clone(column))
            } else {
                arrow_cast::cast(column.as_ref(), wire_field.data_type())
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    // A batch without columns cannot get its row count from them.
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(wire_schema), columns, &options)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::builder::{
        Int64Builder, LargeListBuilder, LargeStringBuilder, ListBuilder, MapBuilder,
        NullBufferBuilder, StringBuilder, StructBuilder,
    };
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Int32Array, Int64Array, LargeStringArray, ListArray, StringArray, StructArray,
    };
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
    use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
    use arrow_schema::{UnionFields, UnionMode};
    use futures::TryStreamExt;
    use rstest::rstest;

    use super::LeafStep::{ListElement, MapKey, MapValue, StructChild};
    use super::*;

    fn path(column: usize, steps: &[LeafStep]) -> LeafPath {
        LeafPath {
            column,
            steps: steps.to_vec(),
        }
    }

    fn dictionary() -> DataType {
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8))
    }

    fn utf8(name: &str) -> Field {
        Field::new(name, DataType::Utf8, true)
    }

    fn large_utf8(name: &str) -> Field {
        Field::new(name, DataType::LargeUtf8, true)
    }

    fn int64(name: &str) -> Field {
        Field::new(name, DataType::Int64, true)
    }

    fn struct_of(name: &str, children: Vec<Field>) -> Field {
        Field::new_struct(name, children, true)
    }

    fn list_of(name: &str, element: Field) -> Field {
        Field::new_list(name, element, true)
    }

    fn map_of(name: &str, key: Field, value: Field) -> Field {
        Field::new_map(name, "entries", key, value, false, true)
    }

    fn number_key() -> Field {
        Field::new("key", DataType::Int64, false)
    }

    fn kept_metadata() -> HashMap<String, String> {
        HashMap::from([("comment".to_string(), "kept".to_string())])
    }

    /// A shredded VARIANT. Its string `typed_value` must keep its type.
    fn variant(name: &str) -> Field {
        struct_of(
            name,
            vec![
                Field::new("metadata", DataType::LargeBinary, false),
                Field::new("value", DataType::LargeBinary, true),
                utf8("typed_value"),
            ],
        )
        .with_metadata(HashMap::from([(
            EXTENSION_TYPE_NAME_KEY.to_string(),
            "arrow.parquet.variant".to_string(),
        )]))
    }

    /// A `Utf8` leaf below `depth` levels of single-child structs.
    fn utf8_at_depth(depth: usize) -> Field {
        (0..depth).fold(utf8("leaf"), |child, _| struct_of("s", vec![child]))
    }

    /// Non-string leaves, and fields with strings inside that the search does not enter.
    fn fields_without_candidates() -> Vec<Field> {
        let element = Arc::new(utf8("item"));
        let union_fields = UnionFields::try_new([0], [utf8("a")]).unwrap();
        let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
        vec![
            int64("n"),
            Field::new("binary", DataType::Binary, true),
            Field::new("view", DataType::Utf8View, true),
            Field::new_dictionary("dictionary", DataType::Int32, DataType::Utf8, true),
            list_of(
                "dictionaries",
                Field::new_dictionary("item", DataType::Int32, DataType::Utf8, true),
            ),
            Field::new(
                "fixed_size_list",
                DataType::FixedSizeList(Arc::clone(&element), 2),
                true,
            ),
            Field::new("list_view", DataType::ListView(Arc::clone(&element)), true),
            Field::new(
                "large_list_view",
                DataType::LargeListView(Arc::clone(&element)),
                true,
            ),
            Field::new(
                "union",
                DataType::Union(union_fields, UnionMode::Sparse),
                true,
            ),
            Field::new(
                "run_end_encoded",
                DataType::RunEndEncoded(run_ends, Arc::new(utf8("values"))),
                true,
            ),
            variant("variant"),
        ]
    }

    #[rstest]
    #[case::empty_schema(vec![], vec![])]
    #[case::flat_strings(
        vec![utf8("a"), int64("n"), large_utf8("b")],
        vec![path(0, &[]), path(2, &[])]
    )]
    #[case::struct_children(
        vec![struct_of("s", vec![int64("n"), utf8("a"), large_utf8("b")])],
        vec![path(0, &[StructChild(1)]), path(0, &[StructChild(2)])]
    )]
    #[case::struct_in_struct(
        vec![struct_of("s", vec![struct_of("inner", vec![utf8("a")]), utf8("b")])],
        vec![path(0, &[StructChild(0), StructChild(0)]), path(0, &[StructChild(1)])]
    )]
    #[case::list(vec![list_of("l", utf8("item"))], vec![path(0, &[ListElement])])]
    #[case::large_list(
        vec![Field::new_large_list("l", large_utf8("item"), true)],
        vec![path(0, &[ListElement])]
    )]
    #[case::map_keys_and_values(
        vec![map_of("m", Field::new("key", DataType::Utf8, false), large_utf8("value"))],
        vec![path(0, &[MapKey]), path(0, &[MapValue])]
    )]
    #[case::map_with_a_number_key(
        vec![map_of("m", number_key(), utf8("value"))],
        vec![path(0, &[MapValue])]
    )]
    #[case::list_of_struct(
        vec![list_of("l", struct_of("item", vec![int64("n"), utf8("a")]))],
        vec![path(0, &[ListElement, StructChild(1)])]
    )]
    #[case::columns_in_field_order(
        vec![struct_of("s", vec![utf8("a")]), utf8("b"), list_of("l", utf8("item"))],
        vec![path(0, &[StructChild(0)]), path(1, &[]), path(2, &[ListElement])]
    )]
    #[case::variant_beside_a_string(
        vec![struct_of("s", vec![variant("v"), utf8("a")])],
        vec![path(0, &[StructChild(1)])]
    )]
    #[case::fields_without_candidates(fields_without_candidates(), vec![])]
    fn candidate_leaves_finds_the_string_leaves(
        #[case] fields: Vec<Field>,
        #[case] expected: Vec<LeafPath>,
    ) {
        assert_eq!(candidate_leaves(&Schema::new(fields)), expected);
    }

    #[rstest]
    #[case::struct_leaf_at_the_cap(
        utf8_at_depth(MAX_LEAF_DEPTH),
        Some(vec![StructChild(0); MAX_LEAF_DEPTH])
    )]
    #[case::struct_leaf_below_the_cap(utf8_at_depth(MAX_LEAF_DEPTH + 1), None)]
    // The map entries struct is not a level of its own.
    #[case::map_value_at_the_cap(
        map_of("m", number_key(), utf8_at_depth(MAX_LEAF_DEPTH - 1)),
        Some([vec![MapValue], vec![StructChild(0); MAX_LEAF_DEPTH - 1]].concat())
    )]
    #[case::map_value_below_the_cap(map_of("m", number_key(), utf8_at_depth(MAX_LEAF_DEPTH)), None)]
    fn candidate_leaves_stops_at_the_depth_cap(
        #[case] field: Field,
        #[case] steps: Option<Vec<LeafStep>>,
    ) {
        let expected: Vec<LeafPath> = steps
            .into_iter()
            .map(|steps| LeafPath { column: 0, steps })
            .collect();
        assert_eq!(candidate_leaves(&Schema::new(vec![field])), expected);
    }

    /// A schema whose leaves `name`, `tags.element`, `attributes.key` and `s.a` have the given
    /// types. Its other leaves, `attributes.value` and `s.b`, are strings that no test plans.
    fn schema_with_leaf_types(name: DataType, tag: DataType, key: DataType, a: DataType) -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", name, false).with_metadata(kept_metadata()),
            list_of(
                "tags",
                Field::new("element", tag, false).with_metadata(kept_metadata()),
            ),
            Field::new_map(
                "attributes",
                "entries",
                Field::new("key", key, false),
                large_utf8("value"),
                true,
                true,
            ),
            struct_of("s", vec![Field::new("a", a, false), utf8("b")])
                .with_metadata(kept_metadata()),
        ])
        .with_metadata(HashMap::from([("origin".to_string(), "test".to_string())]))
    }

    #[test]
    fn wire_schema_retypes_only_the_planned_leaves() {
        let schema = schema_with_leaf_types(
            DataType::Utf8,
            DataType::Utf8,
            DataType::Utf8,
            DataType::LargeUtf8,
        );
        let planned = [
            path(1, &[]),
            path(2, &[ListElement]),
            path(3, &[MapKey]),
            path(4, &[StructChild(0)]),
        ];

        let expected =
            schema_with_leaf_types(dictionary(), dictionary(), dictionary(), dictionary());
        assert_eq!(*wire_schema(&schema, &planned).unwrap(), expected);
        assert_eq!(*wire_schema(&schema, &[]).unwrap(), schema);
        let twice = [path(1, &[]), path(1, &[])];
        assert_eq!(
            wire_schema(&schema, &twice).unwrap(),
            wire_schema(&schema, &twice[..1]).unwrap()
        );
    }

    #[rstest]
    #[case::column_out_of_range(path(9, &[]))]
    #[case::number_leaf(path(0, &[]))]
    #[case::struct_itself(path(2, &[]))]
    #[case::step_that_does_not_fit(path(2, &[ListElement]))]
    #[case::struct_child_out_of_range(path(2, &[StructChild(1)]))]
    #[case::step_below_a_string(path(1, &[StructChild(0)]))]
    #[case::variant_typed_value(path(3, &[StructChild(2)]))]
    #[case::caller_built_dictionary(path(4, &[]))]
    #[case::leaf_below_the_depth_cap(path(5, &[StructChild(0); MAX_LEAF_DEPTH + 1]))]
    fn wire_schema_rejects_a_path_that_is_not_a_candidate(#[case] invalid: LeafPath) {
        let schema = Schema::new(vec![
            int64("n"),
            utf8("name"),
            struct_of("s", vec![utf8("a")]),
            variant("v"),
            Field::new_dictionary("d", DataType::Int32, DataType::Utf8, true),
            utf8_at_depth(MAX_LEAF_DEPTH + 1),
        ]);

        let error = wire_schema(&schema, &[path(1, &[]), invalid]).unwrap_err();
        assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
    }

    fn validity(valid: &[bool]) -> NullBufferBuilder {
        let mut nulls = NullBufferBuilder::new(valid.len());
        for &row_is_valid in valid {
            nulls.append(row_is_valid);
        }
        nulls
    }

    fn struct_array(children: Vec<Field>, columns: Vec<ArrayRef>, valid: &[bool]) -> ArrayRef {
        Arc::new(StructArray::try_new(children.into(), columns, validity(valid).finish()).unwrap())
    }

    /// `rows` as a list column whose null rows keep the values that they reference.
    fn list_with_validity(rows: &[&[Option<&str>]], valid: &[bool]) -> ArrayRef {
        let mut builder = ListBuilder::new(StringBuilder::new());
        for row in rows {
            builder.append_value(row.iter().copied());
        }
        let (field, offsets, values, _) = builder.finish().into_parts();
        Arc::new(ListArray::try_new(field, offsets, values, validity(valid).finish()).unwrap())
    }

    fn utf8_column() -> (Field, ArrayRef) {
        let names = StringArray::from(vec![Some("a"), None, Some("b"), Some("a"), Some("c")]);
        (utf8("name"), Arc::new(names))
    }

    fn struct_column() -> (Field, ArrayRef) {
        let children = vec![
            utf8("a").with_metadata(kept_metadata()),
            Field::new("b", DataType::LargeUtf8, false),
            int64("n"),
        ];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("x"),
                Some("under-null"),
                None,
                Some("x"),
                Some("y"),
            ])),
            Arc::new(LargeStringArray::from(vec!["p", "q", "p", "r", "p"])),
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                None,
                Some(5),
            ])),
        ];
        let array = struct_array(children.clone(), columns, &[true, false, true, true, true]);
        (struct_of("s", children), array)
    }

    fn struct_in_struct_column() -> (Field, ArrayRef) {
        let inner_children = vec![large_utf8("x")];
        let inner = struct_array(
            inner_children.clone(),
            vec![Arc::new(LargeStringArray::from(vec![
                Some("p"),
                Some("q"),
                Some("under-null"),
                None,
                Some("p"),
            ]))],
            &[true, true, false, true, true],
        );
        let children = vec![struct_of("inner", inner_children), utf8("y")];
        let y = StringArray::from(vec![
            Some("u"),
            Some("under-null"),
            None,
            Some("u"),
            Some("w"),
        ]);
        let outer = struct_array(
            children.clone(),
            vec![inner, Arc::new(y)],
            &[true, false, true, true, true],
        );
        (struct_of("outer", children), outer)
    }

    fn list_column() -> (Field, ArrayRef) {
        let array = list_with_validity(
            &[
                &[Some("a"), Some("b")],
                &[Some("under-null")],
                &[],
                &[Some("a"), None],
                &[Some("c")],
            ],
            &[true, false, true, true, true],
        );
        (Field::new("l", array.data_type().clone(), true), array)
    }

    fn large_list_column() -> (Field, ArrayRef) {
        let mut builder = LargeListBuilder::new(LargeStringBuilder::new());
        builder.append_value([Some("a"), None]);
        builder.append(true);
        builder.append_null();
        builder.append_value([Some("b"), Some("a")]);
        builder.append_value([Some("c")]);
        let array: ArrayRef = Arc::new(builder.finish());
        (Field::new("ll", array.data_type().clone(), true), array)
    }

    fn map_column() -> (Field, ArrayRef) {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), LargeStringBuilder::new());
        let mut append_row = |entries: &[(&str, Option<&str>)], is_valid: bool| {
            for &(key, value) in entries {
                builder.keys().append_value(key);
                builder.values().append_option(value);
            }
            builder.append(is_valid).unwrap();
        };
        append_row(&[("k1", Some("a")), ("k2", None)], true);
        append_row(&[("k9", Some("under-null"))], false);
        append_row(&[], true);
        append_row(&[("k1", Some("b"))], true);
        append_row(&[("k3", Some("a"))], true);
        let array: ArrayRef = Arc::new(builder.finish());
        (Field::new("m", array.data_type().clone(), true), array)
    }

    fn list_of_struct_column() -> (Field, ArrayRef) {
        let mut builder =
            ListBuilder::new(StructBuilder::from_fields(vec![utf8("a"), int64("n")], 0));
        let rows = [
            Some(vec![Some((Some("x"), 1)), None]),
            None,
            Some(vec![]),
            Some(vec![Some((None, 2))]),
            Some(vec![Some((Some("y"), 3)), Some((Some("x"), 4))]),
        ];
        for row in rows {
            for &element in row.iter().flatten() {
                let structs = builder.values();
                let (a, n) = element.unwrap_or((None, 0));
                structs
                    .field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_option(a);
                structs
                    .field_builder::<Int64Builder>(1)
                    .unwrap()
                    .append_value(n);
                structs.append(element.is_some());
            }
            builder.append(row.is_some());
        }
        let array: ArrayRef = Arc::new(builder.finish());
        (Field::new("ls", array.data_type().clone(), true), array)
    }

    /// The field at `path` in `schema`.
    fn field_at<'a>(schema: &'a Schema, path: &LeafPath) -> &'a Field {
        path.steps
            .iter()
            .fold(schema.field(path.column), |field, step| {
                let child = match (step, field.data_type()) {
                    (StructChild(index), DataType::Struct(children)) => &children[*index],
                    (ListElement, DataType::List(element) | DataType::LargeList(element)) => {
                        element
                    }
                    (MapKey | MapValue, DataType::Map(entries, _)) => match entries.data_type() {
                        DataType::Struct(entry) => &entry[usize::from(*step == MapValue)],
                        other => panic!("map entries of type {other:?}"),
                    },
                    _ => panic!("{step:?} does not fit {field:?}"),
                };
                child.as_ref()
            })
    }

    /// Sends `batches` in one Flight stream with the `planned` leaves as dictionaries, then
    /// checks that one cast per column, as the server does, restores each batch.
    async fn assert_round_trip(batches: &[RecordBatch], planned: &[LeafPath]) {
        let schema = batches[0].schema();
        let wire_schema = wire_schema(&schema, planned).unwrap();
        let wire_batches: Vec<_> = batches
            .iter()
            .map(|batch| Ok(to_wire_batch(batch, &wire_schema).unwrap()))
            .collect();
        let frames = FlightDataEncoderBuilder::new()
            .with_schema(Arc::clone(&wire_schema))
            .with_dictionary_handling(DictionaryHandling::Resend)
            .build(futures::stream::iter(wire_batches));
        let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(frames)
            .try_collect()
            .await
            .unwrap();

        assert_eq!(decoded.len(), batches.len());
        for (decoded, original) in decoded.iter().zip(batches) {
            assert_eq!(decoded.schema(), wire_schema);
            for path in planned {
                let leaf = field_at(decoded.schema_ref(), path);
                assert_eq!(leaf.data_type(), &dictionary(), "{path:?}");
            }
            let columns = decoded
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| arrow_cast::cast(column.as_ref(), field.data_type()))
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let restored = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            assert_eq!(&restored, original);
        }
    }

    #[rstest]
    #[case::utf8_column(utf8_column())]
    #[case::struct_column(struct_column())]
    #[case::struct_in_struct(struct_in_struct_column())]
    #[case::list(list_column())]
    #[case::large_list(large_list_column())]
    #[case::map_keys_and_values(map_column())]
    #[case::list_of_struct(list_of_struct_column())]
    #[tokio::test]
    async fn every_candidate_leaf_round_trips_as_a_dictionary(#[case] column: (Field, ArrayRef)) {
        let (field, array) = column;
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..array.len() as i64));
        let schema = Arc::new(Schema::new(vec![int64("id"), field]));
        let batch = RecordBatch::try_new(schema, vec![ids, array]).unwrap();
        let planned = candidate_leaves(batch.schema_ref());
        assert!(!planned.is_empty());

        // Cut both ends, so that list and map children hold values outside the slice.
        let sliced = batch.slice(1, batch.num_rows() - 2);
        assert_round_trip(&[batch, sliced], &planned).await;
    }

    #[tokio::test]
    async fn unplanned_leaves_round_trip_as_strings() {
        let (fields, columns): (Vec<_>, Vec<_>) = [
            utf8_column(),
            struct_column(),
            struct_in_struct_column(),
            list_column(),
            large_list_column(),
            map_column(),
            list_of_struct_column(),
        ]
        .into_iter()
        .unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        // Every other leaf, so that some nested columns mix planned and unplanned leaves.
        let planned: Vec<_> = candidate_leaves(batch.schema_ref())
            .into_iter()
            .step_by(2)
            .collect();

        assert_round_trip(&[batch], &planned).await;
    }

    #[test]
    fn to_wire_batch_casts_only_the_changed_columns() {
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "name",
                Arc::new(StringArray::from(vec![Some("a"), None, Some("a")])) as ArrayRef,
            ),
            (
                "note",
                Arc::new(StringArray::from(vec!["x", "y", "z"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let wire_schema = wire_schema(batch.schema_ref(), &[path(1, &[])]).unwrap();

        let wire = to_wire_batch(&batch, &wire_schema).unwrap();

        assert_eq!(wire.schema(), wire_schema);
        assert!(Arc::ptr_eq(wire.column(0), batch.column(0)));
        assert!(Arc::ptr_eq(wire.column(2), batch.column(2)));
        let names = wire.column(1).as_dictionary::<Int32Type>();
        assert_eq!(
            names.keys(),
            &Int32Array::from(vec![Some(0), None, Some(0)])
        );
        assert_eq!(
            names.values().as_string::<i64>(),
            &LargeStringArray::from(vec!["a"])
        );
    }

    #[test]
    fn to_wire_batch_keeps_the_row_count_of_a_batch_without_columns() {
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
        let wire_schema = wire_schema(batch.schema_ref(), &[]).unwrap();

        assert_eq!(to_wire_batch(&batch, &wire_schema).unwrap().num_rows(), 3);
    }

    fn slice_bytes(array: &ArrayRef) -> usize {
        array.to_data().get_slice_memory_size().unwrap()
    }

    #[test]
    fn leaf_values_of_a_small_slice_hold_only_the_values_that_it_references() {
        const ROWS: usize = 10_000;
        let mut list = ListBuilder::new(StringBuilder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), LargeStringBuilder::new());
        for row in 0..ROWS {
            for item in 0..3 {
                list.values().append_value(format!("item-{row}-{item}"));
                map.keys().append_value(format!("key-{item}"));
                map.values().append_value(format!("value-{row}-{item}"));
            }
            list.append(true);
            map.append(true).unwrap();
        }
        let batch = RecordBatch::try_from_iter([
            ("list", Arc::new(list.finish()) as ArrayRef),
            ("map", Arc::new(map.finish()) as ArrayRef),
        ])
        .unwrap();
        let rows = 5_000..5_010;
        let sample = batch.slice(rows.start, rows.len());
        let expected = |text: fn(usize, usize) -> String| {
            rows.clone()
                .flat_map(move |row| (0..3).map(move |item| text(row, item)))
                .collect::<Vec<_>>()
        };
        let map_column = batch.column(1).as_map();
        let cases = [
            (
                path(0, &[ListElement]),
                StringArray::from(expected(|row, item| format!("item-{row}-{item}"))).to_data(),
                batch.column(0).as_list::<i32>().values(),
            ),
            (
                path(1, &[MapKey]),
                StringArray::from(expected(|_, item| format!("key-{item}"))).to_data(),
                map_column.keys(),
            ),
            (
                path(1, &[MapValue]),
                LargeStringArray::from(expected(|row, item| format!("value-{row}-{item}")))
                    .to_data(),
                map_column.values(),
            ),
        ];

        for (leaf, expected, whole_child) in cases {
            let values = leaf_values(&sample, &leaf).unwrap();
            assert_eq!(values.to_data(), expected, "{leaf:?}");
            assert!(
                slice_bytes(&values) * 100 < slice_bytes(whole_child),
                "{leaf:?}: {} bytes in the sample, {} in the whole child",
                slice_bytes(&values),
                slice_bytes(whole_child)
            );
        }
    }

    #[test]
    fn leaf_values_keep_values_under_null_parent_rows() {
        let structs = struct_array(
            vec![utf8("a")],
            vec![Arc::new(StringArray::from(vec!["x", "under-null", "y"]))],
            &[true, false, true],
        );
        let list = list_with_validity(
            &[&[Some("a"), Some("b")], &[Some("under-null")], &[Some("c")]],
            &[true, false, true],
        );
        let batch = RecordBatch::try_from_iter([("s", structs), ("l", list)]).unwrap();

        assert_eq!(
            leaf_values(&batch, &path(0, &[StructChild(0)]))
                .unwrap()
                .to_data(),
            StringArray::from(vec!["x", "under-null", "y"]).to_data()
        );
        assert_eq!(
            leaf_values(&batch, &path(1, &[ListElement]))
                .unwrap()
                .to_data(),
            StringArray::from(vec!["a", "b", "under-null", "c"]).to_data()
        );
    }

    #[test]
    fn leaf_values_follow_a_nested_path_on_a_slice() {
        let (outer_field, outer) = struct_in_struct_column();
        let (list_field, list) = list_of_struct_column();
        let schema = Arc::new(Schema::new(vec![outer_field, list_field]));
        let batch = RecordBatch::try_new(schema, vec![outer, list]).unwrap();
        // In rows 3 and 4, `inner.x` is null and "p", and the lists hold three structs.
        let sample = batch.slice(3, 2);

        assert_eq!(
            leaf_values(&sample, &path(0, &[StructChild(0), StructChild(0)]))
                .unwrap()
                .to_data(),
            LargeStringArray::from(vec![None, Some("p")]).to_data()
        );
        assert_eq!(
            leaf_values(&sample, &path(1, &[ListElement, StructChild(0)]))
                .unwrap()
                .to_data(),
            StringArray::from(vec![None, Some("y"), Some("x")]).to_data()
        );
    }

    #[rstest]
    #[case::column_out_of_range(path(9, &[]))]
    #[case::number_leaf(path(0, &[]))]
    #[case::struct_itself(path(1, &[]))]
    #[case::step_that_does_not_fit(path(1, &[ListElement]))]
    #[case::struct_child_out_of_range(path(1, &[StructChild(1)]))]
    #[case::step_below_a_string(path(1, &[StructChild(0), MapKey]))]
    fn leaf_values_rejects_a_path_that_does_not_reach_a_string_leaf(#[case] invalid: LeafPath) {
        let batch = RecordBatch::try_from_iter([
            ("n", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "s",
                struct_array(
                    vec![utf8("a")],
                    vec![Arc::new(StringArray::from(vec!["x"]))],
                    &[true],
                ),
            ),
        ])
        .unwrap();

        let error = leaf_values(&batch, &invalid).unwrap_err();
        assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
    }
}
