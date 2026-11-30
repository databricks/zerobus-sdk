//! String leaves of an Arrow schema, and the wire schema that sends some of them as
//! dictionaries.
//!
//! A string leaf is a `Utf8` or `LargeUtf8` field that a top-level column reaches through
//! struct children, list elements, and map keys or values. A nested leaf has no column of its
//! own, so the dictionary planner names each leaf that it samples or sends as a dictionary by
//! its [`LeafPath`].
//!
//! Fields with an Arrow extension type, such as VARIANT or `arrow.json`, have no candidate
//! leaves: the extension type fixes their storage type, so a dictionary would break it.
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
use arrow_array::{
    make_array, Array, ArrayRef, GenericListArray, MapArray, OffsetSizeTrait, RecordBatch,
    RecordBatchOptions, StructArray,
};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef};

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
/// The search does not enter fields with an Arrow extension type, such as VARIANT or
/// `arrow.json`, whose storage type the extension type fixes, dictionaries that the caller
/// built, or nested types other than struct, list, large list and map. Leaves deeper than
/// [`MAX_LEAF_DEPTH`] are not candidates.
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
    if field.extension_type_name().is_some() {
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
        // The entries struct is not a level of its own, so its extension type is checked here.
        DataType::Map(entries, _) if entries.extension_type_name().is_none() => {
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
/// null parent row stay, because the IPC writer sends them too. The result shares the buffers
/// of `batch`, so measure it with `to_data().get_slice_memory_size()`, not
/// `get_array_memory_size()`, and do not keep it after the sample unless you copy it.
///
/// `path` must reach a string leaf, but this does not check that the leaf is one of the
/// [`candidate_leaves`].
pub(crate) fn leaf_values(batch: &RecordBatch, path: &LeafPath) -> Result<ArrayRef, ArrowError> {
    let mut values = batch.columns().get(path.column).map(Arc::clone);
    for step in &path.steps {
        values = values.and_then(|values| child_values(&values, *step));
    }
    match values {
        Some(values) if matches!(values.data_type(), DataType::Utf8 | DataType::LargeUtf8) => {
            Ok(values)
        }
        _ => Err(not_a_string_leaf(path)),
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

fn not_a_string_leaf(path: &LeafPath) -> ArrowError {
    ArrowError::InvalidArgumentError(format!("{path:?} does not reach a string leaf"))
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

/// Converts `batch` to `wire_schema`. Each column first gets the exact type of its field in the
/// schema of `batch`. Then each column whose type changed is rebuilt down to its planned
/// leaves, which are cast, and the other columns are shared as they are. Each list and map on
/// the way to a planned leaf keeps only the child values that its rows reference, so the
/// dictionary of a leaf holds the distinct non-null values of [`leaf_values`].
///
/// `batch` must have the schema that [`wire_schema`] built `wire_schema` from. The encoder
/// sends each dictionary as one Flight message and does not split it, so the caller keeps each
/// batch small enough that each dictionary stays below the Flight message limit.
pub(crate) fn to_wire_batch(
    batch: &RecordBatch,
    wire_schema: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .zip(batch.schema_ref().fields())
        .zip(wire_schema.fields())
        .map(|((column, field), wire_field)| {
            let column = with_schema_type(column, field.data_type())?;
            to_wire_array(&column, wire_field.data_type())
        })
        .collect::<Result<Vec<_>, _>>()?;
    // A batch without columns cannot get its row count from them.
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(wire_schema), columns, &options)
}

/// `column` with `schema_type`, the type of its field in the schema of its batch: the same
/// buffers, nulls, offsets and children, with the field names, nullability and metadata of
/// `schema_type`.
///
/// The type of `column` can differ from `schema_type` in nested field names and metadata, in
/// the order of union fields, and in nested fields that are non-nullable in `column` and
/// nullable in `schema_type`. `RecordBatchOptions::with_match_field_names(false)` and
/// `RecordBatch::with_schema` build such batches. Arrow IPC sends the children of a column by
/// position under the names of the schema, so each child keeps its position here too, and a
/// union child its type id. Any other difference is an error.
fn with_schema_type(column: &ArrayRef, schema_type: &DataType) -> Result<ArrayRef, ArrowError> {
    if column.data_type() == schema_type {
        return Ok(Arc::clone(column));
    }
    if !fits_schema_type(column.data_type(), schema_type) {
        return Err(ArrowError::InvalidArgumentError(format!(
            "a column of type {} cannot have the type {schema_type} of its field",
            column.data_type()
        )));
    }
    relabeled(column, schema_type)
}

/// Whether a column of type `column_type` can take `schema_type`, as [`with_schema_type`]
/// describes. Union children pair up by type id, other children by position.
fn fits_schema_type(column_type: &DataType, schema_type: &DataType) -> bool {
    let fits = |column: &Field, schema: &Field| {
        (schema.is_nullable() || !column.is_nullable())
            && fits_schema_type(column.data_type(), schema.data_type())
    };
    match (column_type, schema_type) {
        (DataType::List(column), DataType::List(schema))
        | (DataType::LargeList(column), DataType::LargeList(schema))
        | (DataType::ListView(column), DataType::ListView(schema))
        | (DataType::LargeListView(column), DataType::LargeListView(schema)) => {
            fits(column, schema)
        }
        (DataType::FixedSizeList(column, size), DataType::FixedSizeList(schema, schema_size)) => {
            size == schema_size && fits(column, schema)
        }
        (DataType::Map(column, sorted), DataType::Map(schema, schema_sorted)) => {
            sorted == schema_sorted && fits(column, schema)
        }
        (DataType::Struct(column), DataType::Struct(schema)) => {
            column.len() == schema.len() && column.iter().zip(schema).all(|(c, s)| fits(c, s))
        }
        (DataType::Union(column, mode), DataType::Union(schema, schema_mode)) => {
            mode == schema_mode
                && column.len() == schema.len()
                && column
                    .iter()
                    .all(|(type_id, c)| schema.iter().any(|(id, s)| id == type_id && fits(c, s)))
        }
        (DataType::Dictionary(key, values), DataType::Dictionary(schema_key, schema_values)) => {
            key == schema_key && fits_schema_type(values, schema_values)
        }
        (
            DataType::RunEndEncoded(run_ends, values),
            DataType::RunEndEncoded(schema_run_ends, schema_values),
        ) => fits(run_ends, schema_run_ends) && fits(values, schema_values),
        _ => column_type == schema_type,
    }
}

/// `array` with the type `target`, which differs from the type of `array` only in field names,
/// metadata, union field order, and nested fields that only `target` makes nullable.
fn relabeled(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data();
    let children = child_types(array.data_type(), target)
        .into_iter()
        .map(|(index, child_type)| {
            let child = make_array(data.child_data()[index].clone());
            relabeled(&child, child_type).map(|child| child.to_data())
        })
        .collect::<Result<_, _>>()?;
    // `build` validates this level only; each child that changed was validated when it was
    // built.
    let data = data
        .into_builder()
        .data_type(target.clone())
        .child_data(children)
        .build()?;
    Ok(make_array(data))
}

/// For each child of `target`, in order: the index of the child of an array of type
/// `array_type` that holds its values, and its type. The two types differ only in field names,
/// metadata, union field order, and nested fields that only `target` makes nullable.
fn child_types<'a>(array_type: &DataType, target: &'a DataType) -> Vec<(usize, &'a DataType)> {
    match (array_type, target) {
        // The union fields of the two types can be in other orders, so a child goes by type id.
        (DataType::Union(array_fields, _), DataType::Union(fields, _)) => fields
            .iter()
            .filter_map(|(type_id, field)| {
                let index = array_fields.iter().position(|(id, _)| id == type_id)?;
                Some((index, field.data_type()))
            })
            .collect(),
        (_, DataType::Struct(fields)) => fields
            .iter()
            .map(|field| field.data_type())
            .enumerate()
            .collect(),
        (
            _,
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _),
        ) => vec![(0, field.data_type())],
        (_, DataType::Dictionary(_, values)) => vec![(0, values.as_ref())],
        (_, DataType::RunEndEncoded(run_ends, values)) => {
            vec![(0, run_ends.data_type()), (1, values.data_type())]
        }
        _ => Vec::new(),
    }
}

/// `array`, which has the type of its field in the schema of its batch, converted to
/// `wire_type` one level at a time, with children by position. Only the planned leaves are
/// cast, because a cast of a struct matches its children by name. A level is on the way to a
/// planned leaf when its type differs from `wire_type`.
///
/// Each list and map on the way keeps only the child values that its rows reference, with
/// offsets from 0. A slice of a list or map keeps its whole child, and so does a cast, but the
/// IPC writer sends a dictionary whole: without the cut, it would hold values that no row of
/// the batch references. Values under null rows stay, because the IPC writer sends them for a
/// plain list or map too.
fn to_wire_array(array: &ArrayRef, wire_type: &DataType) -> Result<ArrayRef, ArrowError> {
    let converted: ArrayRef = match (array.data_type(), wire_type) {
        _ if array.data_type() == wire_type => Arc::clone(array),
        (DataType::Struct(_), DataType::Struct(wire_children)) => {
            let structs = array.as_struct();
            let columns = structs
                .columns()
                .iter()
                .zip(wire_children)
                .map(|(column, wire_child)| to_wire_array(column, wire_child.data_type()))
                .collect::<Result<_, _>>()?;
            Arc::new(StructArray::try_new_with_length(
                wire_children.clone(),
                columns,
                structs.nulls().cloned(),
                structs.len(),
            )?)
        }
        (DataType::List(_), DataType::List(wire_element)) => {
            Arc::new(list_to_wire(array.as_list::<i32>(), wire_element)?)
        }
        (DataType::LargeList(_), DataType::LargeList(wire_element)) => {
            Arc::new(list_to_wire(array.as_list::<i64>(), wire_element)?)
        }
        (DataType::Map(_, _), DataType::Map(wire_entries, sorted)) => {
            let map = array.as_map();
            let offsets = map.offsets();
            let start = offsets.first() as usize;
            let entries: ArrayRef =
                Arc::new(map.entries().slice(start, offsets.last() as usize - start));
            let entries = to_wire_array(&entries, wire_entries.data_type())?;
            Arc::new(MapArray::try_new(
                Arc::clone(wire_entries),
                offsets.clone().subtract(offsets.first()),
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        // A planned leaf.
        (from, to) if !from.is_nested() && !to.is_nested() => {
            // A value that the wire type cannot hold is an error, not a null.
            let cast_options = arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            };
            arrow_cast::cast_with_options(array.as_ref(), wire_type, &cast_options)?
        }
        (from, to) => {
            return Err(ArrowError::InvalidArgumentError(format!(
                "cannot convert {from} to {to}: only planned leaves change type on the wire"
            )))
        }
    };
    Ok(converted)
}

/// [`to_wire_array`] for a list or a large list.
fn list_to_wire<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    wire_element: &FieldRef,
) -> Result<GenericListArray<O>, ArrowError> {
    let offsets = list.offsets();
    let start = offsets.first().as_usize();
    let values = list
        .values()
        .slice(start, offsets.last().as_usize() - start);
    GenericListArray::try_new(
        Arc::clone(wire_element),
        offsets.clone().subtract(offsets.first()),
        to_wire_array(&values, wire_element.data_type())?,
        list.nulls().cloned(),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::builder::{
        Int64Builder, LargeListBuilder, LargeStringBuilder, ListBuilder, MapBuilder,
        NullBufferBuilder, OffsetBufferBuilder, StringBuilder, StructBuilder,
    };
    use arrow_array::types::Int32Type;
    use arrow_array::{
        DictionaryArray, FixedSizeListArray, Int32Array, Int64Array, Int8Array, LargeStringArray,
        ListArray, ListViewArray, RunArray, StringArray, StructArray, UnionArray,
    };
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::encode::{
        DictionaryHandling, FlightDataEncoderBuilder, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES,
    };
    use arrow_flight::FlightData;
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

    /// `field` with the Arrow extension type `name`.
    fn with_extension(field: Field, name: &str) -> Field {
        field.with_metadata(HashMap::from([(
            EXTENSION_TYPE_NAME_KEY.to_string(),
            name.to_string(),
        )]))
    }

    /// A `Map<Utf8, Utf8>` whose entries field has an Arrow extension type.
    fn map_with_extension_entries(name: &str) -> Field {
        let entry = vec![Field::new("key", DataType::Utf8, false), utf8("value")];
        let entries = with_extension(
            Field::new_struct("entries", entry, false),
            "example.entries",
        );
        Field::new(name, DataType::Map(Arc::new(entries), false), true)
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
    #[case::json_string(vec![with_extension(utf8("j"), "arrow.json")], vec![])]
    #[case::extension_struct_beside_a_string(
        vec![with_extension(struct_of("s", vec![utf8("a")]), "example.struct"), utf8("b")],
        vec![path(1, &[])]
    )]
    #[case::map_with_extension_entries(
        vec![map_with_extension_entries("m"), utf8("b")],
        vec![path(1, &[])]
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
    #[case::json_string(path(6, &[]))]
    fn wire_schema_rejects_a_path_that_is_not_a_candidate(#[case] invalid: LeafPath) {
        let schema = Schema::new(vec![
            int64("n"),
            utf8("name"),
            struct_of("s", vec![utf8("a")]),
            variant("v"),
            Field::new_dictionary("d", DataType::Int32, DataType::Utf8, true),
            utf8_at_depth(MAX_LEAF_DEPTH + 1),
            with_extension(utf8("j"), "arrow.json"),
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

    fn offsets(lengths: &[usize]) -> OffsetBufferBuilder<i32> {
        let mut offsets = OffsetBufferBuilder::new(lengths.len());
        for &length in lengths {
            offsets.push_length(length);
        }
        offsets
    }

    /// A list column whose rows hold `lengths` values of `child` in turn, null where `valid`
    /// is false. Values of `child` after the last row stay in it.
    fn list_over(child: ArrayRef, lengths: &[usize], valid: &[bool]) -> ArrayRef {
        let field = Arc::new(Field::new("item", child.data_type().clone(), true));
        let nulls = validity(valid).finish();
        Arc::new(ListArray::try_new(field, offsets(lengths).finish(), child, nulls).unwrap())
    }

    /// A map column whose rows hold `lengths` entries of `keys` and `values` in turn, null
    /// where `valid` is false.
    fn map_over(keys: ArrayRef, values: ArrayRef, lengths: &[usize], valid: &[bool]) -> ArrayRef {
        let entry = vec![
            Field::new("key", keys.data_type().clone(), false),
            Field::new("value", values.data_type().clone(), true),
        ];
        let entries = StructArray::try_new(entry.clone().into(), vec![keys, values], None).unwrap();
        let field = Arc::new(Field::new_struct("entries", entry, false));
        let nulls = validity(valid).finish();
        let map = MapArray::try_new(field, offsets(lengths).finish(), entries, nulls, false);
        Arc::new(map.unwrap())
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

    /// [`list_column`] with two more values in the child after the last row.
    fn list_with_values_after_its_last_row() -> (Field, ArrayRef) {
        let child = StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("under-null"),
            Some("a"),
            None,
            Some("c"),
            Some("after"),
            Some("after-too"),
        ]);
        let valid = [true, false, true, true, true];
        let array = list_over(Arc::new(child), &[2, 1, 0, 2, 1], &valid);
        (Field::new("l", array.data_type().clone(), true), array)
    }

    /// [`list_column`] in a struct that is null in row 3, whose list has values.
    fn struct_of_list_column() -> (Field, ArrayRef) {
        let (field, list) = list_column();
        let valid = [true, true, true, false, true];
        let array = struct_array(vec![field.clone()], vec![list], &valid);
        (struct_of("sl", vec![field]), array)
    }

    /// The lists of [`list_column`] in a list that is null in row 1, which holds two of them.
    fn list_of_list_column() -> (Field, ArrayRef) {
        let (_, lists) = list_column();
        let array = list_over(lists, &[1, 2, 0, 1, 1], &[true, false, true, true, true]);
        (Field::new("ll", array.data_type().clone(), true), array)
    }

    /// A `Map<Utf8, Utf8>` that is null in row 1, which has an entry.
    fn string_map() -> ArrayRef {
        let keys = StringArray::from(vec!["k1", "k2", "k9", "k1", "k3"]);
        let values = StringArray::from(vec![
            Some("a"),
            None,
            Some("under-null"),
            Some("b"),
            Some("a"),
        ]);
        let valid = [true, false, true, true, true];
        map_over(Arc::new(keys), Arc::new(values), &[2, 1, 0, 1, 1], &valid)
    }

    /// [`string_map`] in a struct that is null in row 3, whose map has an entry.
    fn struct_of_map_column() -> (Field, ArrayRef) {
        let map = string_map();
        let field = Field::new("m", map.data_type().clone(), true);
        let valid = [true, true, true, false, true];
        let array = struct_array(vec![field.clone()], vec![map], &valid);
        (struct_of("sm", vec![field]), array)
    }

    /// The maps of [`string_map`] in a list that is null in row 1, which holds two of them.
    fn list_of_map_column() -> (Field, ArrayRef) {
        let array = list_over(
            string_map(),
            &[1, 2, 0, 1, 1],
            &[true, false, true, true, true],
        );
        (Field::new("lm", array.data_type().clone(), true), array)
    }

    /// A `Map<Utf8, Struct<Utf8>>` that is null in row 1, which has an entry, and whose struct
    /// value in row 3 is null but has a value.
    fn map_of_struct_column() -> (Field, ArrayRef) {
        let keys = StringArray::from(vec!["k1", "k2", "k9", "k1", "k3"]);
        let a = StringArray::from(vec![
            Some("x"),
            None,
            Some("under-null"),
            Some("under-null-struct"),
            Some("y"),
        ]);
        let values = struct_array(
            vec![utf8("a")],
            vec![Arc::new(a)],
            &[true, true, true, false, true],
        );
        let valid = [true, false, true, true, true];
        let array = map_over(Arc::new(keys), values, &[2, 1, 0, 1, 1], &valid);
        (Field::new("ms", array.data_type().clone(), true), array)
    }

    /// [`string_map`], whose type says that the keys of each row are sorted, as they are.
    fn sorted_map_column() -> (Field, ArrayRef) {
        let (entries, offsets, entry_values, nulls, _) = string_map().as_map().clone().into_parts();
        let map = MapArray::try_new(entries, offsets, entry_values, nulls, true).unwrap();
        let array: ArrayRef = Arc::new(map);
        (Field::new("sorted", array.data_type().clone(), true), array)
    }

    /// The lists of [`list_column`] as the values of a map that is null in row 1, which has an
    /// entry.
    fn map_of_list_column() -> (Field, ArrayRef) {
        let keys = StringArray::from(vec!["k1", "k2", "k9", "k1", "k3"]);
        let (_, lists) = list_column();
        let valid = [true, false, true, true, true];
        let array = map_over(Arc::new(keys), lists, &[2, 1, 0, 1, 1], &valid);
        (Field::new("ml", array.data_type().clone(), true), array)
    }

    /// A `Map<Struct<k: Utf8>, Utf8>` that is null in row 1, which has an entry.
    fn map_with_struct_key_column() -> (Field, ArrayRef) {
        let k = StringArray::from(vec![Some("k1"), None, Some("k9"), Some("k1"), Some("k3")]);
        let keys = struct_array(vec![utf8("k")], vec![Arc::new(k)], &[true; 5]);
        let values = StringArray::from(vec![
            Some("a"),
            None,
            Some("under-null"),
            Some("b"),
            Some("a"),
        ]);
        let valid = [true, false, true, true, true];
        let array = map_over(keys, Arc::new(values), &[2, 1, 0, 1, 1], &valid);
        (Field::new("mk", array.data_type().clone(), true), array)
    }

    /// A struct whose two children have the same name and different values.
    fn struct_with_duplicate_names_column() -> (Field, ArrayRef) {
        let children = vec![utf8("a"), utf8("a")];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("first"),
                Some("under-null"),
                None,
                Some("first"),
                Some("x"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("second"),
                None,
                Some("y"),
                Some("second"),
                Some("second"),
            ])),
        ];
        let array = struct_array(children.clone(), columns, &[true, false, true, true, true]);
        (struct_of("twins", children), array)
    }

    /// A struct whose string child is null in every row, and whose list and map values are
    /// all null.
    fn all_null_leaves_column() -> (Field, ArrayRef) {
        let strings: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>; 5]));
        let valid = [true, false, true, true, true];
        let list = list_with_validity(&[&[None, None], &[None], &[], &[None], &[None]], &valid);
        let keys = StringArray::from(vec!["k1", "k2", "k9", "k1", "k3"]);
        let values = StringArray::from(vec![None::<&str>; 5]);
        let map = map_over(Arc::new(keys), Arc::new(values), &[2, 1, 0, 1, 1], &valid);
        let children = vec![
            utf8("a"),
            Field::new("l", list.data_type().clone(), true),
            Field::new("m", map.data_type().clone(), true),
        ];
        let array = struct_array(children.clone(), vec![strings, list, map], &[true; 5]);
        (struct_of("nulls", children), array)
    }

    /// A struct whose list and map are empty in every row, and null in row 1.
    fn all_empty_lists_and_maps_column() -> (Field, ArrayRef) {
        let none = || -> ArrayRef { Arc::new(StringArray::from(Vec::<&str>::new())) };
        let valid = [true, false, true, true, true];
        let list = list_over(none(), &[0; 5], &valid);
        let map = map_over(none(), none(), &[0; 5], &valid);
        let children = vec![
            Field::new("l", list.data_type().clone(), true),
            Field::new("m", map.data_type().clone(), true),
        ];
        let array = struct_array(children.clone(), vec![list, map], &[true; 5]);
        (struct_of("empty", children), array)
    }

    /// A struct that is null in row 1, whose non-nullable children are null only in that row.
    fn non_nullable_children_under_null_rows_column() -> (Field, ArrayRef) {
        let valid = [true, false, true, true, true];
        let x = Field::new("x", DataType::Utf8, false);
        let x_values = StringArray::from(vec![Some("p"), None, Some("q"), Some("p"), Some("r")]);
        let inner = struct_array(vec![x.clone()], vec![Arc::new(x_values)], &valid);
        let children = vec![
            Field::new("a", DataType::Utf8, false),
            Field::new_struct("inner", vec![x], false),
        ];
        let a = StringArray::from(vec![Some("u"), None, Some("w"), Some("u"), Some("v")]);
        let array = struct_array(children.clone(), vec![Arc::new(a), inner], &valid);
        (struct_of("s", children), array)
    }

    /// A column whose array has other nested field names, metadata or union field order than
    /// its field: the field, the array, and the same values with the type of the field.
    fn renamed_column(
        name: &str,
        array: ArrayRef,
        expected: ArrayRef,
    ) -> (Field, ArrayRef, ArrayRef) {
        (
            Field::new(name, expected.data_type().clone(), true),
            array,
            expected,
        )
    }

    /// `Struct<a: Utf8, b: Utf8>`, whose array names its children `b` and `a`: a cast that
    /// matches children by name swaps their values.
    fn swapped_struct_children() -> (Field, ArrayRef, ArrayRef) {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("left"),
                Some("under-null"),
                None,
                Some("left"),
                Some("l"),
            ])),
            Arc::new(StringArray::from(vec!["right", "r", "right", "r", "right"])),
        ];
        let valid = [true, false, true, true, true];
        let array = struct_array(vec![utf8("b"), utf8("a")], columns.clone(), &valid);
        let expected = struct_array(vec![utf8("a"), utf8("b")], columns, &valid);
        renamed_column("s", array, expected)
    }

    /// `Struct<a: Utf8, b: Int64>`, whose array names its children `b` and `a`.
    fn swapped_struct_children_of_two_types() -> (Field, ArrayRef, ArrayRef) {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("x"),
                None,
                Some("y"),
                Some("x"),
                Some("z"),
            ])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
        ];
        let array = struct_array(vec![utf8("b"), int64("a")], columns.clone(), &[true; 5]);
        let expected = struct_array(vec![utf8("a"), int64("b")], columns, &[true; 5]);
        renamed_column("s", array, expected)
    }

    /// [`list_column`], whose element is named `element` in the schema and `item` in the array.
    fn list_element_name() -> (Field, ArrayRef, ArrayRef) {
        let (_, array) = list_column();
        let (_, offsets, values, nulls) = array.as_list::<i32>().clone().into_parts();
        let element = Arc::new(utf8("element"));
        let expected = ListArray::try_new(element, offsets, values, nulls).unwrap();
        renamed_column("l", array, Arc::new(expected))
    }

    /// [`string_map`], whose entries are named `entries`, `key` and `value` in the schema, and
    /// `kv`, `k` and `v` in the array.
    fn map_entry_names() -> (Field, ArrayRef, ArrayRef) {
        let expected = string_map();
        let (_, offsets, entries, nulls, sorted) = expected.as_map().clone().into_parts();
        let (_, columns, entry_nulls) = entries.into_parts();
        let entry = Fields::from(vec![Field::new("k", DataType::Utf8, false), utf8("v")]);
        let entries = StructArray::try_new(entry.clone(), columns, entry_nulls).unwrap();
        let field = Arc::new(Field::new_struct("kv", entry, false));
        let array = MapArray::try_new(field, offsets, entries, nulls, sorted).unwrap();
        renamed_column("m", Arc::new(array), expected)
    }

    /// The structs of [`swapped_struct_children`] in a list that is null in row 1, which holds
    /// one of them.
    fn list_of_swapped_structs() -> (Field, ArrayRef, ArrayRef) {
        let (_, structs, expected_structs) = swapped_struct_children();
        let lengths = [2, 1, 0, 1, 1];
        let valid = [true, false, true, true, true];
        let array = list_over(structs, &lengths, &valid);
        renamed_column("ls", array, list_over(expected_structs, &lengths, &valid))
    }

    /// [`struct_column`], whose array has no field metadata.
    fn struct_child_metadata() -> (Field, ArrayRef, ArrayRef) {
        let (_, expected) = struct_column();
        let (fields, columns, nulls) = expected.as_struct().clone().into_parts();
        let fields: Fields = fields
            .iter()
            .map(|field| field.as_ref().clone().with_metadata(HashMap::new()))
            .collect();
        let array = StructArray::try_new(fields, columns, nulls).unwrap();
        renamed_column("s", Arc::new(array), expected)
    }

    /// A sparse union whose array lists its type ids in the other order, under other names.
    fn union_with_reordered_type_ids() -> (Field, ArrayRef, ArrayRef) {
        let type_ids = Int8Array::from(vec![0, 1, 1, 0, 0]).values().clone();
        let strings: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            None,
            None,
            Some("b"),
            None,
        ]));
        let numbers: ArrayRef =
            Arc::new(Int64Array::from(vec![None, Some(1), Some(2), None, None]));
        let array_fields = UnionFields::try_new([1, 0], [int64("number"), utf8("string")]).unwrap();
        let children = vec![Arc::clone(&numbers), Arc::clone(&strings)];
        let array = UnionArray::try_new(array_fields, type_ids.clone(), None, children).unwrap();
        let fields = UnionFields::try_new([0, 1], [utf8("s"), int64("n")]).unwrap();
        let expected = UnionArray::try_new(fields, type_ids, None, vec![strings, numbers]).unwrap();
        renamed_column("u", Arc::new(array), Arc::new(expected))
    }

    /// A list view whose element is named `element` in the schema and `item` in the array, and
    /// whose views overlap and are out of order.
    fn list_view_with_other_names() -> (Field, ArrayRef, ArrayRef) {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
        let offsets = Int32Array::from(vec![2, 0, 1, 3, 0]).values().clone();
        let sizes = Int32Array::from(vec![2, 3, 0, 1, 1]).values().clone();
        let nulls = validity(&[true, true, false, true, true]).finish();
        let list_view = |element: Field| -> ArrayRef {
            let element = Arc::new(element);
            let (offsets, sizes, values) = (offsets.clone(), sizes.clone(), Arc::clone(&values));
            Arc::new(
                ListViewArray::try_new(element, offsets, sizes, values, nulls.clone()).unwrap(),
            )
        };
        renamed_column("lv", list_view(utf8("item")), list_view(utf8("element")))
    }

    /// A run-end encoded column whose struct values have the child `a` in the schema and `x`
    /// in the array.
    fn run_end_encoded_with_other_names() -> (Field, ArrayRef, ArrayRef) {
        let run_ends = Int32Array::from(vec![2, 3, 5]);
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("p"), None, Some("q")]));
        let runs = |child: &str| -> ArrayRef {
            let values = struct_array(vec![utf8(child)], vec![Arc::clone(&strings)], &[true; 3]);
            Arc::new(RunArray::<Int32Type>::try_new(&run_ends, values.as_ref()).unwrap())
        };
        renamed_column("ree", runs("x"), runs("a"))
    }

    /// A fixed-size list of two whose element is named `element` in the schema and `item` in
    /// the array.
    fn fixed_size_list_with_other_names() -> (Field, ArrayRef, ArrayRef) {
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            None,
            Some("b"),
            Some("c"),
            Some("under-null"),
            Some("a"),
            None,
            None,
            Some("d"),
            Some("e"),
        ]));
        let nulls = validity(&[true, true, false, true, true]).finish();
        let list = |element: Field| -> ArrayRef {
            let element = Arc::new(element);
            let values = Arc::clone(&values);
            Arc::new(FixedSizeListArray::try_new(element, 2, values, nulls.clone()).unwrap())
        };
        renamed_column("fsl", list(utf8("item")), list(utf8("element")))
    }

    /// A dictionary whose struct values have the child `a` in the schema and `x` in the array.
    fn dictionary_with_other_names() -> (Field, ArrayRef, ArrayRef) {
        let keys = Int32Array::from(vec![Some(1), Some(0), None, Some(1), Some(1)]);
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["p", "q"]));
        let dictionary = |child: &str| -> ArrayRef {
            let values = struct_array(vec![utf8(child)], vec![Arc::clone(&strings)], &[true; 2]);
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys.clone(), values).unwrap())
        };
        renamed_column("d", dictionary("x"), dictionary("a"))
    }

    /// A list whose element is non-nullable in the array and nullable in the schema, and whose
    /// row 1 is null and has a value.
    fn list_with_non_nullable_element() -> (DataType, ArrayRef, ArrayRef) {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "under-null", "a", "c"]));
        let list = |nullable: bool| -> ArrayRef {
            let element = Arc::new(Field::new("item", DataType::Utf8, nullable));
            let offsets = offsets(&[2, 1, 0, 1, 1]).finish();
            let nulls = validity(&[true, false, true, true, true]).finish();
            Arc::new(ListArray::try_new(element, offsets, Arc::clone(&values), nulls).unwrap())
        };
        let array = list(false);
        (array.data_type().clone(), array, list(true))
    }

    /// A struct whose child is non-nullable in the array and nullable in the schema, and null
    /// only in row 1, where the struct is null.
    fn struct_with_non_nullable_child() -> (DataType, ArrayRef, ArrayRef) {
        let a: ArrayRef = Arc::new(StringArray::from(vec![
            Some("x"),
            None,
            Some("y"),
            Some("x"),
            Some("z"),
        ]));
        let structs = |nullable: bool| {
            let child = Field::new("a", DataType::Utf8, nullable);
            let valid = [true, false, true, true, true];
            struct_array(vec![child], vec![Arc::clone(&a)], &valid)
        };
        let array = structs(false);
        (array.data_type().clone(), array, structs(true))
    }

    /// A map whose value is non-nullable in the array and nullable in the schema, and whose
    /// row 1 is null and has an entry.
    fn map_with_non_nullable_value() -> (DataType, ArrayRef, ArrayRef) {
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["k1", "k2", "k9", "k1", "k3"]));
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "under-null", "b", "a"]));
        let map = |nullable: bool| -> ArrayRef {
            let entry = Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, nullable),
            ]);
            let columns = vec![Arc::clone(&keys), Arc::clone(&values)];
            let entries = StructArray::try_new(entry.clone(), columns, None).unwrap();
            let field = Arc::new(Field::new_struct("entries", entry, false));
            let offsets = offsets(&[2, 1, 0, 1, 1]).finish();
            let nulls = validity(&[true, false, true, true, true]).finish();
            Arc::new(MapArray::try_new(field, offsets, entries, nulls, false).unwrap())
        };
        let array = map(false);
        (array.data_type().clone(), array, map(true))
    }

    /// A dictionary whose struct values have a child that is non-nullable in the array and
    /// nullable in the schema.
    fn dictionary_with_non_nullable_value_child() -> (DataType, ArrayRef, ArrayRef) {
        let keys = Int32Array::from(vec![Some(1), Some(0), None, Some(1), Some(1)]);
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["p", "q"]));
        let dictionary = |nullable: bool| -> ArrayRef {
            let child = Field::new("a", DataType::Utf8, nullable);
            let values = struct_array(vec![child], vec![Arc::clone(&strings)], &[true; 2]);
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys.clone(), values).unwrap())
        };
        let array = dictionary(false);
        (array.data_type().clone(), array, dictionary(true))
    }

    /// A list of structs whose array names its element `item` and its struct children `b` and
    /// `a`, and whose element and first child are non-nullable. The schema names them
    /// `element`, `a` and `b`, and makes the element and the first child nullable.
    fn list_of_non_nullable_structs_with_other_names() -> (DataType, ArrayRef, ArrayRef) {
        let first: ArrayRef = Arc::new(StringArray::from(vec![
            "left",
            "l",
            "under-null",
            "left",
            "x",
        ]));
        let second: ArrayRef = Arc::new(StringArray::from(vec![
            Some("right"),
            None,
            Some("r"),
            Some("right"),
            None,
        ]));
        let list = |[element, a, b]: [&str; 3], nullable: bool| -> ArrayRef {
            let children = vec![Field::new(a, DataType::Utf8, nullable), utf8(b)];
            let columns = vec![Arc::clone(&first), Arc::clone(&second)];
            let structs = struct_array(children, columns, &[true; 5]);
            let element = Field::new(element, structs.data_type().clone(), nullable);
            let offsets = offsets(&[2, 1, 0, 1, 1]).finish();
            let nulls = validity(&[true, false, true, true, true]).finish();
            Arc::new(ListArray::try_new(Arc::new(element), offsets, structs, nulls).unwrap())
        };
        let array = list(["item", "b", "a"], false);
        let narrow = list(["element", "a", "b"], false).data_type().clone();
        (narrow, array, list(["element", "a", "b"], true))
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

    /// The whole array at `path` in `batch`, also the list and map child values that no row
    /// references.
    fn array_at(batch: &RecordBatch, path: &LeafPath) -> ArrayRef {
        let column = Arc::clone(batch.column(path.column));
        path.steps.iter().fold(column, |array, step| {
            let child = match step {
                StructChild(index) => array.as_struct().column(*index),
                ListElement => match array.as_list_opt::<i32>() {
                    Some(list) => list.values(),
                    None => array.as_list::<i64>().values(),
                },
                MapKey => array.as_map().keys(),
                MapValue => array.as_map().values(),
            };
            Arc::clone(child)
        })
    }

    /// Checks that in `wire`, which [`to_wire_batch`] converted from `original`, the dictionary
    /// of each `planned` leaf has one key per value that the rows of `original` reference, and
    /// only the distinct non-null values among them.
    fn assert_dictionaries_hold_only_referenced_values(
        original: &RecordBatch,
        wire: &RecordBatch,
        planned: &[LeafPath],
    ) {
        for path in planned {
            let referenced = leaf_values(original, path).unwrap();
            let referenced = arrow_cast::cast(&referenced, &DataType::LargeUtf8).unwrap();
            let mut expected: Vec<_> = referenced
                .as_string::<i64>()
                .iter()
                .filter(Option::is_some)
                .collect();
            expected.sort_unstable();
            expected.dedup();

            let leaf = array_at(wire, path);
            let dictionary = leaf.as_dictionary::<Int32Type>();
            let mut values: Vec<_> = dictionary.values().as_string::<i64>().iter().collect();
            values.sort_unstable();

            assert_eq!(dictionary.len(), referenced.len(), "{path:?}");
            assert_eq!(values, expected, "{path:?}");
        }
    }

    /// The messages of one Flight stream of `batches`, which sends a dictionary when it changes
    /// and splits a batch into record batch messages of about `max_flight_data_size` bytes.
    async fn flight_messages(
        schema: &SchemaRef,
        batches: Vec<RecordBatch>,
        max_flight_data_size: usize,
    ) -> Vec<FlightData> {
        FlightDataEncoderBuilder::new()
            .with_schema(Arc::clone(schema))
            .with_dictionary_handling(DictionaryHandling::Resend)
            .with_max_flight_data_size(max_flight_data_size)
            .build(futures::stream::iter(batches.into_iter().map(Ok)))
            .try_collect()
            .await
            .unwrap()
    }

    /// The batches that the Flight stream of `messages` holds, one per record batch message.
    async fn decode(messages: Vec<FlightData>) -> Vec<RecordBatch> {
        let messages = futures::stream::iter(messages.into_iter().map(Ok));
        FlightRecordBatchStream::new_from_flight_data(messages)
            .try_collect()
            .await
            .unwrap()
    }

    /// `batches` after a Flight stream that sends them as they are: Arrow IPC sends the
    /// children of each column by position, under the names of the schema.
    async fn plain_round_trip(batches: &[RecordBatch]) -> Vec<RecordBatch> {
        let schema = batches[0].schema();
        let batches = batches.to_vec();
        decode(flight_messages(&schema, batches, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES).await).await
    }

    /// Sends `batches` in one Flight stream with the `planned` leaves as dictionaries, then
    /// checks that one cast per column, as the server does, restores each batch. Before it
    /// sends them, it checks that each dictionary holds only the values that its batch
    /// references.
    async fn assert_round_trip(batches: &[RecordBatch], planned: &[LeafPath]) {
        assert_round_trip_to(batches, planned, batches, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES).await;
    }

    /// [`assert_round_trip`] in record batch messages of about `max_flight_data_size` bytes,
    /// which checks that the restored rows are the rows of `expected`, one batch for each of
    /// `batches`, in order. It returns the Flight messages.
    ///
    /// The encoder can split a batch into several messages, and sends none for a batch
    /// without rows, but a message does not hold rows of two batches.
    async fn assert_round_trip_to(
        batches: &[RecordBatch],
        planned: &[LeafPath],
        expected: &[RecordBatch],
        max_flight_data_size: usize,
    ) -> Vec<FlightData> {
        assert_eq!(batches.len(), expected.len());
        let schema = batches[0].schema();
        let wire_schema = wire_schema(&schema, planned).unwrap();
        let wire_batches: Vec<_> = batches
            .iter()
            .map(|batch| to_wire_batch(batch, &wire_schema).unwrap())
            .collect();
        for (wire, original) in wire_batches.iter().zip(batches) {
            assert_dictionaries_hold_only_referenced_values(original, wire, planned);
        }
        let messages = flight_messages(&wire_schema, wire_batches, max_flight_data_size).await;
        let decoded = decode(messages.clone()).await;

        let mut parts = decoded.iter();
        for expected in expected {
            let mut row = 0;
            while row < expected.num_rows() {
                let part = parts.next().expect("a message for each row");
                let rows_left = expected.num_rows() - row;
                assert!(
                    part.num_rows() <= rows_left,
                    "a message holds rows of two batches"
                );
                assert_eq!(part.schema(), wire_schema);
                for path in planned {
                    let leaf = field_at(part.schema_ref(), path);
                    assert_eq!(leaf.data_type(), &dictionary(), "{path:?}");
                }
                let columns = part
                    .columns()
                    .iter()
                    .zip(schema.fields())
                    .map(|(column, field)| arrow_cast::cast(column.as_ref(), field.data_type()))
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                let restored = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
                assert_eq!(restored, expected.slice(row, part.num_rows()));
                row += part.num_rows();
            }
        }
        assert_eq!(parts.next(), None);
        messages
    }

    #[rstest]
    #[case::utf8_column(utf8_column())]
    #[case::struct_column(struct_column())]
    #[case::struct_in_struct(struct_in_struct_column())]
    #[case::list(list_column())]
    #[case::large_list(large_list_column())]
    #[case::map_keys_and_values(map_column())]
    #[case::list_of_struct(list_of_struct_column())]
    #[case::list_with_values_after_its_last_row(list_with_values_after_its_last_row())]
    #[case::struct_of_list(struct_of_list_column())]
    #[case::list_of_list(list_of_list_column())]
    #[case::struct_of_map(struct_of_map_column())]
    #[case::list_of_map(list_of_map_column())]
    #[case::map_of_struct(map_of_struct_column())]
    #[case::sorted_map(sorted_map_column())]
    #[case::map_of_list(map_of_list_column())]
    #[case::map_with_struct_key(map_with_struct_key_column())]
    #[case::struct_with_duplicate_names(struct_with_duplicate_names_column())]
    #[case::all_null_leaves(all_null_leaves_column())]
    #[case::all_empty_lists_and_maps(all_empty_lists_and_maps_column())]
    #[case::non_nullable_children_under_null_rows(non_nullable_children_under_null_rows_column())]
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
            struct_with_duplicate_names_column(),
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

    #[rstest]
    #[case::swapped_struct_children(swapped_struct_children())]
    #[case::swapped_struct_children_of_two_types(swapped_struct_children_of_two_types())]
    #[case::list_element_name(list_element_name())]
    #[case::map_entry_names(map_entry_names())]
    #[case::list_of_swapped_structs(list_of_swapped_structs())]
    #[case::struct_child_metadata(struct_child_metadata())]
    #[tokio::test]
    async fn leaves_under_other_nested_names_round_trip_by_position(
        #[case] column: (Field, ArrayRef, ArrayRef),
    ) {
        let (field, array, expected) = column;
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..array.len() as i64));
        let schema = Arc::new(Schema::new(vec![int64("id"), field]));
        let options = RecordBatchOptions::new().with_match_field_names(false);
        let columns = vec![Arc::clone(&ids), array];
        let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options);
        let batch = batch.unwrap();
        let expected = RecordBatch::try_new(schema, vec![ids, expected]).unwrap();
        let rows = batch.num_rows() - 2;
        let batches = [batch.clone(), batch.slice(1, rows)];

        let plain = plain_round_trip(&batches).await;
        assert_eq!(plain, [expected.clone(), expected.slice(1, rows)]);
        let leaves = candidate_leaves(batch.schema_ref());
        // Every leaf, and the first leaf alone.
        for planned in [&leaves[..], &leaves[..1]] {
            assert_round_trip_to(&batches, planned, &plain, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES)
                .await;
        }
    }

    /// Each case is the type of the field of a column before `RecordBatch::with_schema`, the
    /// array, and the same values with the type of the field after it.
    #[rstest]
    #[case::list_element(list_with_non_nullable_element())]
    #[case::struct_child(struct_with_non_nullable_child())]
    #[case::map_value(map_with_non_nullable_value())]
    #[case::dictionary_values(dictionary_with_non_nullable_value_child())]
    #[case::with_other_names(list_of_non_nullable_structs_with_other_names())]
    #[tokio::test]
    async fn leaves_under_fields_that_the_schema_makes_nullable_round_trip(
        #[case] column: (DataType, ArrayRef, ArrayRef),
    ) {
        let (data_type, array, expected) = column;
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..array.len() as i64));
        let schema_with = |data_type: &DataType| {
            let fields = vec![int64("id"), Field::new("c", data_type.clone(), true)];
            Arc::new(Schema::new(fields))
        };
        let options = RecordBatchOptions::new().with_match_field_names(false);
        let columns = vec![Arc::clone(&ids), array];
        let batch = RecordBatch::try_new_with_options(schema_with(&data_type), columns, &options);
        // `with_schema` accepts a schema with nullable nested fields, but keeps the columns.
        let schema = schema_with(expected.data_type());
        let batch = batch.unwrap().with_schema(Arc::clone(&schema)).unwrap();
        let expected = RecordBatch::try_new(schema, vec![ids, expected]).unwrap();
        let rows = batch.num_rows() - 2;
        let batches = [batch.clone(), batch.slice(1, rows)];

        let plain = plain_round_trip(&batches).await;
        assert_eq!(plain, [expected.clone(), expected.slice(1, rows)]);
        let leaves = candidate_leaves(batch.schema_ref());
        // Every leaf, and none.
        for planned in [&leaves[..], &[]] {
            assert_round_trip_to(&batches, planned, &plain, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES)
                .await;
        }
    }

    #[tokio::test]
    async fn batches_without_rows_round_trip() {
        let (fields, columns): (Vec<_>, Vec<_>) = [
            utf8_column(),
            struct_column(),
            list_column(),
            map_column(),
            list_of_map_column(),
        ]
        .into_iter()
        .unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let planned = candidate_leaves(batch.schema_ref());
        let empty = RecordBatch::new_empty(batch.schema());

        assert_round_trip(&[batch.slice(2, 0), empty, batch], &planned).await;
    }

    #[tokio::test]
    async fn a_batch_in_several_messages_sends_each_dictionary_once() {
        const ROWS: usize = 200;
        // The slice below leaves out the first and the last 3 rows, whose values are their own.
        let text = |prefix: &str, row: usize, distinct: usize| {
            if (3..ROWS - 3).contains(&row) {
                format!("{prefix}-{}", row % distinct)
            } else {
                format!("outside-{row}")
            }
        };
        let mut names = StringBuilder::new();
        let mut tags = ListBuilder::new(StringBuilder::new());
        let mut attributes = MapBuilder::new(None, StringBuilder::new(), LargeStringBuilder::new());
        for row in 0..ROWS {
            names.append_option((row % 5 != 0).then(|| text("name", row, 7)));
            tags.values().append_value(text("tag", row, 3));
            tags.values().append_null();
            tags.append(row % 4 != 1);
            attributes.keys().append_value(text("key", row, 2));
            attributes
                .values()
                .append_option((row % 3 != 0).then(|| text("value", row, 11)));
            attributes.append(true).unwrap();
        }
        let batch = RecordBatch::try_from_iter([
            ("name", Arc::new(names.finish()) as ArrayRef),
            ("tags", Arc::new(tags.finish()) as ArrayRef),
            ("attributes", Arc::new(attributes.finish()) as ArrayRef),
        ])
        .unwrap()
        .slice(3, ROWS - 6);
        let planned = candidate_leaves(batch.schema_ref());

        let batches = [batch.clone()];
        let messages = assert_round_trip_to(&batches, &planned, &batches, 1024).await;

        let headers: Vec<_> = messages
            .iter()
            .map(|message| arrow_ipc::root_as_message(&message.data_header).unwrap())
            .collect();
        let parts = headers
            .iter()
            .filter(|header| header.header_as_record_batch().is_some())
            .count();
        assert!(parts > 1, "{parts} record batch messages");
        // One message per leaf, with the dictionary of the whole batch, not one per part.
        let wire_schema = wire_schema(batch.schema_ref(), &planned).unwrap();
        let wire = to_wire_batch(&batch, &wire_schema).unwrap();
        let dictionaries: Vec<ArrayRef> = planned
            .iter()
            .map(|path| Arc::clone(array_at(&wire, path).as_dictionary::<Int32Type>().values()))
            .collect();
        let mut sent: Vec<usize> = headers
            .iter()
            .filter_map(|header| header.header_as_dictionary_batch())
            .map(|dictionary| usize::try_from(dictionary.data().unwrap().length()).unwrap())
            .collect();
        let mut lengths: Vec<usize> = dictionaries.iter().map(|values| values.len()).collect();
        sent.sort_unstable();
        lengths.sort_unstable();
        assert_eq!(sent, lengths);
        for part in decode(messages).await {
            for (path, values) in planned.iter().zip(&dictionaries) {
                let leaf = array_at(&part, path);
                assert_eq!(
                    leaf.as_dictionary::<Int32Type>().values(),
                    values,
                    "{path:?}"
                );
            }
        }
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

    #[rstest]
    #[case::swapped_struct_children(swapped_struct_children())]
    #[case::swapped_struct_children_of_two_types(swapped_struct_children_of_two_types())]
    #[case::list_element_name(list_element_name())]
    #[case::map_entry_names(map_entry_names())]
    #[case::list_of_swapped_structs(list_of_swapped_structs())]
    #[case::struct_child_metadata(struct_child_metadata())]
    #[case::union_with_reordered_type_ids(union_with_reordered_type_ids())]
    #[case::list_view(list_view_with_other_names())]
    #[case::run_end_encoded(run_end_encoded_with_other_names())]
    #[case::fixed_size_list(fixed_size_list_with_other_names())]
    #[case::dictionary(dictionary_with_other_names())]
    fn to_wire_batch_gives_an_unplanned_column_the_type_of_its_field(
        #[case] column: (Field, ArrayRef, ArrayRef),
    ) {
        let (field, array, expected) = column;
        let (name_field, names) = utf8_column();
        let schema = Arc::new(Schema::new(vec![name_field, field]));
        let options = RecordBatchOptions::new().with_match_field_names(false);
        let batch = RecordBatch::try_new_with_options(schema, vec![names, array], &options);
        let batch = batch.unwrap();
        let wire_schema = wire_schema(batch.schema_ref(), &[path(0, &[])]).unwrap();

        let wire = to_wire_batch(&batch, &wire_schema).unwrap();
        assert_eq!(wire.column(1), &expected);
        let wire = to_wire_batch(&batch.slice(1, 3), &wire_schema).unwrap();
        assert_eq!(wire.column(1), &expected.slice(1, 3));
    }

    #[rstest]
    #[case::nested_type(
        struct_array(vec![utf8("a")], vec![Arc::new(StringArray::from(vec!["x"]))], &[true]),
        DataType::Struct(vec![large_utf8("a")].into())
    )]
    #[case::nullability(
        struct_array(vec![utf8("a")], vec![Arc::new(StringArray::from(vec!["x"]))], &[true]),
        DataType::Struct(vec![Field::new("a", DataType::Utf8, false)].into())
    )]
    #[case::layout(
        list_with_validity(&[&[Some("x")]], &[true]),
        DataType::LargeList(Arc::new(utf8("item")))
    )]
    #[case::child_count(
        struct_array(vec![utf8("a")], vec![Arc::new(StringArray::from(vec!["x"]))], &[true]),
        DataType::Struct(vec![utf8("a"), utf8("b")].into())
    )]
    #[case::sortedness(string_map(), sorted_map_column().0.data_type().clone())]
    #[case::dictionary_keys(
        Arc::new(DictionaryArray::<Int32Type>::from_iter(["x"])),
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
    )]
    fn with_schema_type_rejects_more_than_other_names(
        #[case] array: ArrayRef,
        #[case] schema_type: DataType,
    ) {
        let error = with_schema_type(&array, &schema_type).unwrap_err();
        assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
    }

    #[test]
    fn dictionaries_of_a_slice_hold_only_the_values_that_it_references() {
        let (fields, columns): (Vec<_>, Vec<_>) =
            [list_column(), large_list_column(), map_column()]
                .into_iter()
                .unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let wire_schema =
            wire_schema(batch.schema_ref(), &candidate_leaves(batch.schema_ref())).unwrap();

        // Rows 0 and 4 hold values that rows 1 to 3 do not, such as "b" and "c" in the list.
        let wire = to_wire_batch(&batch.slice(1, 3), &wire_schema).unwrap();

        let cases = [
            (
                path(0, &[ListElement]),
                vec![Some(0), Some(1), None],
                vec!["under-null", "a"],
            ),
            (
                path(1, &[ListElement]),
                vec![Some(0), Some(1)],
                vec!["b", "a"],
            ),
            (path(2, &[MapKey]), vec![Some(0), Some(1)], vec!["k9", "k1"]),
            (
                path(2, &[MapValue]),
                vec![Some(0), Some(1)],
                vec!["under-null", "b"],
            ),
        ];
        for (leaf, keys, values) in cases {
            let column = array_at(&wire, &leaf);
            let dictionary = column.as_dictionary::<Int32Type>();
            assert_eq!(dictionary.keys(), &Int32Array::from(keys), "{leaf:?}");
            assert_eq!(
                dictionary.values().as_string::<i64>(),
                &LargeStringArray::from(values),
                "{leaf:?}"
            );
        }
    }

    #[test]
    fn to_wire_batch_rejects_a_value_that_the_wire_type_cannot_hold() {
        let schema = Schema::new(vec![Field::new("n", DataType::Int32, true), utf8("name")]);
        let wire_schema = wire_schema(&schema, &[path(1, &[])]).unwrap();
        // This batch breaks the contract of `to_wire_batch`: `n` is Int64, not the Int32 of
        // `schema`. The cast still guards it: Int32 cannot hold the value, which is an error,
        // not a null.
        let batch = RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int64Array::from(vec![5_000_000_000])) as ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
        ])
        .unwrap();

        let error = to_wire_batch(&batch, &wire_schema).unwrap_err();
        assert!(matches!(error, ArrowError::CastError(_)));
    }

    #[test]
    fn to_wire_batch_rejects_a_list_where_the_wire_schema_has_a_large_list() {
        let schema = Schema::new(vec![Field::new_large_list("l", utf8("item"), true)]);
        // This batch breaks the contract of `to_wire_batch`: `l` is a list, not the large list
        // of `schema`.
        let list = list_with_validity(&[&[Some("a")]], &[true]);
        let batch = RecordBatch::try_from_iter([("l", list)]).unwrap();

        for planned in [vec![path(0, &[ListElement])], vec![]] {
            let wire_schema = wire_schema(&schema, &planned).unwrap();
            let error = to_wire_batch(&batch, &wire_schema).unwrap_err();
            assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
        }
    }

    fn slice_bytes(array: &ArrayRef) -> usize {
        array.to_data().get_slice_memory_size().unwrap()
    }

    #[test]
    fn leaf_values_of_a_small_slice_hold_only_the_values_that_it_references() {
        const ROWS: usize = 10_000;
        let mut list = ListBuilder::new(StringBuilder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), LargeStringBuilder::new());
        let mut large_list = LargeListBuilder::new(LargeStringBuilder::new());
        for row in 0..ROWS {
            for item in 0..3 {
                list.values().append_value(format!("item-{row}-{item}"));
                map.keys().append_value(format!("key-{item}"));
                map.values().append_value(format!("value-{row}-{item}"));
                large_list
                    .values()
                    .append_value(format!("item-{row}-{item}"));
            }
            list.append(true);
            map.append(true).unwrap();
            large_list.append(true);
        }
        let batch = RecordBatch::try_from_iter([
            ("list", Arc::new(list.finish()) as ArrayRef),
            ("map", Arc::new(map.finish()) as ArrayRef),
            ("large_list", Arc::new(large_list.finish()) as ArrayRef),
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
            (
                path(2, &[ListElement]),
                LargeStringArray::from(expected(|row, item| format!("item-{row}-{item}")))
                    .to_data(),
                batch.column(2).as_list::<i64>().values(),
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
