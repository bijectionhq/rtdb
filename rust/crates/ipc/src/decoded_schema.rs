#[path = "decoded_schema_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decoded_schema_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rebase_step;

use std::{borrow::Cow, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, make_array};
use arrow_buffer::{ArrowNativeType, Buffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, FieldRef, Fields, Schema, SchemaRef, UnionFields, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{run_end_within, runs_of_rows};
use rtdb_storage_encoding::column_type::{ColumnKind, EndWidth};
use rtdb_value::error::Result;

use super::{
    buffer_of, buffers::row_offsets, child_of, invalid, slice_rules::moved_offset, type_children::child_types,
};
use rebase_step::{Rebase, rebase_rule};

pub const MAX_DEPTH: usize = 128;

#[derive(Clone, Copy)]
enum FieldPosition { TopLevel, Child, MapEntries, MapKey }

pub fn adapt(schema: &SchemaRef) -> Result<SchemaRef> {
    adapt_schema(schema, false)
}

fn adapt_schema(schema: &SchemaRef, omit_empty_timezone: bool) -> Result<SchemaRef> {
    let fields = schema.fields().iter().map(|field| adapt_field(field, 0, FieldPosition::TopLevel, omit_empty_timezone))
        .collect::<Result<Vec<_>>>()?;
    if fields.iter().zip(schema.fields()).all(|(adapted, field)| Arc::ptr_eq(adapted, field)) { return Ok(Arc::clone(schema)); }
    Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

pub fn adapt_batch(batch: &RecordBatch) -> Result<Option<RecordBatch>> {
    let schema = adapt(batch.schema_ref())?;
    if Arc::ptr_eq(&schema, batch.schema_ref()) { return Ok(None); }
    with_schema(batch, schema).map(Some)
}

/// The rebased offsets are new, unfunded buffers; the caller reaches this through the kernel boundary, which funds them.
#[cfg(test)]
pub fn normalize_native_stream(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = adapt_schema(batch.schema_ref(), true)?;
    let columns = batch.columns().iter().zip(schema.fields()).map(|(column, field)| {
        if native_leaf(column.data_type()) && column.data_type() == field.data_type() {
            return Ok(Arc::clone(column));
        }
        let data = rebase_stream_array(column.to_data())?;
        retype(data, field.data_type()).map(make_array)
    }).collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(invalid)
}

#[cfg(test)]
fn native_leaf(ty: &DataType) -> bool {
    !ty.is_nested() && !matches!(ty, DataType::Dictionary(..) | DataType::RunEndEncoded(..))
}

#[cfg(test)]
pub fn native_stream_ready(batch: &RecordBatch) -> bool {
    batch.schema_ref().fields().iter().all(|field| {
        let ty = field.data_type();
        native_leaf(ty) && !matches!(ty, DataType::Timestamp(_, Some(zone)) if zone.is_empty())
    })
}

/// The batch as a stream carries it: its slices stand alone, and nothing lies in them but their rows. The charges are those of
/// the copies that clear it, and are held until the batch is encoded.
pub fn normalize_stream_slices<'a>(
    batch: &'a RecordBatch, memory: &Arc<MemoryBudget>,
) -> Result<(Cow<'a, RecordBatch>, Vec<Arc<MemoryReservation>>)> {
    let (clear, charges) = rtdb_columnar::rows_only_paid(batch, memory)?;
    let batch = match clear {
        Cow::Borrowed(batch) => rebased_slices(batch)?,
        Cow::Owned(batch) => Cow::Owned(rebased_slices(&batch)?.into_owned()),
    };
    Ok((batch, charges))
}

fn rebased_slices(batch: &RecordBatch) -> Result<Cow<'_, RecordBatch>> {
    let stale = |column: &ArrayRef| needs_stream_rebase(column.data_type(), false, column.is_empty());
    if !batch.columns().iter().any(stale) { return Ok(Cow::Borrowed(batch)); }
    let columns = batch.columns().iter()
        .map(|column| if stale(column) { rebase_stream_array(column.to_data()).map(make_array) } else { Ok(Arc::clone(column)) })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(batch.schema(), columns, &options).map(Cow::Owned).map_err(invalid)
}

fn needs_stream_rebase(data_type: &DataType, in_list: bool, possibly_empty: bool) -> bool {
    match ColumnKind::of(data_type).map_or(Rebase::Never, |kind| rebase_rule(kind, in_list, possibly_empty)) {
        Rebase::Never => false,
        Rebase::Now => true,
        Rebase::Below { in_list, may_be_empty } => child_types(data_type).any(|child| needs_stream_rebase(child, in_list, may_be_empty)),
    }
}

fn rebase_stream_array(data: ArrayData) -> Result<ArrayData> {
    match data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => rebase_list::<i32>(data),
        DataType::LargeList(_) => rebase_list::<i64>(data),
        DataType::Union(_, mode) => {
            let sparse = *mode == UnionMode::Sparse;
            rebase_union(data, sparse)
        }
        _ => rebase_unmoved(data),
    }
}

/// A column without offsets or tags of its own.
fn rebase_unmoved(data: ArrayData) -> Result<ArrayData> {
    match data.data_type() {
        DataType::ListView(_) | DataType::LargeListView(_) if data.is_empty() => {
            let child = rebase_stream_array(child_of(&data, 0)?.slice(0, 0))?;
            data.into_builder().child_data(vec![child]).build().map_err(invalid)
        }
        DataType::FixedSizeList(_, width) => {
            let width = usize::try_from(*width).map_err(invalid)?;
            rebase_fixed_list(data, width)
        }
        _ => rebase_children(data),
    }
}

fn rebase_fixed_list(data: ArrayData, width: usize) -> Result<ArrayData> {
    let start = super::allocation_mul(data.offset(), width)?;
    let length = super::allocation_mul(data.len(), width)?;
    let child = rebase_stream_array(child_of(&data, 0)?.slice(start, length))?;
    data.into_builder().offset(0).child_data(vec![child]).build().map_err(invalid)
}

fn rebase_union(data: ArrayData, sparse: bool) -> Result<ArrayData> {
    let offset = data.offset();
    let rows = data.len();
    let mut buffers = vec![buffer_of(&data, 0)?.slice_with_length(offset, rows)];
    if !sparse {
        let width = size_of::<i32>();
        let start = super::allocation_mul(offset, width)?;
        let length = super::allocation_mul(rows, width)?;
        buffers.push(buffer_of(&data, 1)?.slice_with_length(start, length));
    }
    let children = data.child_data().iter().map(|child| {
        let child = if sparse { child.slice(offset, rows) } else { child.clone() };
        rebase_stream_array(child)
    }).collect::<Result<Vec<_>>>()?;
    data.into_builder().offset(0).buffers(buffers).child_data(children).build().map_err(invalid)
}

fn rebase_children(data: ArrayData) -> Result<ArrayData> {
    if matches!(data.data_type(), DataType::RunEndEncoded(..)) { return rebase_run_ends(data); }
    if data.child_data().is_empty() { return Ok(data); }
    let offset = decoded_schema_step::child_offset(matches!(data.data_type(), DataType::Struct(_)), data.offset());
    let children = data.child_data().iter().map(|child| rebase_stream_array(child.clone()))
        .collect::<Result<Vec<_>>>()?;
    data.into_builder().offset(offset).child_data(children).build().map_err(invalid)
}

fn rebase_run_ends(data: ArrayData) -> Result<ArrayData> {
    match ColumnKind::of(data.data_type()) {
        Some(ColumnKind::RunEnds(EndWidth::Int16)) => rebase_runs::<i16>(data),
        Some(ColumnKind::RunEnds(EndWidth::Int32)) => rebase_runs::<i32>(data),
        Some(ColumnKind::RunEnds(EndWidth::Int64)) => rebase_runs::<i64>(data),
        _ => Err(invalid("Unsupported Arrow run-end width")),
    }
}

fn rebase_list<T: ArrowNativeType>(data: ArrayData) -> Result<ArrayData> {
    if data.is_empty() && buffer_of(&data, 0)?.is_empty() { return list_without_offsets::<T>(data); }
    let (offsets, base, last) = row_offsets::<T>(&data)?;
    let (start, end) = decoded_schema_step::list_window(data.is_empty(), base, last);
    let child = rebase_stream_array(child_of(&data, 0)?.slice(start, moved_offset(end, start, 0).ok_or_else(|| invalid("Arrow offsets fall"))?))?;
    let offsets = list_offsets(&data, offsets, base)?;
    data.into_builder().offset(0).buffers(vec![offsets]).child_data(vec![child]).build().map_err(invalid)
}

/// An empty list may come without any offset, and a stream states the first one.
fn list_without_offsets<T: ArrowNativeType>(data: ArrayData) -> Result<ArrayData> {
    let offsets = stream_offsets::<T>(1, std::iter::once(Some(0)))?;
    let child = rebase_stream_array(child_of(&data, 0)?.slice(0, 0))?;
    data.into_builder().offset(0).buffers(vec![offsets]).child_data(vec![child]).build().map_err(invalid)
}

fn list_offsets<T: ArrowNativeType>(data: &ArrayData, offsets: &[T], base: usize) -> Result<Buffer> {
    if decoded_schema_step::reuse_offsets(base) {
        let start = super::allocation_mul(data.offset(), size_of::<T>())?;
        let length = super::allocation_mul(offsets.len(), size_of::<T>())?;
        Ok(buffer_of(data, 0)?.slice_with_length(start, length))
    } else {
        stream_offsets::<T>(offsets.len(), offsets.iter().map(|offset| moved_offset(offset.as_usize(), base, 0)))
    }
}

fn rebase_runs<T: ArrowNativeType + Ord>(data: ArrayData) -> Result<ArrayData> {
    let [ends, values] = data.child_data() else { return Err(invalid("Arrow run layout lacks its children")); };
    let run_ends = ends.buffer::<T>(0).get(..ends.len()).ok_or_else(|| invalid("Arrow run ends do not cover their slice"))?;
    let start = data.offset();
    let end = super::allocation_add(start, data.len())?;
    let uncovered = || invalid("Arrow run ends do not cover their slice");
    let runs = runs_of_rows(run_ends, start, end, |run_end| run_end.as_usize()).ok_or_else(uncovered)?;
    let count = runs.len();
    let selected = run_ends.get(runs.clone()).ok_or_else(uncovered)?;
    let values = rebase_stream_array(values.slice(runs.start, count))?;
    let ends = if decoded_schema_step::whole_runs(start, count, run_ends.len(), selected.last().map_or(0, |last| last.as_usize()), end)
    {
        ends.clone()
    } else {
        let ends_buffer = stream_offsets::<T>(count, selected.iter().map(|run_end| Some(run_end_within(run_end.as_usize(), start, end))))?;
        ArrayData::builder(ends.data_type().clone()).len(count).add_buffer(ends_buffer).build().map_err(invalid)?
    };
    data.into_builder().offset(0).child_data(vec![ends, values]).build().map_err(invalid)
}

fn stream_offsets<T: ArrowNativeType>(count: usize, offsets: impl Iterator<Item = Option<usize>>) -> Result<Buffer> {
    let mut values = Vec::with_capacity(count);
    for offset in offsets {
        let value = offset.and_then(T::from_usize).ok_or_else(|| invalid("Arrow offsets fall or exceed their width"))?;
        values.push(value);
    }
    Ok(Buffer::from_vec(values))
}

pub fn with_schema(batch: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
    let columns = schema.fields().iter().zip(batch.columns()).map(|(field, array)| {
        if array.data_type() == field.data_type() { return Ok(Arc::clone(array)); }
        retype(array.to_data(), field.data_type()).map(make_array)
    }).collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(invalid)
}

fn retype(data: ArrayData, target: &DataType) -> Result<ArrayData> {
    if data.data_type() == target { return Ok(data); }
    if drops_empty_zone(data.data_type(), target) { return data.into_builder().data_type(target.clone()).build().map_err(invalid); }
    let types = stored_child_types(target)?;
    if !decoded_schema_step::same_arity(data.child_data().len(), types.len()) { return Err(invalid("Arrow decoding schema changed the number of children")); }
    let children = data.child_data().iter().zip(types).map(|(child, target)| retype(child.clone(), target))
        .collect::<Result<Vec<_>>>()?;
    data.into_builder().data_type(target.clone()).child_data(children).build().map_err(invalid)
}

fn drops_empty_zone(from: &DataType, target: &DataType) -> bool {
    matches!((from, target), (DataType::Timestamp(from, Some(zone)), DataType::Timestamp(to, None)) if from == to && zone.is_empty())
}

/// The types below `target`, which must be one whose rows lie in children.
fn stored_child_types(target: &DataType) -> Result<Vec<&DataType>> {
    let types: Vec<_> = child_types(target).collect();
    if types.is_empty() && !matches!(target, DataType::Struct(_) | DataType::Union(..)) {
        return Err(invalid("Arrow decoding schema changed a storage type"));
    }
    Ok(types)
}

fn adapt_field(field: &FieldRef, depth: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<FieldRef> {
    let data_type = adapt_type(field.data_type(), depth, position, omit_empty_timezone)?;
    let nullable = decoded_schema_step::nullable(field.is_nullable(), matches!(position, FieldPosition::Child), dense_union_can_be_null(&data_type));
    if decoded_schema_step::reuse_field(field.is_nullable(), nullable, data_type == *field.data_type()) {
        return Ok(Arc::clone(field));
    }
    Ok(Arc::new(field.as_ref().clone().with_data_type(data_type).with_nullable(nullable)))
}

fn dense_union_can_be_null(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Union(fields, UnionMode::Dense)
        if fields.iter().any(|(_, leg)| decoded_schema_step::nullable_leg(leg.is_nullable(), matches!(leg.data_type(), DataType::Null))))
}

fn adapt_type(data_type: &DataType, depth: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<DataType> {
    let next = decoded_schema_step::next_depth(depth, MAX_DEPTH).ok_or_else(|| invalid("Arrow decoding schema exceeds 128 levels"))?;
    match data_type {
        DataType::Struct(fields) => adapt_struct(fields, next, position, omit_empty_timezone),
        DataType::Union(legs, mode) => adapt_union(legs, *mode, next, omit_empty_timezone),
        _ => adapt_container(data_type, next, position, omit_empty_timezone),
    }
}

fn adapt_struct(fields: &Fields, next: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<DataType> {
    let entries = matches!(position, FieldPosition::MapEntries);
    Ok(DataType::Struct(fields.iter().enumerate().map(|(index, field)| {
        let position = if decoded_schema_step::map_key(entries, index) { FieldPosition::MapKey } else { FieldPosition::Child };
        adapt_field(field, next, position, omit_empty_timezone)
    }).collect::<Result<Vec<_>>>()?.into()))
}

fn adapt_union(legs: &UnionFields, mode: UnionMode, next: usize, omit_empty_timezone: bool) -> Result<DataType> {
    let fields = legs.iter().map(|(_, leg)| adapt_field(leg, next, FieldPosition::Child, omit_empty_timezone)).collect::<Result<Vec<_>>>()?;
    Ok(DataType::Union(UnionFields::try_new(legs.iter().map(|(id, _)| id), fields).map_err(invalid)?, mode))
}

fn adapt_container(data_type: &DataType, next: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<DataType> {
    let child = |field, position| adapt_field(field, next, position, omit_empty_timezone);
    Ok(match data_type {
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(child(field, FieldPosition::Child)?, *size),
        DataType::Map(field, ordered) => DataType::Map(child(field, FieldPosition::MapEntries)?, *ordered),
        DataType::RunEndEncoded(ends, values) => DataType::RunEndEncoded(child(ends, FieldPosition::Child)?, child(values, FieldPosition::Child)?),
        _ => return adapt_list(data_type, next, position, omit_empty_timezone),
    })
}

fn adapt_list(data_type: &DataType, next: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<DataType> {
    let child = |field| adapt_field(field, next, FieldPosition::Child, omit_empty_timezone);
    Ok(match data_type {
        DataType::List(field) => DataType::List(child(field)?),
        DataType::LargeList(field) => DataType::LargeList(child(field)?),
        DataType::ListView(field) => DataType::ListView(child(field)?),
        DataType::LargeListView(field) => DataType::LargeListView(child(field)?),
        _ => return adapt_leaf(data_type, next, position, omit_empty_timezone),
    })
}

fn adapt_leaf(data_type: &DataType, next: usize, position: FieldPosition, omit_empty_timezone: bool) -> Result<DataType> {
    Ok(match data_type {
        DataType::Dictionary(key, value) => DataType::Dictionary(
            key.clone(), Box::new(adapt_type(value, next, position, omit_empty_timezone)?),
        ),
        DataType::Timestamp(unit, Some(zone)) if decoded_schema_step::strip_zone(omit_empty_timezone, zone.len()) => DataType::Timestamp(*unit, None),
        data_type => data_type.clone(),
    })
}
