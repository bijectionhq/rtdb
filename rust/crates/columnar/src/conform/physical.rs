use std::{ops::Range, sync::Arc};
use arrow_array::{Array, ArrayRef, NullArray, PrimitiveArray, RunArray, UnionArray, make_array, types::{Int16Type, Int32Type, Int64Type, RunEndIndexType}};
use arrow_buffer::{ArrowNativeType, Buffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use {rtdb_storage_encoding::logical::LogicalType as L, rtdb_value::error::Result};
use crate::interleave::{Padding, undefined_cells};
use crate::{UnionPlaces, schema::run_width, union_legs::LegMap};
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::signed_kind};
use crate::read_allocation::null_copy_bytes;
use crate::values::pack_runs as pack_run_values;
use crate::{copy_nullable_cells, copy_selected_cells, estimate_copy_cell_bytes, estimate_null_copy_cell_bytes, from_field, leg_name, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod physical_step;

pub(super) fn additional_bytes(data: &ArrayData, source: &Field, target: &Field, event: bool) -> Result<usize> {
    if physical_step::empty_bottom(data.is_empty(), bottom(source)) {
        return super::multiply(target.size(), 8);
    }
    if undefined_union(source, target, event) {
        return null_bytes(data, target, null_copy_bytes(target, Padding::Undefined)?);
    }
    encoded_bytes(data, source, target, event)
}

fn encoded_bytes(data: &ArrayData, source: &Field, target: &Field, event: bool) -> Result<usize> {
    match (run_fields(source), run_fields(target)) {
        (_, Some((ends, values))) => run_bytes(data, source, ends, values, event),
        (Some(_), None) => expanded_bytes(data, source, target),
        (None, None) => nested_bytes(data, source, target, event),
    }
}

fn expanded_bytes(data: &ArrayData, source: &Field, target: &Field) -> Result<usize> {
    let array = make_array(data.clone());
    let initial = super::multiply(target.size(), 8)?;
    (0..data.len()).try_fold(initial, |bytes, row| {
        let source = estimate_copy_cell_bytes(source, array.as_ref(), row)?;
        super::add(bytes, super::add(super::multiply(source, 4)?, super::multiply(target.size(), 2)?)?)
    })
}

fn null_bytes(data: &ArrayData, target: &Field, cell_bytes: usize) -> Result<usize> {
    let cells = super::multiply(super::multiply(cell_bytes, 4)?, data.len())?;
    super::add(super::multiply(target.size(), 8)?, cells)
}

fn run_bytes(data: &ArrayData, source: &Field, ends: &Field, values: &Field, event: bool) -> Result<usize> {
    if let DataType::RunEndEncoded(source_ends, source_values) = source.data_type() {
        let source_child = child_at(data, 1)?;
        if source_ends.data_type() == ends.data_type() {
            return additional_bytes(source_child, source_values, values, event);
        }
        let runs = selected_runs(data)?;
        let end_bytes = super::multiply(runs.len(), size_of::<usize>() + size_of::<i64>())?;
        let child = source_child.slice(runs.start, runs.len());
        return super::add(end_bytes, additional_bytes(&child, source_values, values, event)?);
    }
    let end_bytes = super::multiply(data.len(), 64)?;
    super::add(end_bytes, additional_bytes(data, source, values, event)?)
}

fn union_bytes(data: &ArrayData, source: &Field, targets: &UnionFields, event: bool) -> Result<usize> {
    let tags = super::multiply(data.len(), 64)?;
    let children = match source.data_type() {
        DataType::Union(sources, UnionMode::Dense) => {
            let matches = match_union_legs(sources, targets)?;
            targets.iter().try_fold(0, |bytes, (id, target)| {
                let Some((index, _, source)) = leg_at(&matches, id) else { return Ok(bytes) };
                super::add(bytes, additional_bytes(child_at(data, index)?, source, target, event)?)
            })?
        }
        _ => plain_union_bytes(data, source, targets, event)?,
    };
    super::add(tags, children)
}

fn plain_union_bytes(data: &ArrayData, source: &Field, targets: &UnionFields, event: bool) -> Result<usize> {
    let Some(((_, _, target), inline)) = plain_union_leg(source, targets, data.null_count() > 0)? else {
        return Ok(0);
    };
    let copy = if physical_step::split_validity(true, inline, data.null_count()) {
        let array = make_array(data.clone());
        (0..array.len()).filter(|&row| array.is_valid(row)).try_fold(0, |bytes, row| {
            super::add(bytes, super::multiply(estimate_copy_cell_bytes(source, array.as_ref(), row)?, 4)?)
        })?
    } else { 0 };
    super::add(copy, additional_bytes(data, source, target, event)?)
}

fn nested_bytes(data: &ArrayData, source: &Field, target: &Field, event: bool) -> Result<usize> {
    match (source.data_type(), target.data_type()) {
        (_, DataType::Union(targets, UnionMode::Dense)) => union_bytes(data, source, targets, event),
        (DataType::Null, _) => null_bytes(data, target, estimate_null_copy_cell_bytes(target)?),
        (DataType::Struct(source), DataType::Struct(target)) => struct_bytes(data, source, target, event),
        _ => sequence_bytes(data, source.data_type(), target.data_type(), event),
    }
}

fn sequence_bytes(data: &ArrayData, source: &DataType, target: &DataType, event: bool) -> Result<usize> {
    match (source, target) {
        (DataType::List(source), DataType::List(target)) if source.data_type() != target.data_type() =>
            rebased_list_bytes(data, source, target, event),
        (DataType::List(source), DataType::List(target))
        | (DataType::FixedSizeList(source, _), DataType::FixedSizeList(target, _))
        | (DataType::Map(source, _), DataType::Map(target, _)) => additional_bytes(child_at(data, 0)?, source, target, event),
        _ => Ok(0),
    }
}

fn rebased_list_bytes(data: &ArrayData, source: &Field, target: &Field, event: bool) -> Result<usize> {
    let (child, rebase) = list_child_span(data)?;
    let offsets = rebase.map_or(Ok(0), |(_, offsets)| super::multiply(offsets.len(), size_of::<i32>()))?;
    super::add(offsets, additional_bytes(&child, source, target, event)?)
}

fn struct_bytes(data: &ArrayData, source: &arrow_schema::Fields, target: &arrow_schema::Fields, event: bool) -> Result<usize> {
    target.iter().try_fold(0, |bytes, field| {
        let extra = match source.iter().enumerate().find(|(_, original)| original.name() == field.name()) {
            Some((index, original)) => additional_bytes(child_at(data, index)?, original, field, event)?,
            None => null_bytes(data, field, estimate_null_copy_cell_bytes(field)?)?,
        };
        super::add(bytes, extra)
    })
}

/// The child of `data` that its type declares at `index`.
fn child_at(data: &ArrayData, index: usize) -> Result<&ArrayData> {
    data.child_data().get(index).ok_or_else(incompatible)
}

fn list_child_span(data: &ArrayData) -> Result<(ArrayData, Option<(i32, &[i32])>)> {
    let child = child_at(data, 0)?;
    let offsets = data.buffer::<i32>(0);
    if offsets.is_empty() { return Ok((child.slice(0, 0), None)); }
    let offsets = offsets.get(..=data.len()).ok_or_else(incompatible)?;
    let (Some(&start), Some(&end)) = (offsets.first(), offsets.last()) else { return Err(incompatible()); };
    Ok((child.slice(start as usize, (end - start) as usize), (start != 0).then_some((start, offsets))))
}

pub(super) fn relayout_result(array: &ArrayRef, source: &Field, target: &Field, memory: &Arc<MemoryBudget>) -> Result<(Field, ArrayRef, Arc<MemoryReservation>)> {
    let bound = super::arrow_relayout_bound(array.as_ref(), source, target)?;
    let scratch = std::cell::RefCell::new(memory.reserve(bound)?);
    let reserve = |bytes| {
        let mut scratch = scratch.borrow_mut();
        crate::memory::sole_charge(&mut scratch)?.extend(bytes)
    };
    let (field, array) = relayout_in(Arc::clone(array), source, target, false, Some(&reserve)).map_err(RelayoutError::into_anomaly)?;
    Ok((field, array, scratch.into_inner()))
}

fn collapse_union(array: &ArrayRef, source: &Field, target: &Field, reserve: &dyn Fn(usize) -> Result<()>) -> Result<Option<(ArrayRef, Field)>> {
    let Some((leg, field)) = collapsible_union(source, target) else { return Ok(None) };
    let union = array.as_any().downcast_ref::<UnionArray>().ok_or_else(incompatible)?;
    let values = union.child(leg);
    let child = if let Some(start) = contiguous_union(union, leg) {
        values.slice(start, union.len())
    } else {
        let Some(width) = collapse_width(&field)? else { return Ok(None); };
        reserve(super::multiply(union.len(), super::add(width, 16)?)?)?;
        gather_collapsed(union, leg, values)?
    };
    Ok(Some((child, field.as_ref().clone().with_nullable(true))))
}

fn gather_collapsed(union: &UnionArray, leg: i8, values: &ArrayRef) -> Result<ArrayRef> {
    let cells = (0..union.len())
        .map(|row| crate::parts::union_row(union, row).map(|(id, at)| (id == leg).then_some((0, at))))
        .collect::<Result<Vec<_>>>()?;
    copy_nullable_cells(&[values.as_ref()], &cells)
}

fn collapse_width(field: &Field) -> Result<Option<usize>> {
    let width = match field.data_type() {
        DataType::Boolean => 1,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| incompatible())?,
        DataType::FixedSizeList(item, width) => return collapsed_list_width(item, *width),
        ty => return Ok(ty.primitive_width()),
    };
    Ok(Some(width))
}

fn collapsed_list_width(item: &Field, width: i32) -> Result<Option<usize>> {
    let Some(component) = item.data_type().primitive_width() else { return Ok(None); };
    super::multiply(usize::try_from(width).map_err(|_| incompatible())?, super::add(component, 8)?).map(Some)
}

fn contiguous_union(union: &UnionArray, leg: i8) -> Option<usize> {
    if union.is_empty() { return Some(0); }
    let Ok((_, first)) = crate::parts::union_row(union, 0) else { return None; };
    union_follows(union, leg, first).then_some(first)
}

fn union_follows(union: &UnionArray, leg: i8, first: usize) -> bool {
    (0..union.len()).all(|row| {
        crate::parts::union_row(union, row).is_ok_and(|(id, at)| physical_step::follows_leg(id, leg, first, row, at))
    })
}

fn collapsible_union(source: &Field, target: &Field) -> Option<(i8, Arc<Field>)> {
    let DataType::Union(fields, UnionMode::Dense) = source.data_type() else { return None };
    if matches!(target.data_type(), DataType::Union(..)) { return None; }
    single_value_leg(fields)
}

fn single_value_leg(fields: &UnionFields) -> Option<(i8, Arc<Field>)> {
    let mut data = None;
    for (id, field) in fields.iter() {
        match collapse_candidate(field, data.is_some()) {
            physical_step::CollapseLeg::Skip => continue,
            physical_step::CollapseLeg::Refuse => return None,
            physical_step::CollapseLeg::Take => data = Some((id, Arc::clone(field))),
        }
    }
    data
}

fn collapse_candidate(field: &Field, seen: bool) -> physical_step::CollapseLeg {
    physical_step::collapse_leg(
        field.data_type() == &DataType::Null, field.is_nullable(), matches!(field.data_type(), DataType::Union(..)), seen,
    )
}

fn bottom(field: &Field) -> bool {
    physical_step::bottom_storage(field.data_type() == &DataType::Null, field.is_nullable())
}

fn undefined_union(source: &Field, target: &Field, event: bool) -> bool {
    physical_step::undefined_union(event, bottom(source), matches!(target.data_type(), DataType::Union(_, UnionMode::Dense)))
}

enum RelayoutError {
    Incompatible,
    Anomaly(rtdb_value::error::Anomaly),
}

impl From<rtdb_value::error::Anomaly> for RelayoutError {
    fn from(error: rtdb_value::error::Anomaly) -> Self { Self::Anomaly(error) }
}

impl RelayoutError {
    fn into_anomaly(self) -> rtdb_value::error::Anomaly {
        match self {
            RelayoutError::Incompatible => incompatible(),
            RelayoutError::Anomaly(error) => error,
        }
    }
}

type RelayoutResult<T> = std::result::Result<T, RelayoutError>;

pub(super) fn relayout(array: ArrayRef, source: &Field, target: &Field, event: bool) -> Result<(Field, ArrayRef)> {
    relayout_in(array, source, target, event, None).map_err(RelayoutError::into_anomaly)
}

fn relayout_in(array: ArrayRef, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>) -> RelayoutResult<(Field, ArrayRef)> {
    // An empty bottom array has no cells to convert. The declared field still
    // determines the child type and its nullability, for example in an empty list.
    if physical_step::empty_only_conversion(bottom(source), bottom(target), event) {
        return empty_conversion(&array, target);
    }
    if super::unchanged_leaf(array.as_ref(), source, target) {
        return Ok((super::leaf_field(source, target), array));
    }
    let candidate = result.map(|reserve| try_result_layout(&array, source, target, reserve)).transpose()?;
    if let Some(Some(output)) = candidate {
        return Ok(output);
    }
    relayout_encoded(array, source, target, event, result)
}

fn empty_conversion(array: &ArrayRef, target: &Field) -> RelayoutResult<(Field, ArrayRef)> {
    if !array.is_empty() { return Err(incompatible().into()); }
    Ok((target.clone(), arrow_array::new_empty_array(target.data_type())))
}

fn try_result_layout(
    array: &ArrayRef, source: &Field, target: &Field, reserve: &dyn Fn(usize) -> Result<()>,
) -> RelayoutResult<Option<(Field, ArrayRef)>> {
    if let Some((leg, field)) = collapse_union(array, source, target, reserve)? {
        reserve(super::arrow_relayout_bound(leg.as_ref(), &field, target)?)?;
        return relayout_in(leg, &field, target, false, Some(reserve)).map(Some);
    }
    if physical_step::gather_plain(matches!(source.data_type(), DataType::Union(_, UnionMode::Dense)),
        matches!(target.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..))) {
        return Ok(Some(gather_result_union(array, source, target, None, reserve)?));
    }
    Ok(None)
}

fn relayout_encoded(array: ArrayRef, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>) -> RelayoutResult<(Field, ArrayRef)> {
    if undefined_union(source, target, event) {
        return Ok((target.clone(), undefined_cells(target.data_type(), array.len())?));
    }
    relayout_runs(array, source, target, event, result)
}

fn relayout_runs(
    array: ArrayRef, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>,
) -> RelayoutResult<(Field, ArrayRef)> {
    let stored = run_fields(source);
    let wanted = run_fields(target);
    let same = stored.zip(wanted).is_some_and(|((a, _), (b, _))| a.data_type() == b.data_type());
    let action = physical_step::run_action(stored.is_some(), wanted.is_some(), same);
    match action {
        physical_step::RunAction::Encode => {
            let (ends, values) = wanted.ok_or(RelayoutError::Incompatible)?;
            encode_layout(array, source, target, ends, values, event, result)
        }
        physical_step::RunAction::Expand => {
            let (ends, values) = stored.ok_or(RelayoutError::Incompatible)?;
            let expanded = expand_layout(&array, ends, event)?;
            relayout_in(expanded, values, target, event, result)
        }
        physical_step::RunAction::Keep => relayout_values(array, source, target, event, result),
    }
}

fn run_fields(field: &Field) -> Option<(&Arc<Field>, &Arc<Field>)> {
    match field.data_type() {
        DataType::RunEndEncoded(ends, values) => Some((ends, values)),
        _ => None,
    }
}

fn encode_layout(
    array: ArrayRef, source: &Field, target: &Field, ends: &Arc<Field>, values: &Field,
    event: bool, result: Option<&dyn Fn(usize) -> Result<()>>,
) -> RelayoutResult<(Field, ArrayRef)> {
    if let DataType::RunEndEncoded(_, source_values) = source.data_type() {
        let data = array.to_data();
        let runs = selected_runs(&data)?;
        let (field, child) = relayout_in(make_array(child_at(&data, 1)?.slice(runs.start, runs.len())), source_values, values, event, result)?;
        let width = run_width(ends.data_type()).ok_or(RelayoutError::Incompatible)?;
        let ends_values = rebase_run_ends(&data, runs)?;
        let layout = DataType::RunEndEncoded(Arc::clone(ends), Arc::new(field));
        let array = pack_run_values(&layout, width, ends_values, child.as_ref())?;
        return Ok((target.clone().with_data_type(layout), array));
    }
    let (field, array) = relayout_in(array, source, values, event, result)?;
    let runs = pack_layout(&array, ends)?;
    let layout = DataType::RunEndEncoded(Arc::clone(ends), Arc::new(field));
    let data = runs.to_data().into_builder().data_type(layout.clone()).build().map_err(crate::arrow_error)?;
    Ok((target.clone().with_data_type(layout), make_array(data)))
}

fn pack_layout(array: &ArrayRef, ends: &Field) -> RelayoutResult<ArrayRef> {
    match ends.data_type() {
        DataType::Int16 => pack_runs::<Int16Type>(array),
        DataType::Int32 => pack_runs::<Int32Type>(array),
        DataType::Int64 => pack_runs::<Int64Type>(array),
        _ => Err(RelayoutError::Incompatible),
    }
}

fn expand_layout(array: &ArrayRef, ends: &Field, event: bool) -> RelayoutResult<ArrayRef> {
    match ends.data_type() {
        DataType::Int16 => unpack_runs::<Int16Type>(array.as_ref(), event),
        DataType::Int32 => unpack_runs::<Int32Type>(array.as_ref(), event),
        DataType::Int64 => unpack_runs::<Int64Type>(array.as_ref(), event),
        _ => Err(RelayoutError::Incompatible),
    }
}

fn relayout_values(array: ArrayRef, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>) -> RelayoutResult<(Field, ArrayRef)> {
    if let DataType::Union(fields, UnionMode::Dense) = target.data_type() {
        return relayout_union(array, source, target, fields, event, result);
    }
    if physical_step::expand_null(source.data_type() == &DataType::Null, target.data_type() == &DataType::Null) {
        let field = target.clone().with_nullable(true);
        let empty = arrow_array::new_empty_array(target.data_type());
        let nulls = copy_nullable_cells(&[empty.as_ref()], &vec![None; array.len()])?;
        return Ok((field, nulls));
    }
    rebuild_layout(array, source, target, event, result)
}

fn relayout_union(
    array: ArrayRef, source: &Field, target: &Field, fields: &UnionFields, event: bool,
    result: Option<&dyn Fn(usize) -> Result<()>>,
) -> RelayoutResult<(Field, ArrayRef)> {
    let dense = matches!(source.data_type(), DataType::Union(_, UnionMode::Dense));
    let Some(reserve) = result.filter(|_| dense) else { return union(array, source, target, fields, event, result); };
    match union(Arc::clone(&array), source, target, fields, event, result) {
        Err(RelayoutError::Incompatible) => gather_result_union(&array, source, target, Some(fields), reserve).map_err(RelayoutError::from),
        outcome => outcome,
    }
}

fn rebuild_layout(array: ArrayRef, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>) -> RelayoutResult<(Field, ArrayRef)> {
    let data = array.to_data();
    let mut list_offsets = None;
    let mut children = Vec::with_capacity(data.child_data().len());
    let data_type = match (source.data_type(), target.data_type()) {
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            rebuild_struct(&data, source_fields, target_fields, event, result, &mut children)?
        }
        (DataType::List(source), DataType::List(target)) => {
            let (child, offsets) = list_child(&data, source, target)?;
            list_offsets = offsets;
            let (field, child) = relayout_in(make_array(child), source, target, event, result)?;
            children.push(child.to_data());
            DataType::List(Arc::new(field))
        }
        _ => rebuild_fixed(&data, source.data_type(), target.data_type(), event, result, &mut children)?,
    };
    let field = target.clone().with_data_type(data_type.clone()).with_nullable(physical_step::result_nullable(target.is_nullable(), source.is_nullable()));
    finish_layout(data, data_type, children, list_offsets, field)
}

fn finish_layout(
    data: ArrayData, data_type: DataType, children: Vec<ArrayData>, list_offsets: Option<Buffer>, field: Field,
) -> RelayoutResult<(Field, ArrayRef)> {
    let mut data = data.into_builder().data_type(data_type).child_data(children);
    if let Some(offsets) = list_offsets { data = data.offset(0).buffers(vec![offsets]); }
    let data = data.build().map_err(crate::arrow_error)?;
    Ok((field, make_array(data)))
}

fn rebuild_struct(
    data: &ArrayData, source_fields: &arrow_schema::Fields, target_fields: &arrow_schema::Fields,
    event: bool, result: Option<&dyn Fn(usize) -> Result<()>>, children: &mut Vec<ArrayData>,
) -> RelayoutResult<DataType> {
    let fields = target_fields.iter().map(|target| {
        let (field, child) = match source_fields.iter().enumerate().find(|(_, source)| source.name() == target.name()) {
            Some((index, source)) => relayout_in(make_array(child_at(&data, index)?.clone()), source, target, event, result)?,
            None => {
                let null = Field::new(target.name(), DataType::Null, true);
                relayout_in(Arc::new(NullArray::new(data.len())), &null, target, event, result)?
            }
        };
        children.push(child.to_data());
        Ok(field)
    }).collect::<RelayoutResult<Vec<_>>>()?;
    Ok(DataType::Struct(fields.into()))
}

fn list_child(data: &ArrayData, source: &Field, target: &Field) -> Result<(ArrayData, Option<Buffer>)> {
    if source.data_type() == target.data_type() { return Ok((child_at(data, 0)?.clone(), None)); }
    let (child, rebase) = list_child_span(data)?;
    let offsets = rebase.map(|(start, offsets)| {
        Buffer::from_vec(offsets.iter().map(|offset| offset - start).collect::<Vec<i32>>())
    });
    Ok((child, offsets))
}

fn rebuild_fixed(
    data: &ArrayData, source: &DataType, target: &DataType, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>, children: &mut Vec<ArrayData>,
) -> RelayoutResult<DataType> {
    Ok(match (source, target) {
        (DataType::FixedSizeList(source, count), DataType::FixedSizeList(target, target_count)) if count == target_count =>
            DataType::FixedSizeList(rebuild_item(data, source, target, event, result, children)?, *count),
        (DataType::Map(source, sorted), DataType::Map(target, target_sorted)) if sorted == target_sorted =>
            DataType::Map(rebuild_item(data, source, target, event, result, children)?, *sorted),
        _ => return rebuild_run_or_leaf(data, source, target, event, result, children),
    })
}

fn rebuild_item(
    data: &ArrayData, source: &Field, target: &Field, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>,
    children: &mut Vec<ArrayData>,
) -> RelayoutResult<Arc<Field>> {
    let (field, child) = relayout_in(make_array(child_at(data, 0)?.clone()), source, target, event, result)?;
    children.push(child.to_data());
    Ok(Arc::new(field))
}

fn rebuild_run_or_leaf(
    data: &ArrayData, source: &DataType, target: &DataType, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>, children: &mut Vec<ArrayData>,
) -> RelayoutResult<DataType> {
    Ok(match (source, target) {
        (DataType::RunEndEncoded(source_ends, source_values), DataType::RunEndEncoded(target_ends, target_values)) => {
            rebuild_runs(data, (source_ends, source_values), (target_ends, target_values), event, result, children)?
        }
        (source, target) if same_storage(source, target) => target.clone(),
        _ => return Err(RelayoutError::Incompatible),
    })
}

fn rebuild_runs(
    data: &ArrayData, (source_ends, source_values): (&Field, &Field), (target_ends, target_values): (&Field, &Field),
    event: bool, result: Option<&dyn Fn(usize) -> Result<()>>, children: &mut Vec<ArrayData>,
) -> RelayoutResult<DataType> {
    let (ends, ends_array) = relayout_in(make_array(child_at(&data, 0)?.clone()), source_ends, target_ends, event, result)?;
    let (values, values_array) = relayout_in(make_array(child_at(&data, 1)?.clone()), source_values, target_values, event, result)?;
    children.extend([ends_array.to_data(), values_array.to_data()]);
    Ok(DataType::RunEndEncoded(Arc::new(ends), Arc::new(values)))
}

fn same_storage(source: &DataType, target: &DataType) -> bool {
    source == target || ColumnKind::of(target).and_then(signed_kind).is_some_and(|signed| ColumnKind::of(source) == Some(signed))
}

fn result_bound(array: &ArrayRef, source: &Field, target: &Field, targets: Option<&UnionFields>) -> Result<usize> {
    let rows = array.len();
    let null_padding = targets.is_none().then(|| estimate_null_copy_cell_bytes(target)).transpose()?;
    const RESULT_UNION_ROW_BYTES: usize = std::mem::size_of::<i8>() + std::mem::size_of::<i32>() + std::mem::size_of::<Option<(usize, usize)>>() + 16;
    let bound = (0..rows).try_fold(super::add(super::multiply(rows, RESULT_UNION_ROW_BYTES)?, 4096)?, |bytes, row| {
        let selected = estimate_copy_cell_bytes(source, array.as_ref(), row)?;
        let cell = crate::ArrowCell { field: source, array: array.as_ref(), row };
        let selected = padded_cell_bytes(selected, null_padding, cell)?;
        super::add(bytes, super::multiply(selected, 4)?)
    })?;
    Ok(bound)
}

fn padded_cell_bytes(selected: usize, padding: Option<usize>, cell: crate::ArrowCell<'_>) -> Result<usize> {
    let Some(padding) = padding else { return Ok(selected); };
    let null = padding > selected && cell.is_null()?;
    Ok(physical_step::padded_size(selected, padding, null))
}

type NamedLeg<'a> = (i8, String, ResultLeg<'a>);

fn result_legs<'a>(source: &Field, target: &Field, targets: Option<&UnionFields>) -> Result<Vec<NamedLeg<'a>>> {
    let legs = match targets {
        Some(fields) => fields.iter().map(|(id, field)| {
            Ok((id, physical_leg_name(&from_field(field)?)?, ResultLeg::new(Arc::clone(field))))
        }).collect::<Result<Vec<_>>>()?,
        None => {
            let field = target.clone().with_nullable(target.is_nullable() || from_field(source)?.nullable());
            vec![(0, String::new(), ResultLeg::new(Arc::new(field)))]
        }
    };
    Ok(legs)
}

fn result_leg(legs: &[NamedLeg<'_>], cell: crate::ArrowCell<'_>, absent: bool) -> Result<usize> {
    let kind = physical_leg_name(&from_field(cell.field)?)?;
    let exact_leg = legs.iter().position(|(_, target_kind, output)| {
        physical_step::exact_leg(*target_kind == kind, output.target.name() == cell.field.name(), absent, output.target.is_nullable())
    });
    let fallback_kind = if absent { "null" } else { kind.as_str() };
    exact_leg.or_else(|| legs.iter().position(|(_, target_kind, _)| target_kind == fallback_kind))
        .or_else(|| nullable_leg(legs, absent, &kind)).ok_or_else(incompatible)
}

fn nullable_leg(legs: &[NamedLeg<'_>], absent: bool, kind: &str) -> Option<usize> {
    if !absent { return None; }
    legs.iter().position(|(_, target_kind, output)| target_kind == kind && output.target.is_nullable())
}

fn gather_result_union(
    array: &ArrayRef, source: &Field, target: &Field, targets: Option<&UnionFields>,
    reserve: &dyn Fn(usize) -> Result<()>,
) -> Result<(Field, ArrayRef)> {
    let rows = array.len();
    reserve(result_bound(array, source, target, targets)?)?;
    let mut legs = result_legs(source, target, targets)?;
    let mut ids = Vec::with_capacity(rows);
    let mut offsets = Vec::with_capacity(rows);
    let mut places = UnionPlaces::new(legs.len());
    let mut typed_null_bytes = 0;
    for row in 0..rows {
        let cell = result_cell(source, array.as_ref(), row)?;
        let absent = cell.is_null()?;
        let leg = if targets.is_none() { 0 } else { result_leg(&legs, cell, absent)? };
        let (id, _, output) = legs.get_mut(leg).ok_or_else(incompatible)?;
        typed_null_bytes = charge_typed_null(typed_null_bytes, absent, targets.is_some(), &output.target, cell.field)?;
        ids.push(*id);
        offsets.push(places.place(leg).ok_or_else(|| super::fault(crate::errors::PAGE_ALLOCATION_SIZE, "Union child exceeds i32 offsets"))?);
        output.push(cell, absent);
    }
    finish_result(target, targets, legs, ids, offsets, typed_null_bytes, reserve)
}

fn charge_typed_null(bytes: usize, absent: bool, union: bool, target: &Field, source: &Field) -> Result<usize> {
    if physical_step::typed_null(absent, union, target.data_type() == &DataType::Null, target.data_type() == source.data_type()) {
        return super::add(bytes, estimate_null_copy_cell_bytes(target)?);
    }
    Ok(bytes)
}

fn result_cell<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<crate::ArrowCell<'a>> {
    let cell = crate::ArrowCell { field, array, row }.physical()?;
    if cell.is_undefined()? {
        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
    }
    Ok(cell)
}

fn finish_result(
    target: &Field, targets: Option<&UnionFields>, mut legs: Vec<NamedLeg<'_>>, ids: Vec<i8>, offsets: Vec<i32>,
    typed_null_bytes: usize, reserve: &dyn Fn(usize) -> Result<()>,
) -> Result<(Field, ArrayRef)> {
    if targets.is_none() {
        let (_, _, leg) = legs.pop().ok_or_else(incompatible)?;
        return leg.finish(reserve);
    }
    if typed_null_bytes > 0 { reserve(super::multiply(typed_null_bytes, 4)?)?; }
    let mut fields = Vec::with_capacity(legs.len());
    let mut children = Vec::with_capacity(legs.len());
    for (id, _, leg) in legs {
        let (field, child) = leg.finish(reserve)?;
        fields.push((id, field));
        children.push(child);
    }
    let fields = UnionFields::try_new(fields.iter().map(|(id, _)| *id), fields.iter().map(|(_, field)| field.clone()))
        .map_err(crate::arrow_error)?;
    let union = UnionArray::try_new(fields.clone(), ids.into(), Some(offsets.into()), children).map_err(crate::arrow_error)?;
    Ok((target.clone().with_data_type(DataType::Union(fields, UnionMode::Dense)), Arc::new(union)))
}

struct ResultLeg<'a> {
    target: Arc<Field>,
    sources: Vec<(&'a Field, &'a dyn Array)>,
    picks: Vec<Option<(usize, usize)>>,
}

impl<'a> ResultLeg<'a> {
    fn new(target: Arc<Field>) -> Self { Self { target, sources: Vec::new(), picks: Vec::new() } }

    fn push(&mut self, cell: crate::ArrowCell<'a>, absent: bool) {
        let pick = (!absent).then(|| (self.source_index(cell), cell.row));
        self.picks.push(pick);
    }

    fn source_index(&mut self, cell: crate::ArrowCell<'a>) -> usize {
        let present = self.sources.iter().position(|(field, array)| {
            physical_step::same_input(std::ptr::eq(*field, cell.field), std::ptr::addr_eq(*array, cell.array))
        });
        if let Some(index) = present { return index; }
        let index = self.sources.len();
        self.sources.push((cell.field, cell.array));
        index
    }

    fn finish(self, reserve: &dyn Fn(usize) -> Result<()>) -> Result<(Field, ArrayRef)> {
        let mut target = self.target.as_ref().clone();
        let mut children = Vec::with_capacity(self.sources.len());
        for (source, array) in self.sources {
            reserve(super::arrow_relayout_bound(array, source, &target)?)?;
            let (field, child) = relayout_in(make_array(array.to_data()), source, &target, false, Some(reserve)).map_err(RelayoutError::into_anomaly)?;
            target = field.clone();
            children.push((field, child));
        }
        let inputs = aligned_inputs(children, &target, reserve)?;
        let inputs = inputs.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let array = copy_nullable_cells(&inputs, &self.picks)?;
        let target = target.with_nullable(physical_step::result_nullable(self.target.is_nullable(), array.null_count() != 0));
        Ok((target, array))
    }
}

fn aligned_inputs(
    children: Vec<(Field, ArrayRef)>, target: &Field, reserve: &dyn Fn(usize) -> Result<()>,
) -> Result<Vec<ArrayRef>> {
    let mut inputs = Vec::with_capacity(children.len().max(1));
    for (source, child) in children {
        if &source == target {
            inputs.push(child);
        } else {
            reserve(super::arrow_relayout_bound(child.as_ref(), &source, target)?)?;
            let (_, child) = relayout_in(child, &source, target, false, Some(reserve)).map_err(RelayoutError::into_anomaly)?;
            inputs.push(child);
        }
    }
    if inputs.is_empty() { inputs.push(arrow_array::new_empty_array(target.data_type())); }
    Ok(inputs)
}

fn selected_runs(data: &ArrayData) -> Result<Range<usize>> {
    if data.is_empty() { return Ok(0..0); }
    let ends = child_at(data, 0)?;
    let start = data.offset();
    let end = super::add(start, data.len())?;
    selected_run_range(ends, start, end)
}

fn selected_run_range(ends: &ArrayData, start: usize, end: usize) -> Result<Range<usize>> {
    fn select<T: ArrowNativeType>(ends: &ArrayData, start: usize, end: usize) -> Result<Range<usize>> {
        let values = ends.buffer::<T>(0).get(..ends.len()).ok_or_else(incompatible)?;
        crate::runs_of_rows(values, start, end, |run_end| run_end.as_usize()).ok_or_else(incompatible)
    }
    match ends.data_type() {
        DataType::Int16 => select::<i16>(ends, start, end),
        DataType::Int32 => select::<i32>(ends, start, end),
        DataType::Int64 => select::<i64>(ends, start, end),
        _ => Err(incompatible()),
    }
}

fn rebase_run_ends(data: &ArrayData, runs: Range<usize>) -> Result<Vec<usize>> {
    fn rebase<T: ArrowNativeType>(ends: &ArrayData, runs: Range<usize>, start: usize, end: usize) -> Result<Vec<usize>> {
        let ends = ends.buffer::<T>(0).get(runs).ok_or_else(incompatible)?;
        crate::run_ends_within(ends, start, end, |run_end| run_end.as_usize(), Some).ok_or_else(incompatible)
    }

    let ends = child_at(data, 0)?;
    let start = data.offset();
    let end = super::add(start, data.len())?;
    match ends.data_type() {
        DataType::Int16 => rebase::<i16>(ends, runs, start, end),
        DataType::Int32 => rebase::<i32>(ends, runs, start, end),
        DataType::Int64 => rebase::<i64>(ends, runs, start, end),
        _ => Err(incompatible()),
    }
}

fn pack_runs<R: RunEndIndexType>(array: &ArrayRef) -> RelayoutResult<ArrayRef> {
    let ends = (1..=array.len()).map(|end| R::Native::from_usize(end).ok_or(RelayoutError::Incompatible)).collect::<RelayoutResult<Vec<_>>>()?;
    let ends = PrimitiveArray::<R>::new(ends.into(), None);
    Ok(Arc::new(RunArray::<R>::try_new(&ends, array.as_ref()).map_err(crate::arrow_error)?))
}

fn unpack_runs<R: RunEndIndexType>(array: &dyn Array, event: bool) -> RelayoutResult<ArrayRef> {
    let runs = array.as_any().downcast_ref::<RunArray<R>>().ok_or(RelayoutError::Incompatible)?;
    let selected = (0..runs.len()).map(|row| Some((0, runs.get_physical_index(row)))).collect::<Vec<_>>();
    let values = &[runs.values().as_ref()];
    Ok(if event { crate::copy_event_cells(values, &selected)? } else { copy_nullable_cells(values, &selected)? })
}

fn union(array: ArrayRef, source: &Field, target: &Field, targets: &UnionFields, event: bool, result: Option<&dyn Fn(usize) -> Result<()>>) -> RelayoutResult<(Field, ArrayRef)> {
    let canonical = array.as_any().downcast_ref::<UnionArray>();
    let matches = source_matches(source, targets)?;
    let (value_id, inline_nulls, valid) = plain_selection(&array, source, targets, matches.is_none())?;
    let mut fields = Vec::with_capacity(targets.len());
    let mut children = Vec::with_capacity(targets.len());
    let mut mappings = LegMap::new();
    let mut null_id = None;
    let takes_nulls = has_null_leg(targets);
    for (target_id, target_field) in targets.iter() {
        let (source_field, child) = if let Some(matches) = &matches {
            mapped_child(matches, target_id, target_field, &mut mappings, canonical, result.is_some(), takes_nulls)?
        } else {
            plain_child(&array, source, (target_id, target_field), (value_id, inline_nulls, valid), &mut null_id)?
        };
        let (field, child) = relayout_in(child, &source_field, target_field, event, result)?;
        fields.push((target_id, field));
        children.push(child);
    }
    let (ids, offsets) = union_offsets(&array, canonical, &mappings, null_id, value_id, inline_nulls, valid.is_some())?;
    assemble_union(target, fields, children, ids, offsets)
}

fn plain_child(
    array: &ArrayRef, source: &Field, (id, field): (i8, &Field),
    (value_id, inline_nulls, valid): (Option<i8>, bool, Option<&arrow_buffer::NullBuffer>),
    null_id: &mut Option<i8>,
) -> Result<(Field, ArrayRef)> {
    if from_field(field)? == L::Null {
        *null_id = Some(id);
        return Ok((to_field(field.name(), &L::Null)?, Arc::new(NullArray::new(array.len()))));
    }
    if value_id == Some(id) {
        return Ok((source.clone().with_nullable(inline_nulls), valid_rows(array, valid)?));
    }
    Ok((field.clone(), arrow_array::new_empty_array(field.data_type())))
}

fn assemble_union(
    target: &Field, fields: Vec<(i8, Field)>, children: Vec<ArrayRef>, ids: Vec<i8>, offsets: Vec<i32>,
) -> RelayoutResult<(Field, ArrayRef)> {
    let fields = UnionFields::try_new(fields.iter().map(|(id, _)| *id), fields.iter().map(|(_, field)| field.clone())).map_err(crate::arrow_error)?;
    let array = Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children).map_err(crate::arrow_error)?);
    Ok((target.clone().with_data_type(DataType::Union(fields, UnionMode::Dense)), array))
}

fn plain_selection<'a>(
    array: &'a ArrayRef, source: &Field, targets: &UnionFields, plain: bool,
) -> Result<(Option<i8>, bool, Option<&'a arrow_buffer::NullBuffer>)> {
    let leg = if plain { plain_union_leg(source, targets, array.null_count() > 0)? } else { None };
    let value_id = leg.map(|((_, id, _), _)| id);
    let inline = leg.is_some_and(|(_, inline)| inline);
    let valid = array.nulls().filter(|nulls| physical_step::split_validity(value_id.is_some(), inline, nulls.null_count()));
    Ok((value_id, inline, valid))
}

fn source_matches<'a>(source: &'a Field, targets: &UnionFields) -> Result<Option<[Option<UnionLeg<'a>>; 128]>> {
    Ok(match source.data_type() {
        DataType::Union(fields, UnionMode::Dense) => Some(match_union_legs(fields, targets)?),
        _ => None,
    })
}

fn has_null_leg(targets: &UnionFields) -> bool {
    targets.iter().any(|(_, leg)| leg.data_type() == &DataType::Null && leg.is_nullable())
}

fn mapped_child(
    matches: &[Option<UnionLeg<'_>>; 128], target_id: i8, target_field: &Arc<Field>, mappings: &mut LegMap,
    canonical: Option<&UnionArray>, result: bool, takes_nulls: bool,
) -> RelayoutResult<(Field, ArrayRef)> {
    let Some((_, source_id, field)) = leg_at(matches, target_id) else {
        return Ok((target_field.as_ref().clone(), arrow_array::new_empty_array(target_field.data_type())));
    };
    if !mappings.tell(source_id, target_id) { return Err(RelayoutError::Incompatible); }
    let child = canonical.ok_or(RelayoutError::Incompatible)?.child(source_id);
    // The leg declares no null, so a result places the rows that hold one in the leg for NULL.
    if physical_step::redistribute_nulls(result, takes_nulls, target_field.is_nullable(), child.null_count()) {
        return Err(RelayoutError::Incompatible);
    }
    Ok((field.as_ref().clone(), Arc::clone(child)))
}

fn valid_rows(array: &ArrayRef, valid: Option<&arrow_buffer::NullBuffer>) -> Result<ArrayRef> {
    match valid {
        Some(valid) => {
            let picks = valid.valid_indices().map(|row| (0, row)).collect::<Vec<_>>();
            copy_selected_cells(&[array.as_ref()], &picks)
        }
        None => Ok(Arc::clone(array)),
    }
}

fn union_offsets(
    array: &ArrayRef, canonical: Option<&UnionArray>, mappings: &LegMap, null_id: Option<i8>,
    value_id: Option<i8>, inline_nulls: bool, compact: bool,
) -> RelayoutResult<(Vec<i8>, Vec<i32>)> {
    let mut ids = Vec::with_capacity(array.len());
    let mut offsets = Vec::with_capacity(array.len());
    let too_long = || super::fault(crate::errors::PAGE_ALLOCATION_SIZE, "Union child exceeds i32 offsets");
    let mut places = UnionPlaces::new(1);
    for row in 0..array.len() {
        let (id, offset) = if let Some(source) = canonical {
            let (id, at) = crate::parts::union_row(source, row)?;
            (mappings.there(id).ok_or(RelayoutError::Incompatible)?, at)
        } else if physical_step::uses_null_leg(array.data_type() == &DataType::Null, inline_nulls, array.is_null(row)) {
            (null_id.ok_or(RelayoutError::Incompatible)?, row)
        } else {
            let offset = value_offset(&mut places, row, compact)?;
            (value_id.ok_or(RelayoutError::Incompatible)?, offset)
        };
        ids.push(id);
        offsets.push(i32::try_from(offset).map_err(|_| too_long())?);
    }
    Ok((ids, offsets))
}

fn value_offset(places: &mut UnionPlaces, row: usize, compact: bool) -> Result<usize> {
    if !compact { return Ok(row); }
    places.place(0).map(|offset| offset as usize)
        .ok_or_else(|| super::fault(crate::errors::PAGE_ALLOCATION_SIZE, "Union child exceeds i32 offsets"))
}

fn monomorphic_leg(field: &Field) -> Result<Option<String>> {
    from_field(field)?.legs().into_iter().find(|leg| !matches!(leg, L::Null | L::Nothing)).as_ref().map(leg_name).transpose()
}

fn physical_leg_name(logical: &L) -> Result<String> {
    match logical {
        L::Maybe(value) => leg_name(value),
        value => leg_name(value),
    }
}

type UnionLeg<'a> = (usize, i8, &'a Arc<Field>);

fn plain_union_leg<'a>(source: &Field, targets: &'a UnionFields, has_nulls: bool) -> Result<Option<(UnionLeg<'a>, bool)>> {
    let Some(kind) = monomorphic_leg(source)? else { return Ok(None); };
    let inline_nulls = physical_step::inline_nulls(has_nulls, has_null_leg(targets));
    let eligible = |target: &Field| physical_step::accepts_inline(inline_nulls, target.is_nullable());
    let leg = union_leg(targets, &kind, |_, target| eligible(target) && target.name() == source.name())
        .or_else(|| union_leg(targets, &kind, |_, target| eligible(target)));
    Ok(leg.map(|leg| (leg, inline_nulls)))
}

fn leg_at<'a>(legs: &[Option<UnionLeg<'a>>; 128], id: i8) -> Option<UnionLeg<'a>> {
    legs.get(usize::try_from(id).ok()?).copied().flatten()
}

fn match_union_legs<'a>(sources: &'a UnionFields, targets: &UnionFields) -> Result<[Option<UnionLeg<'a>>; 128]> {
    let mut matches = [None; 128];
    let mut used = [false; 128];
    for by_name in [true, false] {
        match_pass(sources, targets, by_name, &mut matches, &mut used)?;
    }
    Ok(matches)
}

fn match_pass<'a>(
    sources: &'a UnionFields, targets: &UnionFields, by_name: bool,
    matches: &mut [Option<UnionLeg<'a>>; 128], used: &mut [bool; 128],
) -> Result<()> {
    for (id, field) in targets.iter() {
        let slot = matches.get_mut(id as usize).ok_or_else(incompatible)?;
        if slot.is_some() { continue; }
        if let Some(source) = matching_leg(sources, field, used, by_name)? {
            *used.get_mut(source.1 as usize).ok_or_else(incompatible)? = true;
            *slot = Some(source);
        }
    }
    Ok(())
}

fn matching_leg<'a>(
    sources: &'a UnionFields, field: &Field, used: &[bool; 128], by_name: bool,
) -> Result<Option<UnionLeg<'a>>> {
    let kind = physical_leg_name(&from_field(field)?)?;
    Ok(union_leg(sources, &kind, |id, source| {
        used.get(id as usize).is_some_and(|&taken| physical_step::eligible_leg(taken, by_name, source.name() == field.name()))
    }))
}

fn union_leg<'a>(
    fields: &'a UnionFields, kind: &str, eligible: impl Fn(i8, &Field) -> bool,
) -> Option<UnionLeg<'a>> {
    fields.iter().enumerate().find_map(|(index, (id, field))| {
        (eligible(id, field) && from_field(field).and_then(|logical| physical_leg_name(&logical)).is_ok_and(|leg| leg == kind))
            .then_some((index, id, field))
    })
}

fn incompatible() -> rtdb_value::error::Anomaly { super::fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page physical layout differs from its declared type") }

#[test]
fn union_relayout_copies_only_the_selected_children_of_a_nullable_list() {
    use arrow_array::cast::AsArray;
    use arrow_buffer::NullBuffer;
    use rtdb_storage_encoding::{logical::{ListKind, ScalarType}, value::Value};

    let width = 1 << 20;
    let element = L::from_legs([L::Scalar(ScalarType::I64), L::Scalar(ScalarType::FixedSizeBinary(width))]);
    let ty = L::List { kind: ListKind::FixedSizeList(1), element: Box::new(element) }.maybe();
    let field = to_field("column", &ty).unwrap();
    let cells = [
        Value::FixedSizeList(vec![Value::FixedSizeBinary(vec![9; width as usize])].into()),
        Value::FixedSizeList(vec![Value::I64(42)].into()),
    ];
    let array = crate::build_array(&ty, &cells).unwrap();
    let data = array.to_data().into_builder().nulls(Some(NullBuffer::from(vec![false, true]))).build().unwrap();
    let array = make_array(data);
    let joined = ty.join(&L::Scalar(ScalarType::Utf8));
    let target = to_field("column", &joined).unwrap();
    assert!(crate::arrow_relayout_bound(array.as_ref(), &field, &target).unwrap() < width as usize);

    let (target, output) = crate::relayout_arrow_column(array, &field, &target).unwrap();

    assert!(output.get_buffer_memory_size() < width as usize);
    assert_eq!(crate::read_value(&target, output.as_ref(), 0).unwrap(), Value::Null);
    assert_eq!(crate::read_value(&target, output.as_ref(), 1).unwrap(), cells[1]);
    let union = output.as_union();
    assert_eq!(union.child(union.type_id(1)).len(), 1);
}
