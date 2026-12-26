use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{Array, ArrayRef, UnionArray, cast::AsArray};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use crate::{FundedBufferBuilder, FundedColumn, arrow_relayout_bound, copy_selected_cells, estimate_copy_cell_bytes, from_field, leg_name, relayout_arrow_column, to_field};
use rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType};

use rtdb_budget::allocation::allocation_overflow as overflow;

use crate::union_legs::{LegPicks, LegPlan, child_slot, identity_child, record_leg};

use super::{compatible_document_field, normalized_document_array, normalized_field};

#[allow(clippy::indexing_slicing, reason = "Arrow admits only type ids from 0 to 127, and each source and target is a position found in its own list.")]
pub(super) fn normalize(input: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let union = input.as_union();
    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None); };
    let mut names = BTreeMap::new();
    let mut plan = LegPlan::KeepPositions;
    let mut changed = false;
    let mut sources: Vec<Child> = Vec::with_capacity(fields.len());
    for (tag, field) in fields.iter() {
        let original = union.child(tag);
        let Some(array) = normalized_document_array(original, memory)? else { return Ok(None); };
        changed |= !Arc::ptr_eq(&array, original);
        let field = normalized_field(field, &array);
        let field = if !matches!(field.data_type(), DataType::Null | DataType::Union(..)) && array.null_count() != 0 {
            field.with_nullable(true)
        } else {
            field
        };
        let logical = from_field(&field)?;
        let plain = match &logical { LogicalType::Maybe(value) => value.as_ref(), plain => plain };
        if matches!(plain, LogicalType::Union(_) | LogicalType::Nothing) {
            let field = Field::new("", union.data_type().clone(), false);
            return Ok(compatible_document_field(&field, false).then(|| Arc::clone(input)));
        }
        let name = leg_name(plain)?;
        let same = names.insert(name.clone(), plain.clone()).map(|previous| previous == *plain);
        plan = record_leg(plan, same, plain == &LogicalType::Null, logical.nullable());
        sources.push((tag, field, array, logical, name));
    }
    let logical = LogicalType::join_all(sources.iter().map(|(_, _, _, ty, _)| ty));
    match plan {
        LegPlan::ConflictingLayouts => {
            let field = Field::new("", union.data_type().clone(), false);
            return Ok(compatible_document_field(&field, false).then(|| Arc::clone(input)));
        }
        LegPlan::KeepPositions if matches!(logical, LogicalType::Union(_)) => {
            if !changed { return Ok(Some(Arc::clone(input))); }
            let fields = UnionFields::try_new(sources.iter().map(|(tag, ..)| *tag), sources.iter().map(|(_, field, ..)| field.clone())).map_err(invalid)?;
            let children = sources.into_iter().map(|(_, _, array, ..)| array).collect();
            let array = UnionArray::try_new(fields, union.type_ids().clone(), union.offsets().cloned(), children).map_err(invalid)?;
            return Ok(Some(Arc::new(array)));
        }
        LegPlan::KeepPositions | LegPlan::Repack => {}
    }

    let target = to_field("", &logical)?;
    if target.data_type() == &DataType::Null {
        return Ok(Some(arrow_array::new_null_array(&DataType::Null, union.len())));
    }
    let targets: Vec<_> = match target.data_type() {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().map(|(_, field)| field.as_ref()).collect(),
        _ => vec![&target],
    };
    let bytes = crate::rows_only::base_charge(target.size(), union.len()).ok_or_else(overflow)?;
    let _scratch = memory.reserve(bytes)?;
    let null_target = if targets.len() == 1 && target.is_nullable() { Some(0) }
        else { targets.iter().position(|field| field.data_type() == &DataType::Null) };
    let mut mappings = [None; 128];
    for (source, (tag, _, _, _, name)) in sources.iter().enumerate() {
        let target = if targets.len() == 1 { Some(0) } else { targets.iter().position(|field| field.name() == name) };
        mappings[*tag as usize] = Some((source, target.ok_or_else(|| invalid("Dense union child is missing from its canonical layout"))?));
    }

    let mut picks = LegPicks::new(targets.len(), union.len());
    for row in 0..union.len() {
        let (id, offset) = crate::parts::union_row(union, row)?;
        let (source, target) = mappings[id as usize].ok_or_else(|| invalid("Dense union row has no child"))?;
        let array = &sources[source].2;
        let (source, target, offset) = if array.data_type() == &DataType::Null || array.is_null(offset) {
            (sources.len(), null_target.ok_or_else(|| invalid("Dense union has no canonical null slot"))?, 0)
        } else {
            (source, target, offset)
        };
        if !picks.push(target as i8, (source, offset)) { return Err(overflow()); }
    }
    let (mut picks, tags, offsets) = picks.finish();
    let children = targets.into_iter().zip(picks.iter_mut()).map(|(field, picks)| {
        copy_children(field, picks, &sources, memory)
    }).collect::<Result<Vec<_>>>()?;
    let DataType::Union(fields, UnionMode::Dense) = target.data_type() else {
        return Ok(children.into_iter().next());
    };

    let credit = Credit::new(memory);
    let mut tags_builder = FundedBufferBuilder::<i8>::with_capacity(&credit, tags.len())?;
    tags_builder.append_slice(&tags)?;
    let (tags, _tags_owner) = tags_builder.finish_scalar();
    let mut offsets_builder = FundedBufferBuilder::<i32>::with_capacity(&credit, offsets.len())?;
    offsets_builder.append_slice(&offsets)?;
    let (offsets, _offsets_owner) = offsets_builder.finish_scalar();
    let array = UnionArray::try_new(fields.clone(), tags, Some(offsets), children).map_err(invalid)?;
    Ok(Some(Arc::new(array)))
}

type Child = (i8, Field, ArrayRef, LogicalType, String);

fn aligned_child(
    source: Option<&Child>, target: &Field, memory: &Arc<MemoryBudget>,
    reservations: &mut Vec<Arc<MemoryReservation>>,
) -> Result<ArrayRef> {
    match source {
        Some((_, field, array, ..)) if field.data_type() == target.data_type() => Ok(Arc::clone(array)),
        Some((_, field, array, ..)) => {
            let bound = arrow_relayout_bound(array.as_ref(), field, target)?;
            reservations.push(memory.reserve(bound)?);
            let (physical, child) = relayout_arrow_column(Arc::clone(array), field, target)?;
            if physical.data_type() != target.data_type() { return Err(invalid("Dense union child differs from its canonical layout")); }
            Ok(child)
        }
        None => {
            let null = Field::new(target.name(), DataType::Null, true);
            let array = Arc::new(arrow_array::NullArray::new(1));
            reservations.push(memory.reserve(arrow_relayout_bound(array.as_ref(), &null, target)?)?);
            Ok(relayout_arrow_column(array, &null, target)?.1)
        }
    }
}

#[allow(clippy::indexing_slicing, reason = "`normalize` picks one of the sources or the slot after them for nulls, and each position names a pushed array.")]
fn copy_children(target: &Field, picks: &mut [(usize, usize)], sources: &[Child], memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    if picks.is_empty() { return Ok(arrow_array::new_empty_array(target.data_type())); }
    let mut arrays = Vec::new();
    let mut reservations = Vec::new();
    // At most 128 distinct Arrow tags, plus the synthesized null child.
    let mut positions = [None; 129];
    for (source, _) in picks.iter_mut() {
        let (slot, fresh) = child_slot(&mut positions[*source], arrays.len());
        if fresh {
            arrays.push(aligned_child(sources.get(*source), target, memory, &mut reservations)?);
        }
        *source = slot;
    }
    if let [array] = arrays.as_slice() && identity_child(picks, array.len(), reservations.len()) {
        return Ok(Arc::clone(array));
    }
    let base = crate::rows_only::base_charge(target.size(), 0).ok_or_else(overflow)?;
    let bound = picks.iter().try_fold(base, |bytes, &(source, row)| {
        let cell = estimate_copy_cell_bytes(target, arrays[source].as_ref(), row)?;
        crate::rows_only::cell_charge(bytes, cell).ok_or_else(overflow)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let arrays = arrays.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
    let output = copy_selected_cells(&arrays, picks)?;
    let retained = output.get_array_memory_size();
    let owner = crate::memory::sole_charge(&mut reservation)?;
    owner.settle_to(retained)?;
    Ok(Arc::clone(FundedColumn::admit_transport(output, reservation, None)?.array()))
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string())
}
