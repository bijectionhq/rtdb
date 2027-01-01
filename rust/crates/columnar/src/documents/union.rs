use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{Array, ArrayRef, UnionArray, cast::AsArray};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use crate::{FundedBufferBuilder, FundedColumn, arrow_relayout_bound, copy_selected_cells, estimate_copy_cell_bytes, from_field, leg_name, relayout_arrow_column, to_field};
use rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::LogicalType};

use rtdb_budget::allocation::allocation_overflow as overflow;

use crate::union_legs::{
    LegPicks, LegPlan, UnionAction, child_slot, identity_child, record_leg, repacked_cell, target_slot, union_action,
};

use super::{compatible_document_field, normalized_document_array, normalized_field};

#[path = "union_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod union_step;
use union_step::{needs_nullable, replaces_children};

pub(super) fn normalize(input: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let union = input.as_union();
    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None); };
    match read_legs(union, fields, memory)? {
        ReadLegs::Unreadable => Ok(None),
        ReadLegs::Nested => Ok(checked_original(input)),
        ReadLegs::Legs { sources, plan, changed } => settle(input, union, sources, plan, changed, memory),
    }
}

fn checked_original(input: &ArrayRef) -> Option<ArrayRef> {
    let field = Field::new("", input.data_type().clone(), false);
    compatible_document_field(&field, false).then(|| Arc::clone(input))
}

/// The normalized legs of a union, in the order of its fields.
enum ReadLegs {
    Legs { sources: Vec<Child>, plan: LegPlan, changed: bool },
    /// A leg is itself a union or has no value, so the union stays as it is or is refused.
    Nested,
    /// A leg has no normal form.
    Unreadable,
}

fn read_legs(union: &UnionArray, fields: &UnionFields, memory: &Arc<MemoryBudget>) -> Result<ReadLegs> {
    let mut names = BTreeMap::new();
    let mut plan = LegPlan::KeepPositions;
    let mut changed = false;
    let mut sources: Vec<Child> = Vec::with_capacity(fields.len());
    for (tag, field) in fields.iter() {
        let original = union.child(tag);
        let Some(array) = normalized_document_array(original, memory)? else { return Ok(ReadLegs::Unreadable); };
        changed = replaces_children(changed, Arc::ptr_eq(&array, original));
        let field = leg_field(field, &array);
        let logical = from_field(&field)?;
        let plain = plain_type(&logical);
        if !flat_leg(plain) { return Ok(ReadLegs::Nested); }
        let name = leg_name(plain)?;
        plan = review_name(&mut names, plan, &name, plain, logical.nullable());
        sources.push((tag, field, array, logical, name));
    }
    Ok(ReadLegs::Legs { sources, plan, changed })
}

fn flat_leg(plain: &LogicalType) -> bool {
    union_step::flat_type(matches!(plain, LogicalType::Union(_)), *plain == LogicalType::Nothing)
}

fn review_name(names: &mut BTreeMap<String, LogicalType>, plan: LegPlan, name: &str, plain: &LogicalType, nullable: bool) -> LegPlan {
    let same = names.insert(name.to_owned(), plain.clone()).map(|previous| previous == *plain);
    record_leg(plan, same, plain == &LogicalType::Null, nullable)
}

/// The field of a normalized leg, which admits nulls where the leg holds some.
fn leg_field(field: &Field, array: &ArrayRef) -> Field {
    let field = normalized_field(field, array);
    let states_nulls = matches!(field.data_type(), DataType::Null | DataType::Union(..));
    if needs_nullable(states_nulls, array.null_count()) { field.with_nullable(true) } else { field }
}

fn plain_type(logical: &LogicalType) -> &LogicalType {
    match logical { LogicalType::Maybe(value) => value.as_ref(), plain => plain }
}

/// Lends the union, gives it its new children, or repacks its cells, as the joined type of its legs admits.
fn settle(
    input: &ArrayRef, union: &UnionArray, sources: Vec<Child>, plan: LegPlan, changed: bool, memory: &Arc<MemoryBudget>,
) -> Result<Option<ArrayRef>> {
    let logical = LogicalType::join_all(sources.iter().map(|(_, _, _, ty, _)| ty));
    let action = union_action(plan, matches!(logical, LogicalType::Union(_)), changed);
    match action {
        UnionAction::CheckOriginal => return Ok(checked_original(input)),
        UnionAction::LendOriginal => return Ok(Some(Arc::clone(input))),
        UnionAction::ReplaceChildren => return replace_children(union, sources),
        UnionAction::Repack => {}
    }
    repack(union, &sources, &logical, memory)
}

fn replace_children(union: &UnionArray, sources: Vec<Child>) -> Result<Option<ArrayRef>> {
    let fields = UnionFields::try_new(sources.iter().map(|(tag, ..)| *tag), sources.iter().map(|(_, field, ..)| field.clone())).map_err(invalid)?;
    let children = sources.into_iter().map(|(_, _, array, ..)| array).collect();
    let array = UnionArray::try_new(fields, union.type_ids().clone(), union.offsets().cloned(), children).map_err(invalid)?;
    Ok(Some(Arc::new(array)))
}

/// Copies the cells of a union into the canonical layout of `logical`.
fn repack(union: &UnionArray, sources: &[Child], logical: &LogicalType, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let target = to_field("", logical)?;
    if target.data_type() == &DataType::Null {
        return Ok(Some(arrow_array::new_null_array(&DataType::Null, union.len())));
    }
    let targets: Vec<_> = match target.data_type() {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().map(|(_, field)| field.as_ref()).collect(),
        _ => vec![&target],
    };
    let bytes = crate::rows_only::base_charge(target.size(), union.len()).ok_or_else(overflow)?;
    let _scratch = memory.reserve(bytes)?;
    let (mut picks, tags, offsets) = pick_cells(union, sources, &target, &targets)?;
    let children = targets.into_iter().zip(picks.iter_mut()).map(|(field, picks)| {
        copy_children(field, picks, sources, memory)
    }).collect::<Result<Vec<_>>>()?;
    let DataType::Union(fields, UnionMode::Dense) = target.data_type() else {
        return Ok(children.into_iter().next());
    };
    funded_union(fields, children, &tags, &offsets, memory).map(Some)
}

/// The source cells of each target, then the target of each row and its place there.
type Picked = (Vec<Vec<(usize, usize)>>, Vec<i8>, Vec<i32>);

#[allow(clippy::indexing_slicing, reason = "Arrow admits only type ids from 0 to 127, and each source and target is a position found in its own list.")]
fn pick_cells(union: &UnionArray, sources: &[Child], target: &Field, targets: &[&Field]) -> Result<Picked> {
    let null_target = target_slot(targets.len(), target.is_nullable(), |at| targets[at].data_type() == &DataType::Null);
    let mut mappings = [None; 128];
    for (source, (tag, _, _, _, name)) in sources.iter().enumerate() {
        let target = target_slot(targets.len(), true, |at| targets[at].name() == name);
        mappings[*tag as usize] = Some((source, target.ok_or_else(|| invalid("Dense union child is missing from its canonical layout"))?));
    }

    let mut picks = LegPicks::new(targets.len(), union.len());
    for row in 0..union.len() {
        let (id, offset) = crate::parts::union_row(union, row)?;
        let (source, target) = mappings[id as usize].ok_or_else(|| invalid("Dense union row has no child"))?;
        let array = &sources[source].2;
        let (target, pick) = repacked_cell(
            array.data_type() == &DataType::Null, array.is_null(offset), source, target, offset,
            sources.len(), null_target,
        ).ok_or_else(|| invalid("Dense union has no canonical null slot"))?;
        if !picks.push(target as i8, pick) { return Err(overflow()); }
    }
    Ok(picks.finish())
}

/// Assembles a dense union whose tags and offsets the budget has paid for.
fn funded_union(
    fields: &UnionFields, children: Vec<ArrayRef>, tags: &[i8], offsets: &[i32], memory: &Arc<MemoryBudget>,
) -> Result<ArrayRef> {
    let credit = Credit::new(memory);
    let mut tags_builder = FundedBufferBuilder::<i8>::with_capacity(&credit, tags.len())?;
    tags_builder.append_slice(tags)?;
    let (tags, _tags_owner) = tags_builder.finish_scalar();
    let mut offsets_builder = FundedBufferBuilder::<i32>::with_capacity(&credit, offsets.len())?;
    offsets_builder.append_slice(offsets)?;
    let (offsets, _offsets_owner) = offsets_builder.finish_scalar();
    let array = UnionArray::try_new(fields.clone(), tags, Some(offsets), children).map_err(invalid)?;
    Ok(Arc::new(array))
}

type Child = (i8, Field, ArrayRef, LogicalType, String);

fn aligned_child(
    source: Option<&Child>, target: &Field, memory: &Arc<MemoryBudget>,
    reservations: &mut Vec<Arc<MemoryReservation>>,
) -> Result<ArrayRef> {
    match source {
        Some((_, field, array, ..)) if field.data_type() == target.data_type() => Ok(Arc::clone(array)),
        Some((_, field, array, ..)) => align_column(field, array, target, memory, reservations),
        None => {
            let null = Field::new(target.name(), DataType::Null, true);
            let array = Arc::new(arrow_array::NullArray::new(1));
            reservations.push(memory.reserve(arrow_relayout_bound(array.as_ref(), &null, target)?)?);
            Ok(relayout_arrow_column(array, &null, target)?.1)
        }
    }
}

fn align_column(field: &Field, array: &ArrayRef, target: &Field, memory: &Arc<MemoryBudget>,
    reservations: &mut Vec<Arc<MemoryReservation>>) -> Result<ArrayRef> {
    let bound = arrow_relayout_bound(array.as_ref(), field, target)?;
    reservations.push(memory.reserve(bound)?);
    let (physical, child) = relayout_arrow_column(Arc::clone(array), field, target)?;
    if physical.data_type() != target.data_type() { return Err(invalid("Dense union child differs from its canonical layout")); }
    Ok(child)
}

fn copy_children(target: &Field, picks: &mut [(usize, usize)], sources: &[Child], memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    if picks.is_empty() { return Ok(arrow_array::new_empty_array(target.data_type())); }
    let mut arrays = Vec::new();
    let mut reservations = Vec::new();
    align_picks(target, picks, sources, memory, &mut arrays, &mut reservations)?;
    if let [array] = arrays.as_slice() && identity_child(picks, array.len(), reservations.len()) {
        return Ok(Arc::clone(array));
    }
    copy_aligned(target, picks, &arrays, memory)
}

fn align_picks(target: &Field, picks: &mut [(usize, usize)], sources: &[Child], memory: &Arc<MemoryBudget>,
    arrays: &mut Vec<ArrayRef>, reservations: &mut Vec<Arc<MemoryReservation>>) -> Result<()> {
    // At most 128 distinct Arrow tags, plus the synthesized null child.
    let mut positions = [None; 129];
    for (source, _) in picks.iter_mut() {
        let position = positions.get_mut(*source).ok_or_else(|| invalid("Union child index exceeds tag capacity"))?;
        let (slot, fresh) = child_slot(position, arrays.len());
        if fresh {
            arrays.push(aligned_child(sources.get(*source), target, memory, reservations)?);
        }
        *source = slot;
    }
    Ok(())
}

fn copy_aligned(target: &Field, picks: &[(usize, usize)], arrays: &[ArrayRef], memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let base = crate::rows_only::base_charge(target.size(), 0).ok_or_else(overflow)?;
    let bound = picks.iter().try_fold(base, |bytes, &(source, row)| {
        let array = arrays.get(source).ok_or_else(|| invalid("Missing aligned union child"))?;
        let cell = estimate_copy_cell_bytes(target, array.as_ref(), row)?;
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
