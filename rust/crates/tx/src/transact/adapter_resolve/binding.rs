//! Predecessor binding state and the binding create premise.

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binding_step;
pub(super) use binding_step::BindingUnitStatus;
use binding_step::Standing;

pub(super) fn unit_binding_state(view: &View<'_>, rows: &[typed::Row], time: Timestamp, point: Option<rtdb_typed::erase::binding::BindingPoint>)
    -> Result<rtdb_typed::erase::binding::BindingState>
{
    use rtdb_typed::erase::binding::{BindingState, stored_unit};
    let Some(unit) = stored_unit(rows, time.0, point).map_err(|_| invalid_record())? else { return Ok(BindingState::Vacant); };
    match binding_step::standing(binding_unit_state(view, unit)?) {
        Standing::Vacant => Ok(BindingState::Vacant),
        Standing::Freezing => Ok(BindingState::Freezing),
        Standing::Live => Ok(BindingState::Live(unit)),
    }
}

type ProbeBasis = BTreeMap<rtdb_value::coord::DatabaseId, Version>;

/// Reads the requested bindings at one admitted single-log member head.
pub async fn probe_single_log_descendant_bindings(
    head: &HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_catalog::Admission, visibility: &DecisionVisibility,
    bindings: &[rtdb_typed::erase::binding::BindingRef], birth: Version, basis: &ProbeBasis,
) -> Result<Vec<rtdb_typed::erase::binding::DescendantBindingProbe>> {
    use rtdb_typed::erase::binding::{self, DescendantBindingProbe};
    use rtdb_value::{coord::DatabaseId};
    use rtdb_value::cell::{Cell};

    let member = DatabaseId(head.cut().basis.database_id());
    if bindings.iter().any(|binding| {
        binding.intent.descendant() != Some(member) || !visibility.admits_write_label(&binding.place)
    }) {
        return Err(rtdb_value::labels::ProtectedRowUnreadable.into());
    }
    let table = binding::table().table_ref();
    let def = Defined::fresh(binding::definition());
    let (results, _) = super::super::read_until(head, buffers, admission, BTreeSet::new(), |reads| {
        super::super::receipts::lookup_view(reads, head, |view| {
            if let Some(count) = binding_step::answered_unread(view.meta().table(&table).is_some(), bindings.len()) {
                return Ok(vec![DescendantBindingProbe::NotLive; count]);
            }
            all_read(bindings.iter().map(|binding| {
                let key = binding.key();
                let Cell::At(cell) = crate::typed::placer::declared_cell(head, &table, &key) else { return Err(invalid_record()); };
                read_binding_probe(view, &def, binding, &key, cell, birth, basis)
            }))
        })
    }).await?;
    Ok(results)
}


fn read_binding_probe(
    view: &View<'_>, def: &Defined, binding: &rtdb_typed::erase::binding::BindingRef, key: &[u8], cell: u64,
    birth: Version, basis: &ProbeBasis,
) -> Result<rtdb_typed::erase::binding::DescendantBindingProbe> {
    let time = view.cut.system_time;
    let rows = entity_rows(view, def, key)?;
    let state = unit_binding_state(view, &rows, time, Some(binding.point(cell)))?;
    rtdb_typed::erase::binding::descendant_probe(&rows, state, binding, time, birth, basis)
        .map_err(|_| invalid_record())
}

pub(super) fn binding_unit_state(view: &View<'_>, unit: rtdb_typed::erase::binding::BoundUnit) -> Result<BindingUnitStatus> {
    let erased = erased_unit(view, &unit.bytes())?;
    Ok(binding_step::unit_status(erased))
}

pub(in crate::transact) fn require_vacant_unit_binding(
    view: &View<'_>, def: &Defined, id: &EntityId, time: Timestamp) -> Result<()> {
    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
    use rtdb_typed::erase::binding::BindingState;
    match unit_binding_state(view, &entity_rows(view, def, key)?, time, None)? {
        BindingState::Vacant => Ok(()),
        BindingState::Freezing | BindingState::Closed | BindingState::Live(_) => Err(crate::errors::binding_replan()),
    }
}
