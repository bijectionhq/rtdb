//! Predecessor binding state and the binding create premise.

use super::*;

pub(super) fn unit_binding_state(view: &View<'_>, rows: &[typed::Row], time: Timestamp, point: Option<rtdb_typed::erase::binding::BindingPoint>)
    -> Result<rtdb_typed::erase::binding::BindingState>
{
    use rtdb_typed::erase::binding::{BindingState, stored_unit};
    let Some(unit) = stored_unit(rows, time.0, point).map_err(|_| invalid_record())? else { return Ok(BindingState::Vacant); };
    match binding_unit_state(view, unit)? {
        BindingUnitStatus::Closed => Ok(BindingState::Vacant),
        BindingUnitStatus::Freezing => Ok(BindingState::Freezing),
        BindingUnitStatus::Open => Ok(BindingState::Live(unit)),
    }
}

pub(super) enum BindingUnitStatus { Open, Freezing, Closed }

pub(super) fn binding_unit_state(view: &View<'_>, unit: rtdb_typed::erase::binding::BoundUnit) -> Result<BindingUnitStatus> {
    let placement = view.meta().shard_placement();
    if placement.registers_units() {
        let key = unit.anchor();
        let digest = key.digest().0;
        let family = view.head.snapshot().lineage_erasures();
        if family.closes(&digest) || placement.is_unit_erased(&digest) {
            return Ok(BindingUnitStatus::Closed);
        }
        if let Some(anchor) = view.reads.anchor(&key)? {
            if anchor.closed.is_some() { return Ok(BindingUnitStatus::Closed); }
            if anchor.erasing.is_some() { return Ok(BindingUnitStatus::Freezing); }
        }
    } else if erased_unit(view, &unit.bytes())? {
        return Ok(BindingUnitStatus::Closed);
    }
    Ok(BindingUnitStatus::Open)
}

pub(in crate::transact) fn require_vacant_unit_binding(view: &View<'_>, id: &EntityId, time: Timestamp) -> Result<()> {
    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
    use rtdb_typed::erase::binding::BindingState;
    let def = Defined::fresh(rtdb_typed::erase::binding::definition());
    match unit_binding_state(view, &entity_rows(view, &def, key)?, time, None)? {
        BindingState::Vacant => Ok(()),
        BindingState::Freezing | BindingState::Closed | BindingState::Live(_) => Err(crate::errors::binding_replan()),
    }
}

/// A create share checks the binding owner's own row again before it folds, including on X6 resend.
pub(in crate::transact) fn check_binding_copy(view: &View<'_>, effects: &[Effect], time: Timestamp) -> Result<()> {
    use rtdb_typed::erase::binding;

    let table = binding::table().table_ref();
    let mut created = BTreeSet::new();
    for effect in effects {
        let Effect::Put { table: target, cells, .. } = effect else { continue; };
        if *target != table { continue; }
        let Some(Value::Binary(key)) = cells.get("_id") else { return Err(invalid_record()); };
        if !created.insert(key) {
            return Err(binding_copy_conflict());
        }
        let def = Defined::fresh(binding::definition());
        let rows = entity_rows(view, &def, key)?;
        let placement = view.meta().shard_placement();
        let family = view.head.snapshot().lineage_erasures();
        check_binding_copy_vacancy(&rows, time, |digest| placement.is_unit_erased(digest) || family.closes(digest))?;
    }
    Ok(())
}

pub(super) fn check_binding_copy_vacancy(
    rows: &[typed::Row], time: Timestamp, closes: impl FnOnce(&[u8; 32]) -> bool,
) -> Result<()> {
    use rtdb_typed::erase::binding::stored_unit;

    let incumbent = stored_unit(rows, time.0, None).map_err(|_| invalid_record())?;
    if incumbent.is_some_and(|unit| !closes(&unit.anchor().digest().0)) {
        return Err(binding_copy_conflict());
    }
    Ok(())
}

fn binding_copy_conflict() -> Anomaly {
    Anomaly::from_code(crate::errors::BINDING_PREMISE, "A committed binding create has an occupied predecessor")
}
