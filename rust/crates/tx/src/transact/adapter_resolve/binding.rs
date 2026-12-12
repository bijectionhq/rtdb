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

type ProbeBasis = BTreeMap<rtdb_value::coord::DatabaseId, Version>;

/// Reads the requested bindings at one admitted single-log member head.
pub async fn probe_single_log_descendant_bindings(
    head: &HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_fold_persisted::catalog::Admission, visibility: &DecisionVisibility,
    bindings: &[rtdb_typed::erase::binding::BindingRef], birth: Version, basis: &ProbeBasis,
) -> Result<Vec<rtdb_typed::erase::binding::DescendantBindingProbe>> {
    use rtdb_typed::erase::binding::{self, DescendantBindingProbe};
    use rtdb_value::{cell::Cell, coord::DatabaseId};

    let member = DatabaseId(head.cut().basis.database_id());
    if bindings.iter().any(|binding| {
        binding.intent.descendant() != Some(member) || !visibility.admits_write_label(&binding.place)
    }) {
        return Err(rtdb_value::labels::ProtectedRowUnreadable.into());
    }
    if head.meta.shard_placement().registers_units() {
        return Err(invalid_record());
    }
    let table = binding::table().table_ref();
    let def = Defined::fresh(binding::definition());
    let (results, _) = super::super::read_until(head, buffers, admission, BTreeSet::new(), |reads| {
        super::super::receipts::lookup_view(reads, head, |view| {
            if view.meta().table(&table).is_none() {
                return Ok(vec![DescendantBindingProbe::NotLive; bindings.len()]);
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

/// Reads the binding and unit anchor on an already admitted owner fold bounded by the certified ceiling.
pub async fn probe_descendant_binding_at_owner(
    head: &HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_fold_persisted::catalog::Admission,
    binding: &rtdb_typed::erase::binding::BindingRef, key: &[u8], cell: u64,
    birth: Version, ceiling: Version, basis: &ProbeBasis,
) -> Result<rtdb_typed::erase::binding::DescendantBindingProbe> {
    use rtdb_typed::erase::binding::DescendantBindingProbe;
    use rtdb_value::cell::Cell;

    let table = rtdb_typed::erase::binding::table().table_ref();
    if head.cut().basis.version() > ceiling || head.catalog().frontier() > ceiling || head.meta.table(&table).is_none()
        || !head.meta.shard_placement().registers_units()
        || crate::typed::placer::declared_cell(head, &table, key) != Cell::At(cell)
    {
        return Err(invalid_record());
    }
    let def = Defined::fresh(rtdb_typed::erase::binding::definition());
    let first = BTreeSet::from([ReadKey::Anchor { unit: binding.intent.unit().anchor() }]);
    let (result, _) = super::super::read_until(head, buffers, admission, first, |reads| {
        super::super::receipts::lookup_view(reads, head, |view| {
            let verdict = read_binding_probe(view, &def, binding, key, cell, birth, basis)?;
            if let DescendantBindingProbe::Live { unit, issued, .. } = &verdict {
                if *issued > ceiling {
                    return Err(invalid_record());
                }
                if view.reads.anchor(&unit.anchor())?.is_none() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_UNRETAINED,
                        "The placed binding has no retained anchor at the member cut"));
                }
            }
            Ok(verdict)
        })
    }).await?;
    Ok(result)
}

fn read_binding_probe(
    view: &View<'_>, def: &Defined, binding: &rtdb_typed::erase::binding::BindingRef, key: &[u8], cell: u64,
    birth: Version, basis: &ProbeBasis,
) -> Result<rtdb_typed::erase::binding::DescendantBindingProbe> {
    use rtdb_typed::erase::binding::{BindingState, DescendantBindingProbe, ISSUED};

    let time = view.cut.system_time;
    let rows = entity_rows(view, def, key)?;
    match unit_binding_state(view, &rows, time, Some(binding.point(cell)))? {
        BindingState::Freezing => Ok(DescendantBindingProbe::Freezing),
        BindingState::Live(unit) if unit == binding.intent.unit() => {
            let row = rows.iter().find(|row| row.valid.contains(time.0)).ok_or_else(invalid_record)?;
            let Some(typed::Value::Int64(issued)) = row.columns.get(ISSUED) else { return Err(invalid_record()); };
            let issued = Version(u64::try_from(*issued).map_err(|_| invalid_record())?);
            if issued <= birth {
                return Ok(DescendantBindingProbe::NotLive);
            }
            Ok(DescendantBindingProbe::Live { unit, issued, basis: basis.clone() })
        }
        BindingState::Live(_) | BindingState::Vacant | BindingState::Closed => Ok(DescendantBindingProbe::NotLive),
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
