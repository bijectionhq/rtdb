//! Predecessor binding state and the binding create premise.

use super::*;
use rtdb_typed_model::erase::binding::{BindingRef, BindingState, DescendantBindingProbe};

pub(super) fn unit_binding_state(view: &View<'_>, rows: &[typed::Row], time: Timestamp, point: Option<rtdb_typed_model::erase::binding::BindingPoint>)
    -> Result<BindingState>
{
    use rtdb_typed_model::erase::binding::stored_unit;
    let Some(unit) = stored_unit(rows, time.0, point).map_err(|_| invalid_record())? else { return Ok(BindingState::Vacant); };
    predecessor_step::binding_evidence(binding_unit_state(view, unit), BindingState::Live(unit), BindingState::Vacant)
}

type ProbeBasis = BTreeMap<rtdb_value::coord::DatabaseId, Version>;

/// Reads the requested bindings at one admitted single-log member head.
pub async fn probe_single_log_descendant_bindings(
    head: &HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_catalog::Admission, visibility: &DecisionScope,
    bindings: &[BindingRef], birth: Version, basis: &ProbeBasis,
) -> Result<Vec<DescendantBindingProbe>> {
    use rtdb_typed_model::erase::binding;
    use rtdb_domain::cell::Cell;

    let member = u128::from_be_bytes(head.cut().basis.database_id());
    if bindings.iter().any(|binding| {
        !predecessor_step::probe_allowed(
            binding.intent.descendant().map(|id| u128::from_be_bytes(id.0)),
            member,
            visibility.admits_write_label(&binding.place),
        )
    }) {
        return Err(rtdb_domain::scope::ProtectedRowUnreadable.into());
    }
    let table = binding::table().table_ref();
    let def = Defined::fresh(rtdb_typed_model::erase::binding::definition());
    let (results, _) = super::super::read_until(head, buffers, admission, BTreeSet::new(), |reads| {
        super::super::receipts::lookup_view(reads, head, |view| {
            if let Some(count) = predecessor_step::missing_probes(view.meta().table(&table).is_some(), bindings.len()) {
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
    view: &View<'_>, def: &Defined, binding: &BindingRef, key: &[u8], cell: u64,
    birth: Version, basis: &ProbeBasis,
) -> Result<DescendantBindingProbe> {
    let time = view.cut.system_time;
    let rows = entity_rows(view, def, key)?;
    let state = unit_binding_state(view, &rows, time, Some(binding.point(cell)))?;
    probe_at_cut(&rows, state, binding, view.cut, birth, basis)
}

fn probe_at_cut(
    rows: &[typed::Row], state: BindingState, binding: &BindingRef, cut: Cut, birth: Version, basis: &ProbeBasis,
) -> Result<DescendantBindingProbe> {
    let answer = rtdb_typed_model::erase::binding::descendant_probe(rows, state, binding, cut.system_time, birth, basis)
        .map_err(|_| invalid_record())?;
    if let DescendantBindingProbe::Live { issued, basis, .. } = &answer {
        let local = basis.get(&cut.basis.database).map(|mark| mark.0);
        if !predecessor_step::live_probe(birth.0, issued.0, cut.basis.position(), local) {
            return Err(invalid_record());
        }
    }
    Ok(answer)
}

pub(super) fn binding_unit_state(view: &View<'_>, unit: rtdb_typed_model::erase::binding::BoundUnit) -> Result<BindingUnitStatus> {
    predecessor_step::binding_status(erased_unit(view, &unit.bytes()))
}

pub(in crate::transact) fn require_vacant_unit_binding(
    view: &View<'_>, def: &Defined, id: &EntityId, time: Timestamp) -> Result<()> {
    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
    match unit_binding_state(view, &entity_rows(view, def, key)?, time, None)? {
        BindingState::Vacant => Ok(()),
        BindingState::Freezing | BindingState::Closed | BindingState::Live(_) => Err(crate::errors::binding_replan()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::erase::binding::{BindingIntent, BoundUnit};
    use rtdb_value::coord::{Cut as Basis, DatabaseId};

    #[test]
    fn a_future_issuance_invalidates_the_entire_probe_batch() {
        let cut = Cut { basis: Basis::new([2; 16], 9), system_time: Timestamp(100) };
        let unit = BoundUnit::new_dated(4, 0, [6; 10]).unwrap();
        let binding = BindingRef {
            place: vec![1], subject: [3; 32], intent: BindingIntent::Adopt { unit, descendant: cut.basis.database },
        };
        let probe = |issued, basis: &ProbeBasis| {
            let rows = [binding.live_row(unit, issued)];
            probe_at_cut(&rows, BindingState::Live(unit), &binding, cut, Version(7), basis)
        };
        let foreign = DatabaseId([5; 16]);
        let mut basis = ProbeBasis::from([(foreign, Version(100))]);
        assert_eq!(probe(7, &basis).unwrap(), DescendantBindingProbe::NotLive);
        assert_eq!(probe(8, &basis).unwrap(), DescendantBindingProbe::Live { unit, issued: Version(8), basis: basis.clone() });
        basis.insert(cut.basis.database, Version(9));
        assert_eq!(probe(9, &basis).unwrap(), DescendantBindingProbe::Live { unit, issued: Version(9), basis: basis.clone() });
        let batch = all_read([8, 10, 9].into_iter().map(|issued| probe(issued, &basis)));
        assert_eq!(batch.unwrap_err().code, crate::errors::INVALID_RESOLVED_TRANSACTION);
        basis.insert(cut.basis.database, Version(10));
        assert_eq!(probe(8, &basis).unwrap_err().code, crate::errors::INVALID_RESOLVED_TRANSACTION);
    }
}
