//! Predecessor claims for a proposed Stage.

use super::*;

impl TransactState {
    /// Read only the definition registry in the first round, since only public non-expiring guards are eligible.
    pub fn staged_guard_reads() -> BTreeSet<ReadKey> { BTreeSet::from([whole_table(&cells::definitions())]) }

    pub fn check_staged_guards(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, part: &crate::publication::Part,
    ) -> Result<Lookup<Option<rtdb_fold_persisted::history::StagedUnchangedPrefix>>> {
        use rtdb_fold_persisted::history::StagedUnchangedPrefix;
        crate::transact::receipts::lookup_view(reads, self.head(), self.record_facts(), |view| {
            let through = view.cut.basis.position();
            let definitions = definitions(view)?;
            let mut guards = BTreeSet::new();
            let mut absent_guards = BTreeSet::new();
            for (index, guard) in part.guards().enumerate() {
                if let adapter::Guard::Absent { predicate } = guard {
                    let Some(def) = definitions.get(&predicate.table).filter(|def| prefix_eligible(view, def)) else { continue; };
                    if !predicate.has_membership() && predicate.pinned_keys().is_none()
                        && definition_at_or_before(view, &predicate.table.table_ref(), through)
                        && predicate.check(&def.def).is_ok()
                        && !sought_rows(view, def, predicate)?.iter().any(|row| predicate.matches(row))
                    {
                        absent_guards.insert(u32::try_from(index).map_err(|_| invalid_record())?);
                    }
                    continue;
                }
                let adapter::Guard::Unchanged { predicate, since } = guard else { continue; };
                let Some(def) = definitions.get(&predicate.table).filter(|def| prefix_eligible(view, def)) else { continue; };
                if *since > through || predicate.check(&def.def).is_err() { continue; }
                if let Ok(changes) = place_changes(view, def, predicate, Version(*since))?
                    && changes.wholesale.is_none()
                    && changes.expiring.is_empty()
                    && changes.images.iter().all(|(at, row)| at.0 <= through && (at.0 <= *since || !predicate.matches(row)))
                {
                    guards.insert(u32::try_from(index).map_err(|_| invalid_record())?);
                }
            }
            Ok((!guards.is_empty() || !absent_guards.is_empty()).then(|| StagedUnchangedPrefix {
                through, mask: view.head.snapshot().lineage_erasures().read_fingerprint(), guards, absent_guards,
            }))
        })
    }

    /// Local closure markers and any binding anchors this owner can judge before installing a Stage.
    pub fn staging_unit_reads(&self, units: &crate::publication::StageUnits) -> BTreeSet<ReadKey> {
        let head = self.head();
        let lineage_keys = head.snapshot().lineage_keys();
        let table = erased_units::marker_table();
        units.units().map(|unit| point(lineage_keys, &table, &erased_units::marker_id(unit)))
            .chain(local_staged_binding_proposals(head.meta.shard_placement(), units)
                .map(|unit| ReadKey::Anchor { unit: unit.anchor() }))
            .collect()
    }

    /// Uses the same folded closures as a typed row decision, at this Stage's held head.
    pub fn require_staging_units_open(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, units: &crate::publication::StageUnits,
    ) -> Result<Lookup<()>> {
        crate::transact::receipts::lookup_view(reads, self.head(), self.record_facts(), |view| {
            let mut closed = None;
            for unit in local_staged_binding_proposals(view.meta().shard_placement(), units) {
                match binding_unit_state(view, unit)? {
                    BindingUnitStatus::Open => {}
                    BindingUnitStatus::Freezing => return Err(crate::errors::binding_replan()),
                    BindingUnitStatus::Closed => { closed.get_or_insert(unit); }
                }
            }
            if let Some(unit) = closed { return Err(Anomaly::erased(unit.bytes())); }
            for unit in units.units() {
                if view.meta().shard_placement().mark_fold_state().placed_from() != 0
                    && rtdb_typed::erase::binding::BoundUnit::from_bytes(unit)
                        .is_some_and(|unit| units.binding_proposals.contains(&unit))
                {
                    continue;
                }
                if erased_unit(view, unit)? { return Err(Anomaly::erased(unit.clone())); }
            }
            Ok(())
        })
    }
}

/// Before the first Place, Home holds every anchor. Placed Stage checks its anchors on the ordered attach path.
fn local_staged_binding_proposals<'a>(
    placement: &rtdb_fold_persisted::history::ShardPlacement, units: &'a crate::publication::StageUnits,
) -> impl Iterator<Item = rtdb_typed::erase::binding::BoundUnit> + 'a {
    let local = placement.registers_units() && placement.mark_fold_state().placed_from() == 0;
    units.binding_proposals.iter().copied().filter(move |_| local)
}
