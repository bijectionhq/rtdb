//! Predecessor claims for a proposed Stage.

#[path = "staged_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The marker and image cursors check the slice bound before reading.")]
mod staged_step;

use super::*;
use rtdb_fold_persisted::history::StagedUnchangedPrefix;
use rtdb_read::filter::SpatialTests;

fn staged_definition<'a>(
    view: &View<'_>, definitions: &'a crate::typed::derive::DefinitionsMap, predicate: &Predicate,
) -> Option<&'a Defined> {
    definitions.get(&predicate.table).filter(|def| prefix_eligible(view, def))
}

fn stage_absence(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, through: u64,
) -> Result<bool> {
    let Some(def) = staged_definition(view, definitions, predicate) else { return Ok(false); };
    let Some(tests) = absence_tests(view, def, predicate, through) else { return Ok(false); };
    Ok(staged_step::all_clear(&sought_rows(view, def, predicate)?, |row| matches!(tests.check(row), Ok(false))))
}

/// The tests of a range whose absence this owner can certify. None where it cannot.
fn absence_tests<'p>(view: &View<'_>, def: &Defined, predicate: &'p Predicate, through: u64) -> Option<SpatialTests<'p>> {
    if !staged_step::absence_range(predicate.has_membership(), || predicate.pinned_keys().is_some())
        || !definition_at_or_before(view, &predicate.table.table_ref(), through)
    {
        return None;
    }
    checked_tests(def, predicate)
}

/// The tests of a predicate that the definition admits.
fn checked_tests<'p>(def: &Defined, predicate: &'p Predicate) -> Option<SpatialTests<'p>> {
    if predicate.check(&def.def).is_err() { return None; }
    let Ok(tests) = SpatialTests::new(predicate) else { return None; };
    Some(tests)
}

fn stage_unchanged(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, since: u64, through: u64,
) -> Result<bool> {
    let Some(def) = staged_definition(view, definitions, predicate) else { return Ok(false); };
    if rtdb_query::judge::judge_step::check_unchanged_basis(through, since).is_err() { return Ok(false); }
    let Some(tests) = checked_tests(def, predicate) else { return Ok(false); };
    let Ok(changes) = place_changes(view, def, predicate, Version(since), view.cut.system_time)? else { return Ok(false); };
    Ok(changes_clear(&changes, &tests, since, through))
}

fn changes_clear(changes: &TableChanges, tests: &SpatialTests<'_>, since: u64, through: u64) -> bool {
    staged_step::review_changes(changes.wholesale.is_some(), changes.expiring.len(), changes.redacted.is_some())
        && staged_step::all_clear(&changes.images, |(at, row)| {
            rtdb_query::judge::judge_step::image_in_window(since, through, at.0)
                .is_some_and(|in_window| !in_window || matches!(tests.check(row), Ok(false)))
        })
}

fn staged_prefix(view: &View<'_>, through: u64, guards: BTreeSet<u32>, absent_guards: BTreeSet<u32>) -> Option<StagedUnchangedPrefix> {
    staged_step::has_certificate(guards.len(), absent_guards.len()).then(|| StagedUnchangedPrefix {
        through, mask: view.head.snapshot().lineage_erasures().read_fingerprint(), guards, absent_guards,
    })
}

/// Whether `guard` is certified as one of absence, and whether it is as one without a change.
fn certified(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, guard: &adapter::Guard, through: u64,
) -> Result<(bool, bool)> {
    match guard {
        adapter::Guard::Absent { predicate } => Ok((stage_absence(view, definitions, predicate, through)?, false)),
        adapter::Guard::Unchanged { predicate, since } =>
            Ok((false, stage_unchanged(view, definitions, predicate, *since, through)?)),
        adapter::Guard::Witnessed { .. } | adapter::Guard::Query(_) | adapter::Guard::Global { .. } => Ok((false, false)),
    }
}

fn guard_number(index: usize) -> Result<u32> { u32::try_from(index).map_err(|_| invalid_record()) }

fn certify_guards(view: &View<'_>, part: &crate::publication::Part) -> Result<Option<StagedUnchangedPrefix>> {
    let (through, definitions) = (view.cut.basis.position(), definitions_arc(view)?);
    let (mut guards, mut absent_guards) = (BTreeSet::new(), BTreeSet::new());
    for (index, guard) in part.guards().enumerate() {
        let (absent, unchanged) = certified(view, &definitions, guard, through)?;
        if absent { absent_guards.insert(guard_number(index)?); }
        if unchanged { guards.insert(guard_number(index)?); }
    }
    Ok(staged_prefix(view, through, guards, absent_guards))
}

fn require_units_open(view: &View<'_>, units: &crate::publication::StageUnits) -> Result<()> {
    // Every unit is asked for first, so one round finds all that have to be looked up. The answers are given below.
    let asked: Vec<_> = units.units().map(|unit| (unit, erased_unit(view, unit))).collect();
    for (unit, read) in asked {
        if let Some(unit) = staged_step::closed_reference(unit, read)? { return Err(Anomaly::erased(unit.clone())); }
    }
    Ok(())
}

impl TransactState {
    /// Read only the definition registry in the first round, since only public non-expiring guards are eligible.
    pub fn staged_guard_reads() -> BTreeSet<ReadKey> { BTreeSet::from([whole_table(cells::definitions_table_ref())]) }

    pub fn check_staged_guards(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, part: &crate::publication::Part,
    ) -> Result<Lookup<Option<StagedUnchangedPrefix>>> {
        crate::transact::receipts::lookup_view(reads, self.head(), |view| certify_guards(view, part))
    }

    /// Local closure markers this owner can judge before installing a Stage.
    pub fn staging_unit_reads(&self, units: &crate::publication::StageUnits) -> BTreeSet<ReadKey> {
        let head = self.head();
        let lineage_keys = head.snapshot().lineage_keys();
        let table = erased_units::marker_table();
        let keys = lineage_keys.table(&table);
        // Order compact IIDs before cloning the table name into each distinct point read.
        let mut ids: Vec<_> = units.units().map(|unit| {
            u128::from_be_bytes(keys.of(&erased_units::marker_id(unit)).0)
        }).collect();
        if staged_step::needs_sort(ids.len()) { ids.sort_unstable(); }
        let mut cursor = 0;
        std::iter::from_fn(|| {
            let (id, end) = staged_step::next_marker(&ids, cursor)?;
            cursor = end;
            Some(crate::transact::db_writer::history_read(&table, rtdb_storage_encoding::id::Iid(id.to_be_bytes())))
        }).collect()
    }

    /// Uses the same folded closures as a typed row decision, at this Stage's held head under `family`, the erases of the
    /// lineage chain. The held head alone does not name an ancestor's erase this member has not resolved.
    pub fn require_staging_units_open(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, units: &crate::publication::StageUnits,
        family: &std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    ) -> Result<Lookup<()>> {
        let head = self.head().with_lineage_erasures(std::sync::Arc::clone(family));
        let head = units.looked_up().map_or_else(|| head.clone(), |own| head.asking(own));
        crate::transact::receipts::lookup_view(reads, &head, |view| require_units_open(view, units))
    }
}

#[cfg(test)]
mod tests {
    use super::staged_step;

    #[test]
    fn a_restricted_stage_needs_the_definition_and_preserves_every_closed_reference() {
        use staged_step::{StageAccess, closed_reference, stage_access};

        assert_eq!(stage_access::<u64, u64>(None, None), StageAccess::Refused);
        assert_eq!(stage_access(Some((3, true)), Some(4)), StageAccess::Refused);
        assert_eq!(stage_access::<_, u64>(Some((3, false)), None), StageAccess::Public);
        assert_eq!(stage_access(Some((3, false)), Some(4)), StageAccess::Check((3, 4)));
        assert_eq!(closed_reference((7, 9), Err(11)), Err(11));
        assert_eq!(closed_reference((7, 9), Ok::<_, u64>(true)), Ok(Some((7, 9))));
        assert_eq!(closed_reference((7, 9), Ok::<_, u64>(false)), Ok(None));
    }

    #[test]
    fn only_a_range_without_membership_can_certify_absence() {
        assert!(!staged_step::absence_range(true, || unreachable!()));
        assert!(!staged_step::absence_range(false, || true));
        assert!(staged_step::absence_range(false, || false));
    }

    #[test]
    fn a_staged_guard_needs_every_image_and_no_hidden_address() {
        assert!(staged_step::review_changes(false, 0, false));
        assert!(!staged_step::review_changes(false, 0, true));
        assert!(!staged_step::review_changes(false, 1, false));
        assert!(!staged_step::review_changes(true, 0, false));
        assert!(staged_step::all_clear::<u64, _>(&[], |_| false));
        assert!(!staged_step::all_clear(&[4, 5, 6], |at| *at != 6));
        assert!(staged_step::all_clear(&[4, 5, 6], |at| *at < 7));
        assert!(staged_step::has_certificate(1, 0));
        assert!(staged_step::has_certificate(0, 1));
        assert!(!staged_step::has_certificate(0, 0));
    }

    #[test]
    fn marker_reads_consume_whole_runs_including_the_final_one() {
        let ids = [0, 0, 1, u128::MAX, u128::MAX];
        assert_eq!(staged_step::next_marker(&[], 0), None);
        assert_eq!(staged_step::next_marker(&ids, 0), Some((0, 2)));
        assert_eq!(staged_step::next_marker(&ids, 2), Some((1, 3)));
        assert_eq!(staged_step::next_marker(&ids, 3), Some((u128::MAX, 5)));
        assert_eq!(staged_step::next_marker(&ids, 5), None);
    }
}
