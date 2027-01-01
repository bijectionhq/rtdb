//! Read selection and the typed predecessor supplied to the judge.

use rtdb_value::error::public;
use super::{*, predecessor_step::{GuardSeek, bounded_expiry, closed_unit, marker_told, seek_of, unless_it_waits}, read_pieces};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predecessor_w41_step;
use rtdb_submit::submit::WitnessError;
use {rtdb_scalar::lookup, rtdb_storage_encoding::walks};
use crate::transact::left_counts::LeftCounts;

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the rows each `absent` guard that pins no `_id` seeks at its places, the change index entries
/// of each `unchanged` guard's places after its basis, and that basis's batch time. Only a guard selecting every place,
/// which admission grants the writer epoch alone, seeks a whole table or its whole change index.
/// What these reads reveal (a family's member places, the rows a change, unit or expiry entry names, the tables an
/// erase reaches) the next round reads.
fn add_guard_rows_keys<S>(
    lineage_keys: &rtdb_keys::lineage::LineageKeys,
    class: &dyn Fn(&TableRef) -> rtdb_storage_encoding::id::PlacementClass,
    request: &super::super::AdapterSubmissionOf<S>,
    guard: &adapter::Guard,
    predicate: &Predicate,
    meta: &rtdb_fold_persisted::history::DbHead,
    keys: &mut BTreeSet<ReadKey>,
) {
    match GuardRows::of(request, guard, predicate) {
        // What the row shows now. The next round reads what changed in it since a basis, if the change index names it.
        GuardRows::Pinned(pinned) => {
            let table = predicate.table.table_ref();
            let placement = class(&table);
            keys.extend(pinned.iter().map(|key| typed_row(lineage_keys, &placement, &table, key, meta.head().system_time)));
        }
        GuardRows::Seek(Some(&(through, _))) => {
            keys.extend(change_keys(predicate, through));
            keys.insert(ReadKey::BatchTime { pos: through });
        }
        GuardRows::Seek(None) => keys.extend(sought_keys(predicate, meta.visibility(&predicate.table.table_ref()))),
        GuardRows::None => {}
    }
}

fn add_guard_read_keys<'a, S>(
    lineage_keys: &rtdb_keys::lineage::LineageKeys,
    class: &dyn Fn(&TableRef) -> rtdb_storage_encoding::id::PlacementClass,
    request: &super::super::AdapterSubmissionOf<S>,
    guard: &'a adapter::Guard,
    meta: &rtdb_fold_persisted::history::DbHead,
    registry: &TableRef,
    seen_changes: &mut BTreeSet<(&'a TableName, &'a BTreeSet<Vec<u8>>, &'a BTreeSet<Vec<u8>>, u64)>,
    seen_def_since: &mut BTreeSet<(&'a TableName, u64)>,
    keys: &mut BTreeSet<ReadKey>,
) {
    if guard.indexed_basis().is_some() { return; }
    let Some(predicate) = guard.predicate() else { return; };
    if let adapter::Guard::Unchanged { since, .. } = guard {
        let after = guard_suffix(request, predicate, *since);
        add_change_reads(lineage_keys, registry, predicate, *since, after, seen_changes, seen_def_since, keys);
    }
    add_guard_rows_keys(lineage_keys, class, request, guard, predicate, meta, keys);
}

fn add_change_reads<'a>(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, registry: &TableRef, predicate: &'a Predicate, since: u64, after: u64,
    seen_changes: &mut BTreeSet<(&'a TableName, &'a BTreeSet<Vec<u8>>, &'a BTreeSet<Vec<u8>>, u64)>,
    seen_def_since: &mut BTreeSet<(&'a TableName, u64)>, keys: &mut BTreeSet<ReadKey>,
) {
    if seen_changes.insert((&predicate.table, &predicate.partition_in, &predicate.partition_prefixes, after)) {
        keys.extend(change_keys(predicate, after));
    }
    if seen_def_since.insert((&predicate.table, since)) {
        keys.insert(ReadKey::BatchTime { pos: since });
        let iid = lineage_keys.binary_iid(registry, &cells::definition_id(&predicate.table));
        keys.insert(ReadKey::Since { table: registry.clone(), iid, since });
    }
}

fn guard_suffix<S>(request: &super::super::AdapterSubmissionOf<S>, predicate: &Predicate, since: u64) -> u64 {
    if request.staged_unchanged.is_empty() { return since; }
    view_step::guard_suffix(since, request.staged_unchanged.get(&(predicate.clone(), since)).map(|(through, _)| *through))
}

fn reusable_guard(guard: &adapter::Guard, latest: u64) -> bool {
    match guard {
        adapter::Guard::Unchanged { since, .. } => view_step::registry_covers(*since, latest),
        adapter::Guard::Absent { .. } | adapter::Guard::Global { .. } => true,
        adapter::Guard::Witnessed { .. } | adapter::Guard::Query(_) => false,
    }
}

fn add_submission_reads(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &dyn Fn(&TableRef) -> rtdb_storage_encoding::id::PlacementClass,
    submit: &adapter::Submit, time: Timestamp, keys: &mut BTreeSet<ReadKey>,
) {
    submit.visit_rows(|table, key| {
        let table = table.table_ref();
        keys.insert(typed_row(lineage_keys, &class(&table), &table, key, time));
    });
    let marker = erased_units::marker_table_ref();
    submit.visit_put_units(|unit| {
        let digest = rtdb_storage_encoding::key_id::KeyId::of(unit).0;
        keys.insert(super::super::db_writer::history_read(marker, lineage_keys.binary_iid(marker, &digest)));
    });
}

fn registry_covers_guards(
    submit: &adapter::Submit, meta: &rtdb_fold_persisted::history::DbHead, snapshot: Option<&rtdb_fold_persisted::snapshot::Snapshot>,
) -> bool {
    snapshot.and_then(|snap| crate::typed::derive::cached_registry_parts(meta, snap))
        .is_some_and(|cached| submit.all_guards().all(|guard| reusable_guard(guard, cached.max_version)))
}

pub(in crate::transact) fn read_keys<S: std::borrow::Borrow<adapter::Submit>>(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &dyn Fn(&TableRef) -> rtdb_storage_encoding::id::PlacementClass, request: &super::super::AdapterSubmissionOf<S>,
    meta: &rtdb_fold_persisted::history::DbHead, snapshot: Option<&rtdb_fold_persisted::snapshot::Snapshot>, keys: &mut BTreeSet<ReadKey>,
) {
    let submit = request.submit.borrow();
    let registry = cells::definitions();
    if !registry_covers_guards(submit, meta, snapshot) {
        keys.insert(whole_table(&registry));
    }
    add_submission_reads(lineage_keys, class, submit, meta.head().system_time, keys);
    let mut seen_changes = BTreeSet::new();
    let mut seen_def_since = BTreeSet::new();
    for guard in submit.all_guards() {
        add_guard_read_keys(
            lineage_keys, class, request, guard, meta, &registry, &mut seen_changes, &mut seen_def_since, keys,
        );
    }
}

/// Current versions needed in addition to change history, using the resolved destinations for indexed guards.
/// Stage excludes matches over the whole Present tail, including future starts. At a commit
/// no earlier than the read, both a commit match and a moved endpoint lie in that tail.
/// A revalidated absence can therefore fill the shared predicate slot. Preserve
/// Unchanged's ordinary seek: even nonmatches can bind receipt erasure units.
enum GuardRows<'a> {
    None,
    Pinned(BTreeSet<Vec<u8>>),
    Seek(Option<&'a (u64, [u8; 32])>),
}

impl<'a> GuardRows<'a> {
    fn of<S>(request: &'a super::super::AdapterSubmissionOf<S>, guard: &adapter::Guard, predicate: &Predicate) -> Self {
        let prefix = match guard {
            // The entries of its unit cost less than the changes of every place.
            adapter::Guard::Absent { .. } => request.staged_absent.get(predicate),
            adapter::Guard::Unchanged { .. } if predicate.valid.is_present() => None,
            adapter::Guard::Unchanged { .. } | adapter::Guard::Witnessed { .. }
            | adapter::Guard::Query(_) | adapter::Guard::Global { .. } => return Self::None,
        };
        predicate.pinned_keys().map_or(Self::Seek(prefix), Self::Pinned)
    }
}

fn range(table: &TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Seek { table: table.clone(), lo, hi }
}

fn key_range(table: &TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Keys { table: table.clone(), lo, hi }
}

impl GuardSeek {
    pub(super) fn of(predicate: &Predicate, visibility: Option<&ScopeTagColumn>) -> Self {
        let filter = predicate.row_filter();
        let posting = filter.and_then(rtdb_read::filter::sought::sought_posting).map(|posting| posting.digest());
        let ends = bounded_expiry(filter.and_then(rtdb_read::filter::sought::expiry_range));
        seek_of(visibility.is_some(), posting, ends, predicate.every_place())
    }
}

/// The first seeks of an `absent` guard's rows ([`GuardSeek`]): the entries of the required unit; the expiry index at each
/// place and family; or each explicit place's rows and each family's member places, or the whole table.
pub(super) fn sought_keys(predicate: &Predicate, visibility: Option<&ScopeTagColumn>) -> Vec<ReadKey> {
    let name = &predicate.table;
    match GuardSeek::of(predicate, visibility) {
        GuardSeek::Units(unit) => vec![key_range(&Index::Units.of(name), index::digest_entries(&unit))],
        GuardSeek::Expires(from, to) => {
            let expires = Index::Expires.of(name);
            PartitionSeeks::of(predicate).expiry_ranges(from, Some(to)).into_iter().map(|entries| key_range(&expires, entries)).collect()
        }
        GuardSeek::Places => {
            let table = name.table_ref();
            let seeks = PartitionSeeks::of(predicate);
            let places = Index::Places.of(name);
            seeks.row_ranges(std::iter::empty()).into_iter().map(|rows| range(&table, rows))
                .chain(seeks.family_ranges().into_iter().map(|family| key_range(&places, family)))
                .collect()
        }
    }
}

/// The change index entries of a predicate's places after `since` ([`PartitionSeeks::change_ranges`]): each explicit
/// place's from `since + 1`, each family's whole and, for every place, the whole index, the entries at or below `since`
/// dropped once read.
pub(super) fn change_keys(predicate: &Predicate, since: u64) -> Vec<ReadKey> {
    let changes = Index::Changes.of(&predicate.table);
    PartitionSeeks::change_ranges_of(predicate, since).into_iter().map(|entries| key_range(&changes, entries)).collect()
}

/// The adapter's view of the decision's head, including trailing control records after the last batch.
pub(super) fn head(view: &View<'_>) -> Head {
    let applied = view.cut.frontier(view.head.applied_version());
    Head {
        cut: LogCut { log: LogId::of(view.cut.basis.database), through: applied },
        time: view.cut.predecessor_time(),
    }
}

/// The predecessor a submission resolves against, read once from the prefetched view: the definitions, the visible
/// versions of every row it names, the rows each `absent` guard seeks at its places, the changes at each `unchanged`
/// guard's places, the versions its erases reach, whether an erase closed each unit a row it puts or reads carries,
/// and its receipt.
/// What the judge asks a predecessor for and the reads of the decision can lack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::transact) enum Piece { Rows, ExpiryEntries, Changes, Coverage }

impl std::fmt::Display for Piece {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Rows => "rows",
            Self::ExpiryEntries => "expiry entries",
            Self::Changes => "changes",
            Self::Coverage => "index coverage",
        })
    }
}

struct PlaceChangeEntry {
    partition_in: BTreeSet<Vec<u8>>,
    partition_prefixes: BTreeSet<Vec<u8>>,
    result: std::result::Result<TableChanges, ChangeError>,
}

pub(super) struct ViewPredecessor<'view, 'reads> {
    view: &'view View<'reads>,
    pub(super) global_through: Version,
    family_erasures: std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    head: Head,
    key: RetryIdentity,
    definitions: crate::typed::derive::DefinitionsMap,
    label_columns: BTreeMap<TableName, String>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    /// The columns that a row of `rows` does not tell. Only an erase takes such a row.
    unread_cells: BTreeMap<(TableName, Vec<u8>), BTreeSet<String>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    pub(super) unique_counts: BTreeMap<UniqueRead, u64>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    place_changes: BTreeMap<TableName, BTreeMap<Version, Vec<PlaceChangeEntry>>>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
    witnesses: BTreeMap<Vec<u8>, WitnessCheck>,
    answers: BTreeMap<(Vec<u8>, [u8; 32]), WitnessCheck>,
    unit_versions: Vec<UnitVersion>,
    /// How many more versions than `unit_versions` holds a row has that carry an erased unit.
    unnamed_versions: BTreeMap<(TableName, Vec<u8>), usize>,
    /// The ends of the rows of `unit_versions`.
    row_ends: BTreeMap<(TableName, Vec<u8>), rtdb_submit::submit::RowEnds>,
    /// Each unit read, with whether an erase at or before the head closed it.
    erased: BTreeMap<Vec<u8>, bool>,
    /// The units that only a page of the closed units knows. The page is being fetched. The caller hears of it only where the judge
    /// comes to such a unit, which is after the rights and the guards: a filter admits few units that no erase closed.
    not_known: BTreeSet<Vec<u8>>,
    /// Coverage at the decision basis for each new projection a define names.
    coverage: BTreeMap<(TableName, [u8; 32]), SectionCoverage>,
    has_open_ancestor: bool,
    /// The first piece that the judge asked for in this round and that was not read.
    pub(super) lacking: std::sync::OnceLock<(Piece, TableName)>,
    /// The refusal of the unit of [`Self::not_known`] that the judge came to in this round.
    pub(super) awaited: std::sync::OnceLock<Anomaly>,
}

/// Those of `keys` that a guard or a put still has to read. A row that an erase read without a cell (`lacks`) is one of them: the
/// guard would find a null where a value is that nobody can tell.
fn still_unread<K: Ord, R, L>(keys: BTreeSet<K>, rows: &BTreeMap<K, R>, lacks: &BTreeMap<K, L>) -> Vec<K> {
    keys.into_iter().filter(|key| view_step::row_needs_read(rows.contains_key(key), lacks.contains_key(key))).collect()
}

#[cfg(test)]
mod read_tests {
    use super::*;

    #[test]
    fn staged_changes_keep_their_prefix_and_place_hits_skip_erase_probes() {
        use view_step::{ChangeRead::*, change_read_step, place_match_step};
        assert_eq!(change_read_step(Some(7), false, || panic!(), || panic!()), Predicate(Some(7)));
        assert_eq!(change_read_step(None::<u8>, false, || true, || panic!()), Reuse);
        assert_eq!(change_read_step(None::<u8>, false, || false, || true), Places);
        assert_eq!(change_read_step(None::<u8>, false, || false, || false), Predicate(None));
        assert_eq!(change_read_step(None::<u8>, true, || false, || panic!()), Predicate(None));
        assert!(!place_match_step(false, || panic!()));
        assert!(!place_match_step(true, || false));
        assert!(place_match_step(true, || true));
    }

    #[test]
    fn sharing_requires_complete_absence_of_erased_rows() {
        use view_step::share_changes_step;
        let clear = || Ok::<Option<u8>, ()>(None);
        assert!(share_changes_step(false, clear));
        assert!(!share_changes_step(true, clear));
        assert!(!share_changes_step(false, || Ok::<_, ()>(Some(1))));
        assert!(!share_changes_step(false, || Err::<Option<u8>, _>(())));
    }

    /// Unrun. The rows of an erase are read ahead of the guards inside an arm. Row 2 does not tell a cell, and a guard of the arm asks
    /// for rows 1 to 3.
    #[test]
    fn a_guard_reads_a_row_again_that_an_erase_read_without_a_cell() {
        let (rows, lacks) = (BTreeMap::from([(1, "whole"), (2, "without a cell")]), BTreeMap::from([(2, "amount")]));
        assert_eq!(still_unread([1, 2, 3].into(), &rows, &lacks), [2, 3]);
    }
}

/// `None` where the answer needs a unit that only a page of the closed units knows.
fn if_known<T>(read: Result<T>) -> Result<Option<T>> {
    unless_it_waits(read, |error: &Anomaly| error.code.is(&rtdb_domain::errors::ERASES_NOT_KNOWN))
}

impl<'view, 'reads> ViewPredecessor<'view, 'reads> {
    fn empty<S>(
        view: &'view View<'reads>, key: RetryIdentity, request: &super::super::AdapterSubmissionOf<S>,
        predecessor_through: Option<Version>,
    ) -> Self {
        let mut head = head(view);
        head.cut.through = Version(view_step::predecessor_through_max(
            head.cut.through.0,
            predecessor_through.map(|v| v.0),
        ));
        Self {
            view,
            global_through: head.cut.through,
            family_erasures: view.head.snapshot().lineage_erasures().clone(),
            head, key,
            definitions: crate::typed::derive::DefinitionsMap::default(), label_columns: BTreeMap::new(), rows: BTreeMap::new(), unread_cells: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            unique_counts: BTreeMap::new(), sought: BTreeMap::new(),
            place_changes: BTreeMap::new(), changes: BTreeMap::new(), indexed_guards: BTreeMap::new(), witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), unnamed_versions: BTreeMap::new(), erased: BTreeMap::new(), not_known: BTreeSet::new(),
            coverage: BTreeMap::new(), row_ends: Default::default(),
            has_open_ancestor: view_step::open_ancestor_flag(view.meta().ancestors().is_empty(), request.closed_ancestors),
            lacking: Default::default(), awaited: Default::default(),
        }
    }

    fn read_erasure(&mut self, submit: &adapter::Submit, assigned: Option<Timestamp>) -> Result<()> {
        let view = self.view;
        if submit.erases() {
            let found = erasure::unit_versions(view, &self.definitions, submit)?;
            self.unit_versions = found.versions;
            self.unnamed_versions = found.beyond;
            self.row_ends = found.ends;
            let erased = self.unit_versions.iter().map(|version| (version.table.clone(), version.key.clone())).collect();
            self.read_erased_rows(erased, assigned)?;
        }
        Ok(())
    }

    fn read_closed_units(predecessor: &mut Self, submit: &adapter::Submit) -> Result<()> {
        let view = predecessor.view;
        let read_units = predecessor.rows.values().flatten().flat_map(|row| row.units.iter().cloned());
        let unique_units: BTreeSet<Vec<u8>> = submit.put_units().into_iter().chain(read_units)
            .filter(|unit| !predecessor.erased.contains_key(unit)).collect();
        let closed_units = all_read(unique_units.into_iter().map(|unit| {
            let closed = if_known(erased_unit(view, &unit))?;
            Ok((unit, closed))
        }))?;
        for (unit, closed) in closed_units {
            match closed {
                Some(closed) => { predecessor.erased.insert(unit, closed); }
                None => { predecessor.not_known.insert(unit); }
            }
        }
        Ok(())
    }

    pub(super) fn read<S: std::borrow::Borrow<adapter::Submit>>(
        view: &'view View<'reads>, key: RetryIdentity, request: &super::super::AdapterSubmissionOf<S>, assigned: Option<Timestamp>,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        predecessor_through: Option<Version>,
    ) -> Result<Self> {
        let submit = request.submit.borrow();
        let mut predecessor = Self::empty(view, key, request, predecessor_through);
        predecessor.definitions = definitions_arc(view)?;
        if submit.index_activation().is_some() {
            predecessor.coverage = definition_coverage(view, &predecessor.definitions, submit)?;
            return Ok(predecessor);
        }
        let Some(assigned) = assigned else { return Ok(predecessor) };
        let assigned = assigned_in_window(submit, assigned);
        Self::read_assigned_state(&mut predecessor, request, assigned, answer_replays)?;
        Ok(predecessor)
    }

    fn read_assigned_state<S: std::borrow::Borrow<adapter::Submit>>(
        predecessor: &mut Self,
        request: &super::super::AdapterSubmissionOf<S>,
        assigned: Option<Timestamp>,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<()> {
        let submit = request.submit.borrow();
        let view = predecessor.view;
        if view.meta().has_visibility_history() {
            predecessor.label_columns = predecessor.definitions.iter().filter_map(|(table, _)| {
                let visibility = view.meta().visibility(&table.table_ref())?;
                Some((table.clone(), visibility.column.clone()))
            }).collect();
        }
        predecessor.coverage = definition_coverage(view, &predecessor.definitions, submit)?;
        predecessor.read_guards(request, submit.all_guards(), assigned, answer_replays, submit.rows())?;
        predecessor.read_erasure(submit, assigned)?;
        Self::read_closed_units(predecessor, submit)?;
        Ok(())
    }

    fn read_answer_guard<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        dependency: &rtdb_read::query_witness::QueryWitness,
        assigned: Option<Timestamp>,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<()> {
        let key = dependency.cache_key();
        if self.answers.contains_key(&key) { return Ok(()); }
        let result = self.check_answer_entry(request, &key, assigned, answer_replays)?;
        self.answers.insert(key, result);
        Ok(())
    }

    fn check_answer_entry<S>(
        &self,
        request: &super::super::AdapterSubmissionOf<S>,
        key: &(Vec<u8>, [u8; 32]),
        assigned: Option<Timestamp>,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<WitnessCheck> {
        match request.answers.get(key) {
            Some(Ok(answer)) => self.check_saved_answer(request, key, assigned, answer, answer_replays),
            Some(Err(error)) => witness_error(error, assigned.is_some()),
            None => Ok(WitnessCheck::Invalid),
        }
    }

    fn check_saved_answer<S>(
        &self, request: &super::super::AdapterSubmissionOf<S>, key: &(Vec<u8>, [u8; 32]),
        assigned: Option<Timestamp>, answer: &QueryReplay,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<WitnessCheck> {
        let Some(time) = assigned else { return Ok(WitnessCheck::Invalid); };
        if request.answer_floor.passed(answer.witness().cut().basis.position()) { return Ok(WitnessCheck::Invalid); }
        answer_changed(
            self.view, &self.definitions, answer, request.visibility.read_scope(), time,
            answer_replays.map(|replays| (replays, key)),
        )
    }

    fn read_witnessed_guard<S>(&mut self, request: &super::super::AdapterSubmissionOf<S>, sealed: &Vec<u8>) -> Result<()> {
        if self.witnesses.contains_key(sealed) { return Ok(()); }
        let result = match request.witnesses.get(sealed) {
            Some(Ok(witness)) => witnessed_changes(self.view, &self.definitions, witness, request.visibility.read_scope(), None)?,
            Some(Err(error)) => witness_error(error, true)?,
            None => WitnessCheck::Invalid,
        };
        self.witnesses.insert(sealed.clone(), result);
        Ok(())
    }

    fn resolve_indexed_predicate<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        def: &Defined,
        predicate: &Predicate,
        since: Option<Version>,
        assigned: Option<Timestamp>,
    ) -> Result<Option<Predicate>> {
        use std::collections::btree_map::Entry;
        if assigned.is_none() || predicate.check_read(&def.def).is_err() { return Ok(None); }
        let selection = match self.indexed_guards.entry((predicate.clone(), since)) {
            Entry::Occupied(slot) => slot.into_mut(),
            Entry::Vacant(slot) => slot.insert(indexed_guard_selection(
                self.view, &self.definitions, predicate, since, request.visibility.read_scope(),
            )?),
        };
        Ok(selected_predicate(selection))
    }

    fn read_predicate_guard<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        guard: &adapter::Guard,
        assigned: Option<Timestamp>,
        ids: &mut BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        let definitions = self.definitions.clone();
        let Some((predicate, def)) = defined_guard(guard, &definitions) else { return Ok(()); };
        let resolved;
        let predicate = if let Some((indexed, since)) = guard.indexed_basis() {
            let Some(data) = self.resolve_indexed_predicate(request, def, indexed, since, assigned)? else { return Ok(()); };
            resolved = data;
            &resolved
        } else { predicate };
        self.read_guard_rows(request, guard, def, predicate, ids)?;
        self.read_guard_unchanged(request, guard, def, predicate, assigned)
    }

    fn read_guard_rows<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        guard: &adapter::Guard,
        def: &Defined,
        predicate: &Predicate,
        ids: &mut BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        let view = self.view;
        match GuardRows::of(request, guard, predicate) {
            GuardRows::Pinned(pinned) => ids.extend(pinned.into_iter().map(|key| (predicate.table.clone(), key))),
            GuardRows::Seek(prefix) => if !self.sought.contains_key(predicate) {
                let rows = staged_absence_rows(view, def, predicate, prefix)?;
                self.sought.insert(predicate.clone(), rows);
            },
            GuardRows::None => {}
        }
        Ok(())
    }

    fn read_guard_unchanged<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        guard: &adapter::Guard,
        def: &Defined,
        predicate: &Predicate,
        assigned: Option<Timestamp>,
    ) -> Result<()> {
        // The judge refuses a batch outside its window before it asks a guard.
        let (adapter::Guard::Unchanged { since, .. }, Some(commit)) = (guard, assigned) else { return Ok(()) };
        let since = Version(*since);
        let prefix = if request.staged_unchanged.is_empty() {
            None
        } else {
            request.staged_unchanged.get(&(predicate.clone(), since.0))
        };
        self.read_unchanged_changes(def, predicate, since, prefix, commit)
    }

    fn cached_place_change(&self, predicate: &Predicate, since: Version) -> Option<&PlaceChangeEntry> {
        self.place_changes.get(&predicate.table)?.get(&since)?.iter().find(|entry| {
            view_step::place_match_step(entry.partition_in == predicate.partition_in, || {
                entry.partition_prefixes == predicate.partition_prefixes
            })
        })
    }

    fn can_share_changes(&self, predicate: &Predicate) -> bool {
        let table = predicate.table.table_ref();
        let erasures = self.view.head.snapshot().lineage_erasures();
        view_step::share_changes_step(erasures.table(&table).is_some(), || {
            erasures.named_rows(&table, |_| true)
        })
    }

    fn change_target<'a>(
        &self, def: &Defined, predicate: &Predicate, since: Version, prefix: Option<&'a (u64, [u8; 32])>,
    ) -> view_step::ChangeRead<&'a (u64, [u8; 32])> {
        view_step::change_read_step(
            prefix, def.def.expires, || self.cached_place_change(predicate, since).is_some(), || self.can_share_changes(predicate),
        )
    }

    fn remember_changes(&mut self, predicate: &Predicate, since: Version, result: std::result::Result<TableChanges, ChangeError>) {
        let entries = self.place_changes.entry(predicate.table.clone()).or_default()
            .entry(since).or_insert_with(|| Vec::with_capacity(1));
        entries.push(PlaceChangeEntry {
            partition_in: predicate.partition_in.clone(),
            partition_prefixes: predicate.partition_prefixes.clone(),
            result,
        });
    }

    fn read_unchanged_changes(
        &mut self, def: &Defined, predicate: &Predicate, since: Version, prefix: Option<&(u64, [u8; 32])>, commit: Timestamp,
    ) -> Result<()> {
        use std::collections::btree_map::Entry;
        use view_step::ChangeRead;
        let target = self.change_target(def, predicate, since, prefix);
        let view = self.view;
        let through = self.head.cut.through;
        let read = |prefix| read_change_window(view, def, predicate, since, through, prefix, commit);
        match target {
            ChangeRead::Reuse => {}
            ChangeRead::Places => {
                let result = read(None)?;
                self.remember_changes(predicate, since, result);
            }
            ChangeRead::Predicate(held) => {
                if let Entry::Vacant(slot) = self.changes.entry((predicate.clone(), since)) {
                    slot.insert(read(held)?);
                }
            }
        }
        Ok(())
    }

    fn read_guards<'guard, S>(
        &mut self, request: &super::super::AdapterSubmissionOf<S>, guards: impl IntoIterator<Item = &'guard adapter::Guard>,
        assigned: Option<Timestamp>, answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        mut ids: BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        for guard in guards {
            match guard {
                adapter::Guard::Query(dependency) => {
                    self.read_answer_guard(request, dependency, assigned, answer_replays)?;
                }
                adapter::Guard::Witnessed { sealed } => {
                    self.read_witnessed_guard(request, sealed)?;
                }
                _ => {
                    self.read_predicate_guard(request, guard, assigned, &mut ids)?;
                }
            }
        }
        self.read_rows(ids, assigned)
    }

    /// Reads those of `keys`, the rows of an erase, that are not read yet. What else the submission names was read before, and
    /// refused where a cell of it does not decode. A row that only an erase takes is read without such a cell.
    fn read_erased_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        let view = self.view;
        let read = all_read(keys.into_iter().filter(|key| !self.rows.contains_key(key)).filter_map(|key| {
            let defined = self.definitions.get(&key.0)?;
            Some(erased_rows(view, defined, &key.1).map(|read| (key, read)))
        }))?;
        let whole = self.install_erased_rows(read);
        self.read_rows(whole, assigned)
    }

    fn install_erased_rows(
        &mut self, read: Vec<((TableName, Vec<u8>), (Vec<typed::Row>, BTreeSet<String>))>,
    ) -> BTreeSet<(TableName, Vec<u8>)> {
        let mut whole = BTreeSet::new();
        for (key, (rows, lacks)) in read {
            if lacks.is_empty() { whole.insert(key); continue; }
            self.unread_cells.insert(key.clone(), lacks);
            self.rows.insert(key, rows);
        }
        whole
    }

    /// What the rows that `writes` erase at `at` leave counted wrong, because they do not tell a cell.
    pub(super) fn left_counts(&self, writes: &[adapter::Write], at: Timestamp) -> LeftCounts {
        let mut left = LeftCounts::default();
        for write in writes {
            let adapter::Write::Erase { table, key, ends_visible: true, .. } = write else { continue };
            let row = (table.clone(), key.clone());
            let (Some(lacks), Some(defined)) = (self.unread_cells.get(&row), self.definitions.get(table)) else { continue };
            let expires = self.rows.get(&row).and_then(|rows| rows.iter().find(|row| row.valid.contains(at.0))).and_then(|row| row.expires);
            left.row(table, rtdb_query::judge::stays_charged(defined, lacks), rtdb_query::judge::goes_uncounted(defined, lacks, expires, at.0));
        }
        left
    }

    fn read_one_row_with_expiry(
        &self, table: TableName, id: Vec<u8>, assigned: Option<Timestamp>,
    ) -> Result<(TableName, Vec<u8>, Vec<typed::Row>, Option<rtdb_index::projection::VersionId>)> {
        let def = self.definitions.get(&table).ok_or_else(invalid_record)?;
        let rows = entity_rows(self.view, def, &id)?;
        let expiry = match assigned.filter(|time| needs_expiry_event(def, &rows, *time)) {
            Some(time) => Some(expired_event(self.view, &table.table_ref(), &id, time)?.ok_or_else(invalid_record)?.version),
            None => None,
        };
        Ok((table, id, rows, expiry))
    }

    /// Reads those of `keys` that are not read yet, each with the version that a fold of its expiry at `assigned` names. A cell that
    /// no reader decodes refuses the read.
    fn read_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        let missing_ids: Vec<_> = still_unread(keys, &self.rows, &self.unread_cells).into_iter()
            .filter(|key| self.definitions.contains_key(&key.0)).collect();
        let loaded_rows = all_read(missing_ids.into_iter().map(|(table, id)| self.read_one_row_with_expiry(table, id, assigned)))?;
        for (table, id, rows, expiry) in loaded_rows {
            if let Some(version) = expiry {
                self.expiry_versions.insert((table.clone(), id.clone()), version);
            }
            self.rows.insert((table, id), rows);
        }
        Ok(())
    }

    fn now(&self) -> i64 { read_pieces::clock(self.head.time.map(|time: Timestamp| time.0)) }

    /// Read the judge's missing bound rows at the same predecessor. Each round must add evidence.
    pub(super) fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>) -> Result<()> {
        read_bound_rows(view, &self.definitions, keys, &mut self.rows)
    }

}

impl rtdb_query::erase::ErasedUnits for ViewPredecessor<'_, '_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        read_pieces::closed(&self.erased, &self.not_known, &unit.to_vec(), || self.awaits(), super::super::db_writer::need_reads)
    }
}

/// Adds to `rows` the bound rows at `keys` it lacks. A round that adds none could not settle, so it is refused.
pub(super) fn read_bound_rows(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, keys: Vec<(TableName, Vec<u8>)>,
    rows: &mut BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
) -> Result<()> {
    let fresh: Vec<(TableName, Vec<u8>)> = keys.into_iter().filter(|key| !rows.contains_key(key)).collect();
    if fresh.is_empty() {
        return Err(invalid_record());
    }
    let read = all_read(fresh.into_iter().map(|(table, key)| {
        let defined = definitions.get(&table).ok_or_else(invalid_record)?;
        let found = entity_rows(view, defined, &key)?;
        Ok(((table, key), found))
    }))?;
    rows.extend(read);
    Ok(())
}

/// Whether an erase at or before the view's head closed `unit`: an erase ledger of the fork family names it, a shard's
/// ledger holds it, or its marker row holds a version.
pub(in crate::transact) fn erased_unit(view: &View<'_>, unit: &[u8]) -> Result<bool> {
    let digest = rtdb_storage_encoding::key_id::KeyId::of(unit).0;
    let in_family = view.head.snapshot().closes_one([digest]);
    closed_unit(in_family, || {
        let marker = erased_units::marker_table_ref();
        let iid = view.head.snapshot().lineage_keys().binary_iid(marker, &digest);
        let events = view.reads.point(marker, iid)?;
        Ok(walks::find(events.iter(), |event: &StoredEvent| marker_told(&event.operation)))
    })
}

impl ViewPredecessor<'_, '_> {
    /// Notes what was not read, for the answer of the decision.
    fn lacks(&self, piece: Piece, table: &TableName) {
        self.lacking.get_or_init(|| (piece, table.clone()));
    }

    /// Notes that the judge came to a unit that has to be looked up, and answers with the refusal of it.
    fn awaits(&self) -> Anomaly {
        self.awaited.get_or_init(rtdb_erase_ledger::erase_ledger::unit_not_known).clone()
    }

}

fn needs_expiry_event(def: &Defined, rows: &[typed::Row], time: Timestamp) -> bool {
    rtdb_typed_index::index_projection::expiry_fold_projections(def, time.0).next().is_some()
        && rows.iter().any(|row| view_step::expiry_fold_row_matches(row.valid.contains(time.0), row.live_at(time.0)))
}

fn read_change_window(
    view: &View<'_>, def: &Defined, predicate: &Predicate, since: Version, through: Version,
    prefix: Option<&(u64, [u8; 32])>, commit: Timestamp,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    if view_step::unchanged_guard_available(since.0, through.0) {
        staged_place_changes(view, def, predicate, since, prefix, commit)
    } else {
        Ok(Err(ChangeError::Unavailable))
    }
}

fn selected_predicate(selection: &std::result::Result<IndexedGuardSelection, IndexedGuardError>) -> Option<Predicate> {
    match selection {
        Ok(selected) => selected.data.clone(),
        Err(_selection_error) => None,
    }
}

fn defined_guard<'a, 'd>(
    guard: &'a adapter::Guard, definitions: &'d crate::typed::derive::DefinitionsMap,
) -> Option<(&'a Predicate, &'d Defined)> {
    let predicate = guard.predicate()?;
    Some((predicate, definitions.get(&predicate.table)?))
}

fn assigned_in_window(submit: &adapter::Submit, time: Timestamp) -> Option<Timestamp> {
    submit.within.is_none_or(|within| within.judge(time).is_ok()).then_some(time)
}

fn witness_error(error: &Anomaly, assigned: bool) -> Result<WitnessCheck> {
    if view_step::propagate_witness(assigned, error.has_detail(public::INVALID_READ_WITNESS)) {
        return Err(error.clone());
    }
    Ok(WitnessCheck::unopened(error))
}

fn check_series_blocks(
    blocks: &rtdb_fold_persisted::persisted::timeseries_store::Blocks,
    cut: rtdb_fold_persisted::persisted::timeseries_store::AdmittedCut, first: i64, last: i64,
    admits: &dyn Fn(&rtdb_schema::instant::Sample) -> bool,
) -> std::result::Result<(), Refusal> {
    for block in blocks.iter().filter(|block| {
        predecessor_w41_step::is_asked(block.created_at.0, cut.version().0, block.overlaps_time(first, last))
    }) {
        // The judge has no budget to refuse with: a refusal here would answer for the labels.
        let samples = block.samples(|_| Ok(())).map_err(|_| Refusal::EvidenceUnavailable)?;
        check_series_samples(&samples, first, last, |i| block.retractions.at(cut).hides(i), admits)?;
    }
    Ok(())
}

fn check_series_samples(
    samples: &[rtdb_schema::instant::Sample], first: i64, last: i64,
    hidden: impl Fn(u32) -> bool, admits: &dyn Fn(&rtdb_schema::instant::Sample) -> bool,
) -> std::result::Result<(), Refusal> {
    let start = samples.partition_point(|sample| sample.at_micros < first);
    let end = samples.partition_point(|sample| sample.at_micros <= last);
    for (i, sample) in samples.iter().enumerate().take(end).skip(start) {
        if view_step::series_sample_visible_and_blocked(hidden(i as u32), admits(sample)) {
            return Err(Refusal::ProtectedRowUnreadable);
        }
    }
    Ok(())
}

impl Predecessor for ViewPredecessor<'_, '_> {
    fn require_series_labels(
        &self, edit: &rtdb_series::instant::Edit, admits: &dyn Fn(&rtdb_schema::instant::Sample) -> bool,
    ) -> std::result::Result<(), Refusal> {
        use rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey;
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let Some((first, last)) = edit.op.extent() else { return Ok(()); };
        let manifest = self.view.meta().instant_series();
        let cut = manifest.check_retained_version(self.head.cut.through).map_err(|_| Refusal::EvidenceUnavailable)?;
        let Some(store) = manifest.series_store(&key) else { return Ok(()); };
        check_series_blocks(store.blocks(), cut, first, last, admits)?;
        Ok(())
    }

    fn global_generation(&self, record: &rtdb_submit::submit::GlobalRef) -> Option<Version> {
        self.view.meta().global_generation_at(record, self.global_through)
    }

    fn global_guard_ordinal(&self, index: usize) -> Option<usize> {
        // The deciding view judges the assembled Submit, including all manifest parts at Publish.
        Some(index)
    }

    fn head(&self) -> Head {
        self.head
    }

    fn label_column(&self, table: &TableName) -> Option<&str> {
        lookup::at(&self.label_columns, table).map(|name: &String| name.as_str())
    }

    fn receipt(&self, principal: &[u8; 32], key: &RetryIdentity) -> std::result::Result<Option<RetainedReceipt<adapter::Recorded>>, Refusal> {
        if rtdb_submit::submit::receipt_key(principal, key) != self.key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(None)
    }

    fn definition(&self, table: &TableName) -> std::result::Result<Option<&Defined>, Refusal> {
        Ok(self.definitions.get(table))
    }

    fn row(&self, table: &TableName, id: &[u8]) -> std::result::Result<Option<typed::Row>, Refusal> {
        let now = self.now();
        Ok(walks::find(self.versions(table, id)?.iter(), |row: &typed::Row| walks::run_where(row.valid.contains(now), || row.clone())))
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        read_pieces::of_table(self.definitions.contains_key(table), &self.rows, &(table.clone(), id.to_vec()), || self.lacks(Piece::Rows, table))
            .map(Cow::Borrowed)
    }

    fn unread_cells(&self, table: &TableName, key: &[u8]) -> Option<&BTreeSet<String>> {
        self.unread_cells.get(&(table.clone(), key.to_vec()))
    }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> std::result::Result<rtdb_index::projection::VersionId, Refusal> {
        read_pieces::piece(&self.expiry_versions, &(table.clone(), key.to_vec()), || self.lacks(Piece::ExpiryEntries, table)).copied()
    }

    fn unique_holders(&self, read: &UniqueRead) -> std::result::Result<u64, Refusal> {
        read_pieces::holders(&self.unique_counts, read, || BTreeSet::from([read.clone()]))
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> std::result::Result<Vec<Cow<'_, typed::Row>>, Refusal> {
        let pinned = predicate.pinned_keys().map(|keys| keys.into_iter().map(|key| (table.clone(), key)).collect::<Vec<_>>());
        let defined = self.definitions.contains_key(table);
        read_pieces::seen(defined, pinned, &self.rows, predicate, &self.sought, || self.lacks(Piece::Rows, table))
            .map(|rows| rows.into_iter().map(Cow::Borrowed).collect())
    }

    fn changes(&self, predicate: &Predicate, after: Version) -> std::result::Result<&TableChanges, ChangeError> {
        if let Some(entry) = self.cached_place_change(predicate, after) {
            return entry.result.as_ref().map_err(|error| *error);
        }
        read_pieces::changes(&self.changes, &(predicate.clone(), after), || self.lacks(Piece::Changes, &predicate.table))
    }

    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> std::result::Result<&IndexedGuardSelection, IndexedGuardError> {
        read_pieces::selection(&self.indexed_guards, &(predicate.clone(), since), || self.lacks(Piece::Changes, &predicate.table))
    }

    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> std::result::Result<Option<Version>, WitnessError> {
        witness_line::witnessed(self.witnesses.get(sealed), time, self.head.cut.through)
    }

    fn answer_conflict(&self, dependency: &rtdb_read::query_witness::QueryWitness, _: Timestamp) -> std::result::Result<Option<Version>, WitnessError> {
        witness_line::answered(self.answers.get(&dependency.cache_key()))
    }

    fn unit_versions(&self) -> std::result::Result<&[UnitVersion], Refusal> {
        Ok(&self.unit_versions)
    }

    fn unnamed_versions(&self, table: &TableName, key: &[u8]) -> usize {
        read_pieces::counted(&self.unnamed_versions, &(table.clone(), key.to_vec()))
    }

    fn row_ends(&self, table: &TableName, key: &[u8]) -> std::result::Result<rtdb_submit::submit::RowEnds, Refusal> {
        self.row_ends.get(&(table.clone(), key.to_vec())).cloned().ok_or(Refusal::EvidenceUnavailable)
    }

    fn erases_in_parts(&self) -> bool { true }

    fn has_open_ancestor(&self) -> bool { self.has_open_ancestor }

    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> std::result::Result<SectionCoverage, Refusal> {
        read_pieces::piece(&self.coverage, &(table.clone(), *identity), || self.lacks(Piece::Coverage, table)).copied()
    }

}

fn named_stage<'a>(
    defined: &'a Defined, condition: &adapter::UniqueCondition, time: Timestamp,
) -> Option<&'a typed::StagedIndex> {
    let stage = defined.live_staged(time.0).find(|stage| stage.index.name == condition.index)?;
    view_step::staged_unique_index_eligible(
        defined.def.index(&condition.index).is_some(),
        matches!(stage.index.kind, rtdb_schema::model::IndexKind::Ordered { .. }),
    ).then_some(stage)
}

fn collect_one_unique_condition_keys<'a>(
    view: &View<'_>,
    definitions: &crate::typed::derive::DefinitionsMap,
    condition: &'a adapter::UniqueCondition,
    keys: &mut BTreeSet<(&'a TableName, [u8; 32], u64)>,
) {
    let Some(defined) = definitions.get(&condition.table) else { return };
    let Some(staged) = named_stage(defined, condition, view.cut.system_time) else { return };
    let generation = coverage_generation(view, &condition.table);
    keys.extend(
        rtdb_typed_index::index_projection::staged_projections(&defined.def, staged)
            .map(|projection| (&condition.table, projection.identity(), generation)),
    );
}

fn collect_unique_condition_coverage_keys<'a>(
    view: &View<'_>,
    definitions: &crate::typed::derive::DefinitionsMap,
    submit: &'a adapter::Submit,
    keys: &mut BTreeSet<(&'a TableName, [u8; 32], u64)>,
) {
    let direct = submit.all_ops().filter_map(|op| match op {
        adapter::Mutation::RequireUnique(condition) => Some(condition),
        _ => None,
    });
    for condition in direct {
        collect_one_unique_condition_keys(view, definitions, condition, keys);
    }
}

fn activating_definition<'a>(
    definitions: &'a crate::typed::derive::DefinitionsMap, submit: &adapter::Submit,
) -> Result<Option<&'a Defined>> {
    let Some(work) = submit.index_activation() else { return Ok(None); };
    let Some(current) = definitions.get(&work.table) else { return Ok(None); };
    let Some(first) = current.staged.first() else { return Ok(None); };
    Ok((first.activation(&work.table)? == *work).then_some(current))
}

fn coverage_generation(view: &View<'_>, table: &TableName) -> u64 {
    view.meta().definition_at_version(&table.table_ref(), view.cut.basis.version()).map_or(0, |definition| definition.generation)
}

/// Reads coverage at the decision basis for the new projections of either definition arm.
fn definition_coverage(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, submit: &adapter::Submit,
) -> Result<BTreeMap<(TableName, [u8; 32]), SectionCoverage>> {
    let mut keys = BTreeSet::new();
    collect_unique_condition_coverage_keys(view, definitions, submit, &mut keys);
    if let Some(current) = activating_definition(definitions, submit)? {
        let table = &current.def.table;
        let generation = coverage_generation(view, table);
        for stage in &current.staged {
            for projection in rtdb_typed_index::index_projection::staged_projections(&current.def, stage) {
                keys.insert((table, projection.identity(), generation));
            }
        }
    }
    let answers = all_read(keys.into_iter().map(|(table, identity, generation)| {
        let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;
        Ok(((table.clone(), identity), coverage.counts()))
    }))?;
    Ok(answers.into_iter().collect())
}

/// Every typed table's definition at the head, the escrowed bounds' tables (SHARD-v2 R59) included.
pub(in crate::transact) fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, Defined>> {
    definitions_arc(view).map(|defs| defs.to_btreemap())
}

#[derive(Default)]
struct CachedDefinitions(std::sync::OnceLock<(u64, crate::typed::derive::DefinitionsMap)>);

/// Cached variant of [`definitions`]: shares the decoded `sys.definitions` map across commits
/// via [`crate::typed::derive::cached_registry`] while `sys.definitions` is unchanged, falling
/// back to the snapshot-local memo and full decode when needed.
pub(in crate::transact) fn definitions_arc(view: &View<'_>) -> Result<crate::typed::derive::DefinitionsMap> {
    let registry = cells::definitions();
    if !view_step::definitions_cache_eligible(view.cut == view.head.cut(), view.reads.cut() == view.head.cut()) {
        return read_definitions(view, view.cut, &registry);
    }
    if let Some(cached) = crate::typed::derive::cached_registry(view.head) {
        return Ok(cached.definitions);
    }
    snapshot_definitions(view, &registry)
}

fn snapshot_definitions(view: &View<'_>, registry: &TableRef) -> Result<crate::typed::derive::DefinitionsMap> {
    let generation = view.meta().table(registry).map_or(0, |definition| definition.generation);
    let slot = view.head.snapshot().memo(CachedDefinitions::default);
    if let Some((held, map)) = slot.0.get() && view_step::definitions_cache_hit(true, *held, generation) {
        return Ok(map.clone());
    }
    let rows = view.reads.range(registry, &[], &[])?;
    let (user, max_version, max_system_time) = decode_registry_rows_with_bounds(view, view.cut, registry, rows)?;
    let stored = crate::typed::derive::store_cached_registry(
        &view.head.meta, view.head.snapshot(), max_version, max_system_time, std::sync::Arc::new(user),
    );
    slot.0.get_or_init(|| (generation, stored.definitions.clone()));
    Ok(stored.definitions)
}

fn read_definitions(view: &View<'_>, cut: Cut, registry: &TableRef) -> Result<crate::typed::derive::DefinitionsMap> {
    let rows = view.reads.range(registry, &[], &[])?;
    decode_definitions_from_rows(view, cut, registry, rows)
        .map(|user| crate::typed::derive::DefinitionsMap::from_user(std::sync::Arc::new(user)))
}

fn cached_at(view: &View<'_>, cut: Cut) -> Option<crate::typed::derive::DefinitionsMap> {
    let head = view.head.cut();
    if view.reads.cut() != head { return None; }
    let cached = crate::typed::derive::cached_registry(view.head)?;
    view_step::cache_at(
        cut.basis.database_id() == head.basis.database_id(), cut.basis.position(), cached.max_version,
        cut.system_time.0, cached.max_system_time.0,
    ).then_some(cached.definitions)
}

pub(super) fn definitions_at(view: &View<'_>, cut: Cut) -> Result<crate::typed::derive::DefinitionsMap> {
    if let Some(definitions) = cached_at(view, cut) { return Ok(definitions); }
    read_definitions(view, cut, &cells::definitions())
}

fn registry_definition(view: &View<'_>, cut: Cut, registry: &TableRef, events: &[StoredEvent]) -> Result<Option<Defined>> {
    let history = unmasked(view, registry, events);
    let event = history.iter().find(|event| view_step::definition_event_visible(cut == view.cut, event_after(event, cut)));
    let Some(StoredOperation::Put(stored)) = event.map(|event| &event.operation) else { return Ok(None); };
    cells::decode_definition(stored).map(Some)
}

fn decode_registry_rows_with_bounds(
    view: &View<'_>,
    cut: Cut,
    registry: &TableRef,
    rows: &[(Vec<u8>, Vec<StoredEvent>)],
) -> Result<(BTreeMap<TableName, Defined>, u64, Timestamp)> {
    let mut definitions = BTreeMap::new();
    let mut max_version = 0u64;
    let mut max_system_time = Timestamp::MIN;
    for (_, events) in rows {
        for event in events {
            max_version = rtdb_tx_derive::record_effect::newest_version(max_version, event);
            max_system_time = max_system_time.max(event.system_from);
        }
        let Some(defined) = registry_definition(view, cut, registry, events)? else { continue; };
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok((definitions, max_version, max_system_time))
}

fn decode_definitions_from_rows(
    view: &View<'_>,
    cut: Cut,
    registry: &TableRef,
    rows: &[(Vec<u8>, Vec<StoredEvent>)],
) -> Result<BTreeMap<TableName, Defined>> {
    let mut definitions = BTreeMap::new();
    for (_, events) in rows {
        let history = unmasked(view, registry, events);
        let Some(StoredOperation::Put(stored)) = history.iter()
            .find(|event| view_step::definition_event_visible(cut == view.cut, event_after(event, cut))).map(|event| &event.operation) else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}
