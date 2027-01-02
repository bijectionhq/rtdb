//! Read selection and the typed predecessor supplied to the judge.

use rtdb_value::error::public;
use super::{*, predecessor_step::{GuardSeek, bounded_expiry, closed_unit, marker_told, seek_of, unless_it_waits}, read_pieces};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predecessor_w41_step;
use rtdb_submit::submit::WitnessError;
use rtdb_storage_encoding::walks;
use crate::transact::left_counts::LeftCounts;

/// Placement belongs to the captured catalog, independent of the lifetime of a temporary table name.
type PlacementOf<'catalog> = dyn Fn(&TableRef) -> &'catalog rtdb_storage_encoding::id::PlacementClass + 'catalog;

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the rows each `absent` guard that pins no `_id` seeks at its places, the change index entries
/// of each `unchanged` guard's places after its basis, and that basis's batch time. Only a guard selecting every place,
/// which admission grants the writer epoch alone, seeks a whole table or its whole change index.
/// What these reads reveal (a family's member places, the rows a change, unit or expiry entry names, the tables an
/// erase reaches) the next round reads.
fn add_guard_rows_keys<S>(
    lineage_keys: &rtdb_keys::lineage::LineageKeys,
    class: &PlacementOf<'_>,
    request: &super::super::AdapterSubmissionOf<S>,
    guard: &adapter::Guard,
    predicate: &Predicate,
    meta: &rtdb_fold_persisted::history::DbHead,
    keys: &mut BTreeSet<ReadKey>,
) {
    match GuardRows::of(request, guard, predicate) {
        // What the row shows now. The next round reads what changed in it since a basis, if the change index names it.
        GuardRows::SinglePinned(key) => {
            let table = predicate.table.table_ref();
            let placement = class(&table);
            keys.insert(typed_row(lineage_keys, &placement, &table, &key, meta.head().system_time));
        }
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
    class: &PlacementOf<'_>,
    request: &super::super::AdapterSubmissionOf<S>,
    guard: &'a adapter::Guard,
    meta: &rtdb_fold_persisted::history::DbHead,
    registry: &TableRef,
    seen_changes: &mut Vec<(&'a TableName, &'a BTreeSet<Vec<u8>>, &'a BTreeSet<Vec<u8>>, u64)>,
    seen_def_since: &mut Vec<(&'a TableName, u64)>,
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
    seen_changes: &mut Vec<(&'a TableName, &'a BTreeSet<Vec<u8>>, &'a BTreeSet<Vec<u8>>, u64)>,
    seen_def_since: &mut Vec<(&'a TableName, u64)>, keys: &mut BTreeSet<ReadKey>,
) {
    let change_key = (&predicate.table, &predicate.partition_in, &predicate.partition_prefixes, after);
    if !seen_changes.contains(&change_key) {
        seen_changes.push(change_key);
        keys.extend(change_keys(predicate, after));
    }
    let def_key = (&predicate.table, since);
    if !seen_def_since.contains(&def_key) {
        seen_def_since.push(def_key);
        keys.insert(ReadKey::BatchTime { pos: since });
        let iid = rtdb_fold_persisted::typed_definition::with_definition_id(&predicate.table, |id| {
            lineage_keys.binary_iid(registry, id)
        });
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
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &PlacementOf<'_>,
    submit: &adapter::Submit, time: Timestamp, keys: &mut BTreeSet<ReadKey>,
) {
    let mut last_table: Option<(TableName, TableRef)> = None;
    submit.visit_rows(|table, key| {
        let table_ref = match &mut last_table {
            Some((prev, cached)) if prev == table => cached,
            slot => {
                let (_, cached) = slot.insert((table.clone(), table.table_ref()));
                cached
            }
        };
        keys.insert(typed_row(lineage_keys, &class(table_ref), table_ref, key, time));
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
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &PlacementOf<'_>, request: &super::super::AdapterSubmissionOf<S>,
    meta: &rtdb_fold_persisted::history::DbHead, snapshot: Option<&rtdb_fold_persisted::snapshot::Snapshot>, keys: &mut BTreeSet<ReadKey>,
) {
    let submit = request.submit.borrow();
    let registry = cells::definitions_table_ref();
    if !registry_covers_guards(submit, meta, snapshot) {
        keys.insert(whole_table(registry));
    }
    add_submission_reads(lineage_keys, class, submit, meta.head().system_time, keys);
    let mut seen_changes = Vec::new();
    let mut seen_def_since = Vec::new();
    for guard in submit.all_guards() {
        add_guard_read_keys(
            lineage_keys, class, request, guard, meta, registry, &mut seen_changes, &mut seen_def_since, keys,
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
    SinglePinned(Vec<u8>),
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
        if let Some(key) = predicate.single_pinned_key() {
            return Self::SinglePinned(key);
        }
        predicate.pinned_keys().map_or(Self::Seek(prefix), Self::Pinned)
    }
}

fn range(table: TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Seek { table, lo, hi }
}

fn key_range(table: TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Keys { table, lo, hi }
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
pub(super) fn sought_keys<'p>(predicate: &'p Predicate, visibility: Option<&ScopeTagColumn>) -> impl Iterator<Item = ReadKey> + 'p {
    let name = &predicate.table;
    let table_ref = name.table_ref();
    let (one, expiry) = match GuardSeek::of(predicate, visibility) {
        GuardSeek::Units(unit) => (Some(key_range(Index::Units.of(name), index::digest_entries(&unit))), None),
        GuardSeek::Places if predicate.every_place() => (Some(range(table_ref.clone(), index::whole_range())), None),
        GuardSeek::Places => (None, None),
        GuardSeek::Expires(from, to) => (None, Some((from, to))),
    };
    let named = one.is_none().then_some(predicate);
    let expires_table = (named.is_some() && expiry.is_some() && (!predicate.partition_in.is_empty() || !predicate.partition_prefixes.is_empty()))
        .then(|| Index::Expires.of(name));
    let places_table = (named.is_some() && expiry.is_none() && !predicate.partition_prefixes.is_empty())
        .then(|| Index::Places.of(name));
    let listed_expires = expires_table.clone();
    let listed = named.into_iter().flat_map(|predicate| &predicate.partition_in).map(move |place| match expiry {
        Some((from, to)) => key_range(listed_expires.clone().unwrap_or_else(|| Index::Expires.of(name)), index::expiring_at(place, from, Some(to))),
        None => range(table_ref.clone(), rtdb_query::sections::index_seek::place_rows(place)),
    });
    let families = named.into_iter().flat_map(|predicate| &predicate.partition_prefixes).map(move |family| {
        let target_ref = if expiry.is_some() {
            expires_table.clone().unwrap_or_else(|| Index::Expires.of(name))
        } else {
            places_table.clone().unwrap_or_else(|| Index::Places.of(name))
        };
        key_range(target_ref, index::prefix_entries(family))
    });
    one.into_iter().chain(listed).chain(families)
}

/// The change index entries of a predicate's places after `since` ([`PartitionSeeks::change_ranges`]): each explicit
/// place's from `since + 1`, each family's whole and, for every place, the whole index, the entries at or below `since`
/// dropped once read.
pub(super) fn change_ranges(predicate: &Predicate, since: u64) -> impl Iterator<Item = KeyRange> {
    let whole = predicate.every_place().then(index::whole_range);
    let listed = predicate.partition_in.iter().map(move |place| index::changed_after(place, since));
    let families = predicate.partition_prefixes.iter().map(|family| index::prefix_entries(family));
    whole.into_iter().chain(listed).chain(families)
}

pub(super) fn change_keys(predicate: &Predicate, since: u64) -> impl Iterator<Item = ReadKey> {
    let changes_table = Index::Changes.of(&predicate.table);
    change_ranges(predicate, since).map(move |entries| key_range(changes_table.clone(), entries))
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

enum CachedPlaceScope {
    Single(Vec<u8>),
    Multi {
        partition_in: BTreeSet<Vec<u8>>,
        partition_prefixes: BTreeSet<Vec<u8>>,
    },
}

impl CachedPlaceScope {
    fn from_predicate(predicate: &Predicate) -> Self {
        if predicate.partition_in.len() == 1 && predicate.partition_prefixes.is_empty()
            && let Some(place) = predicate.partition_in.first()
        {
            return Self::Single(place.clone());
        }
        Self::Multi {
            partition_in: predicate.partition_in.clone(),
            partition_prefixes: predicate.partition_prefixes.clone(),
        }
    }

    fn matches(&self, predicate: &Predicate) -> bool {
        match self {
            Self::Single(place) => view_step::place_match_step(
                predicate.partition_in.len() == 1 && predicate.partition_in.first() == Some(place),
                || predicate.partition_prefixes.is_empty(),
            ),
            Self::Multi { partition_in, partition_prefixes } => view_step::place_match_step(
                *partition_in == predicate.partition_in,
                || *partition_prefixes == predicate.partition_prefixes,
            ),
        }
    }
}

struct PlaceChangeEntry {
    table: TableName,
    since: Version,
    scope: CachedPlaceScope,
    result: std::result::Result<TableChanges, ChangeError>,
}

type GuardSelection = std::result::Result<IndexedGuardSelection, IndexedGuardError>;

/// A selection belongs to its registry basis. Both the data seeks and the judge borrow it.
#[derive(Default)]
struct IndexedSelections {
    by_basis: BTreeMap<Option<Version>, BTreeMap<Predicate, GuardSelection>>,
}

impl IndexedSelections {
    fn resolve(
        &mut self, predicate: &Predicate, since: Option<Version>, select: impl FnOnce() -> Result<GuardSelection>,
    ) -> Result<Option<&Predicate>> {
        let held = self.by_basis.entry(since).or_default();
        if !held.contains_key(predicate) {
            let selection = select()?;
            held.insert(predicate.clone(), selection);
        }
        let selection = held.get(predicate).ok_or_else(invalid_record)?;
        Ok(selection.as_ref().ok().and_then(|selected| selected.data.as_ref()))
    }

    fn selection(
        &self, predicate: &Predicate, since: Option<Version>, lacks: impl FnOnce(),
    ) -> std::result::Result<&IndexedGuardSelection, IndexedGuardError> {
        static EMPTY: BTreeMap<Predicate, GuardSelection> = BTreeMap::new();
        read_pieces::selection(self.by_basis.get(&since).unwrap_or(&EMPTY), predicate, lacks)
    }
}

pub(super) struct ViewPredecessor<'view, 'reads> {
    view: &'view View<'reads>,
    pub(super) global_through: Version,
    head: Head,
    key: RetryIdentity,
    definitions: crate::typed::derive::DefinitionsMap,
    label_columns: BTreeMap<(&'view str, &'view str), &'view str>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    /// The columns that a row of `rows` does not tell. Only an erase takes such a row.
    unread_cells: BTreeMap<(TableName, Vec<u8>), BTreeSet<String>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    pub(super) unique_counts: BTreeMap<UniqueRead, u64>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    place_changes: Vec<PlaceChangeEntry>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: IndexedSelections,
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

/// A guard must read even a known row if an erase left a cell untold.
fn still_unread<K: Ord, R, L>(key: &K, rows: &BTreeMap<K, R>, lacks: &BTreeMap<K, L>) -> bool {
    view_step::row_needs_read(rows.contains_key(key), lacks.contains_key(key))
}

#[cfg(test)]
mod read_tests {
    use super::*;

    #[test]
    fn indexed_guards_borrow_one_selection_per_basis_and_keep_refusals_distinct_from_misses() {
        let asked = Predicate {
            table: TableName::new("app", "accounts").unwrap(), partition_in: BTreeSet::new(),
            partition_prefixes: BTreeSet::new(), valid: rtdb_read::filter::ValidSelect::All, filter: None,
        };
        let selected = Predicate { partition_in: [b"west".to_vec()].into(), ..asked.clone() };
        let place = selected.partition_in.first().unwrap().as_ptr();
        let mut selections = IndexedSelections::default();
        let since = Some(Version(3));
        let data = selections.resolve(&asked, since, || Ok(Ok(IndexedGuardSelection {
            data: Some(selected), registry_changed: Some(Version(7)),
        }))).unwrap().unwrap();
        assert_eq!(data.partition_in.first().unwrap().as_ptr(), place);
        let again = selections.resolve(&asked.clone(), since, || panic!()).unwrap().unwrap();
        assert_eq!(again.partition_in.first().unwrap().as_ptr(), place);
        let held = selections.selection(&asked, since, || panic!()).unwrap();
        assert_eq!(held.registry_changed, Some(Version(7)));
        assert_eq!(held.data.as_ref().unwrap().partition_in.first().unwrap().as_ptr(), place);

        assert!(selections.resolve(&asked, None, || Ok(Ok(IndexedGuardSelection {
            data: None, registry_changed: None,
        }))).unwrap().is_none());
        assert!(selections.selection(&asked, None, || panic!()).unwrap().data.is_none());
        let other = Some(Version(4));
        assert!(selections.resolve(&asked, other, || Ok(Err(IndexedGuardError::InvalidPredicate))).unwrap().is_none());
        assert!(matches!(selections.selection(&asked, other, || panic!()), Err(IndexedGuardError::InvalidPredicate)));
        let mut missing = false;
        let fresh = Some(Version(5));
        assert!(matches!(selections.selection(&asked, fresh, || missing = true),
            Err(IndexedGuardError::History(ChangeError::Unavailable))));
        assert!(missing);
        assert!(selections.resolve(&asked, fresh, || Err(db_writer::need_reads())).is_err());
        missing = false;
        assert!(matches!(selections.selection(&asked, fresh, || missing = true),
            Err(IndexedGuardError::History(ChangeError::Unavailable))));
        assert!(missing);
    }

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

    #[test]
    fn a_guard_reads_a_row_again_that_an_erase_read_without_a_cell() {
        let (rows, lacks) = (BTreeMap::from([(1, "whole"), (2, "without a cell")]), BTreeMap::from([(2, "amount")]));
        assert!(!still_unread(&1, &rows, &lacks));
        assert!(still_unread(&2, &rows, &lacks));
        assert!(still_unread(&3, &rows, &lacks));
    }

    #[test]
    fn a_round_requests_every_miss_and_prioritizes_the_write() {
        let mut asked = Vec::new();
        let error = read_round(0..5, |key| {
            asked.push(key);
            match key {
                0 | 3 => Err(rtdb_erase_ledger::erase_ledger::unit_not_known()),
                2 => Err(db_writer::need_reads()),
                _ => Ok(()),
            }
        }).unwrap_err();
        assert_eq!(asked, [0, 1, 2, 3, 4]);
        assert!(db_writer::needs_reads(&error));
        assert_eq!(all_read([Ok(4), Ok(1), Ok(3)]).unwrap(), [4, 1, 3]);
    }

    #[test]
    fn a_fatal_error_ends_a_round_even_after_a_miss() {
        let error = all_read((0..3).map(|key| match key {
            0 => Err::<(), _>(db_writer::need_reads()),
            1 => Err(invalid_record()),
            _ => panic!(),
        })).unwrap_err();
        assert_eq!(error.code, invalid_record().code);
    }
}

/// `None` where the answer needs a unit that only a page of the closed units knows.
fn if_known<T>(read: Result<T>) -> Result<Option<T>> {
    unless_it_waits(read, |error: &Anomaly| error.code.is(&rtdb_domain::errors::ERASES_NOT_KNOWN))
}

impl<'view, 'reads> ViewPredecessor<'view, 'reads> {
    fn new<S>(
        view: &'view View<'reads>, key: RetryIdentity, request: &super::super::AdapterSubmissionOf<S>,
        predecessor_through: Option<Version>, definitions: crate::typed::derive::DefinitionsMap,
    ) -> Self {
        let mut head = head(view);
        head.cut.through = Version(view_step::predecessor_through_max(
            head.cut.through.0,
            predecessor_through.map(|v| v.0),
        ));
        Self {
            view,
            global_through: head.cut.through,
            head, key,
            definitions, label_columns: BTreeMap::new(), rows: BTreeMap::new(), unread_cells: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            unique_counts: BTreeMap::new(), sought: BTreeMap::new(),
            place_changes: Vec::new(), changes: BTreeMap::new(), indexed_guards: IndexedSelections::default(),
            witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), unnamed_versions: BTreeMap::new(), erased: BTreeMap::new(), not_known: BTreeSet::new(),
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
            self.read_erased_rows(found.rows, assigned)?;
        }
        Ok(())
    }

    fn read_closed_units(predecessor: &mut Self, submit: &adapter::Submit) -> Result<()> {
        let view = predecessor.view;
        let mut unique_units = BTreeSet::<Vec<u8>>::new();
        let mut add = |unit: &[u8]| {
            if !predecessor.erased.contains_key(unit) && !unique_units.contains(unit) {
                unique_units.insert(unit.to_vec());
            }
        };
        submit.visit_put_units(&mut add);
        for unit in predecessor.rows.values().flatten().flat_map(|row| &row.units) { add(unit); }
        read_round(unique_units, |unit| {
            let closed = if_known(erased_unit(view, &unit))?;
            match closed {
                Some(closed) => { predecessor.erased.insert(unit, closed); }
                None => { predecessor.not_known.insert(unit); }
            }
            Ok(())
        })
    }

    pub(super) fn read<S: std::borrow::Borrow<adapter::Submit>>(
        view: &'view View<'reads>, key: RetryIdentity, request: &super::super::AdapterSubmissionOf<S>, assigned: Option<Timestamp>,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        predecessor_through: Option<Version>,
    ) -> Result<Self> {
        let submit = request.submit.borrow();
        let mut predecessor = Self::new(view, key, request, predecessor_through, definitions_arc(view)?);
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
        let meta = view.meta();
        if meta.has_visibility_history() {
            for (table, current) in meta.tables(meta.head().basis) {
                if let Some(visibility) = &current.visibility {
                    predecessor.label_columns.insert((table.schema.as_str(), table.table.as_str()), &visibility.column);
                }
            }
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

    fn read_predicate_guard<S>(
        &mut self,
        request: &super::super::AdapterSubmissionOf<S>,
        definitions: &crate::typed::derive::DefinitionsMap,
        guard: &adapter::Guard,
        assigned: Option<Timestamp>,
        ids: &mut BTreeSet<(TableName, Vec<u8>)>,
        selections: &mut IndexedSelections,
    ) -> Result<()> {
        let Some((predicate, def)) = defined_guard(guard, definitions) else { return Ok(()); };
        let predicate = if let Some((indexed, since)) = guard.indexed_basis() {
            if assigned.is_none() || indexed.check_read(&def.def).is_err() { return Ok(()); }
            let Some(data) = selections.resolve(indexed, since, || {
                indexed_guard_selection(self.view, definitions, indexed, since, request.visibility.read_scope())
            })? else { return Ok(()); };
            data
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
            GuardRows::SinglePinned(key) => { ids.insert((predicate.table.clone(), key)); }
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
        self.place_changes.iter().find(|entry| {
            entry.since == since && entry.table == predicate.table && entry.scope.matches(predicate)
        })
    }

    fn can_share_changes(&self, predicate: &Predicate) -> bool {
        let erasures = self.view.head.snapshot().lineage_erasures();
        if erasures.is_empty() {
            return true;
        }
        let table = predicate.table.table_ref();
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
        self.place_changes.push(PlaceChangeEntry {
            table: predicate.table.clone(),
            since,
            scope: CachedPlaceScope::from_predicate(predicate),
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
        let definitions = self.definitions.clone();
        let mut selections = IndexedSelections::default();
        for guard in guards {
            match guard {
                adapter::Guard::Query(dependency) => {
                    self.read_answer_guard(request, dependency, assigned, answer_replays)?;
                }
                adapter::Guard::Witnessed { sealed } => {
                    self.read_witnessed_guard(request, sealed)?;
                }
                _ => {
                    self.read_predicate_guard(request, &definitions, guard, assigned, &mut ids, &mut selections)?;
                }
            }
        }
        self.indexed_guards = selections;
        self.read_rows(ids, assigned)
    }

    /// Reads those of `keys`, the rows of an erase, that are not read yet. What else the submission names was read before, and
    /// refused where a cell of it does not decode. A row that only an erase takes is read without such a cell.
    fn read_erased_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        let view = self.view;
        let mut whole = BTreeSet::new();
        read_round(keys, |key| {
            if self.rows.contains_key(&key) { return Ok(()); }
            let Some(defined) = self.definitions.get(&key.0) else { return Ok(()); };
            let (rows, lacks) = erased_rows(view, defined, &key.1)?;
            if lacks.is_empty() {
                whole.insert(key);
            } else {
                self.unread_cells.insert(key.clone(), lacks);
                self.rows.insert(key, rows);
            }
            Ok(())
        })?;
        self.read_rows(whole, assigned)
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

    /// Reads those of `keys` that are not read yet, each with the version that a fold of its expiry at `assigned` names. A cell that
    /// no reader decodes refuses the read.
    fn read_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        read_round(keys, |key| {
            if !still_unread(&key, &self.rows, &self.unread_cells) { return Ok(()); }
            let Some(def) = self.definitions.get(&key.0) else { return Ok(()); };
            let rows = entity_rows(self.view, def, &key.1)?;
            if let Some(time) = assigned.filter(|time| needs_expiry_event(def, &rows, *time)) {
                let version = expired_event(self.view, &key.0.table_ref(), &key.1, time)?.ok_or_else(invalid_record)?.version;
                self.expiry_versions.insert(key.clone(), version);
            }
            self.rows.insert(key, rows);
            Ok(())
        })
    }

    fn now(&self) -> i64 { read_pieces::clock(self.head.time.map(|time: Timestamp| time.0)) }

    /// Read the judge's missing bound rows at the same predecessor. Each round must add evidence.
    pub(super) fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>) -> Result<()> {
        read_bound_rows(view, &self.definitions, keys, &mut self.rows)
    }

}

impl rtdb_query::erase::ErasedUnits for ViewPredecessor<'_, '_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        if let Some(&closed) = self.erased.get(unit) {
            return Ok(closed);
        }
        read_pieces::closed(&self.erased, &self.not_known, &unit.to_vec(), || self.awaits(), super::super::db_writer::need_reads)
    }
}

/// Adds to `rows` the bound rows at `keys` it lacks. A round that adds none could not settle, so it is refused.
pub(super) fn read_bound_rows(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, keys: Vec<(TableName, Vec<u8>)>,
    rows: &mut BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
) -> Result<()> {
    let before = rows.len();
    read_round(keys, |key| {
        let std::collections::btree_map::Entry::Vacant(slot) = rows.entry(key) else { return Ok(()); };
        let (table, id) = slot.key();
        let defined = definitions.get(table).ok_or_else(invalid_record)?;
        let found = entity_rows(view, defined, id)?;
        slot.insert(found);
        Ok(())
    })?;
    if rows.len() == before { Err(invalid_record()) } else { Ok(()) }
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
        let label = self.label_columns.get(&(table.schema.as_str(), table.name.as_str()))?;
        self.definitions.contains_key(table).then_some(*label)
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
        if self.unread_cells.is_empty() { return None; }
        self.unread_cells.get(&(table.clone(), key.to_vec()))
    }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> std::result::Result<rtdb_index::projection::VersionId, Refusal> {
        if self.expiry_versions.is_empty() {
            self.lacks(Piece::ExpiryEntries, table);
            return Err(Refusal::EvidenceUnavailable);
        }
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
        self.indexed_guards.selection(predicate, since, || self.lacks(Piece::Changes, &predicate.table))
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
        if self.unnamed_versions.is_empty() { return 0; }
        read_pieces::counted(&self.unnamed_versions, &(table.clone(), key.to_vec()))
    }

    fn row_ends(&self, table: &TableName, key: &[u8]) -> std::result::Result<rtdb_submit::submit::RowEnds, Refusal> {
        if self.row_ends.is_empty() { return Err(Refusal::EvidenceUnavailable); }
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
    let registry = cells::definitions_table_ref();
    if !view_step::definitions_cache_eligible(view.cut == view.head.cut(), view.reads.cut() == view.head.cut()) {
        return read_definitions(view, view.cut, registry);
    }
    if let Some(cached) = crate::typed::derive::cached_registry(view.head) {
        return Ok(cached.definitions);
    }
    snapshot_definitions(view, registry)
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
    read_definitions(view, cut, cells::definitions_table_ref())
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
