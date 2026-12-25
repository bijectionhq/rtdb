//! Read selection and the typed predecessor supplied to the judge.

use super::{*, predecessor_step::{Copied, copied}};
use rtdb_typed::submit::{ScopedHolder, ScopedHolderRead, WitnessError};
use rtdb_value::lookup;
use crate::transact::left_counts::LeftCounts;

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the rows each `absent` guard that pins no `_id` seeks at its places, the change index entries
/// of each `unchanged` guard's places after its basis, and that basis's batch time. Only a guard selecting every place,
/// which admission grants the writer epoch alone, seeks a whole table or its whole change index.
/// What these reads reveal (a family's member places, the rows a change, unit or expiry entry names, the tables an
/// erase reaches) the next round reads.
pub(in crate::transact) fn read_keys(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &dyn Fn(&TableRef) -> rtdb_value::id::PlacementClass, request: &super::super::AdapterSubmission,
    meta: &rtdb_fold_persisted::history::DbHead, keys: &mut BTreeSet<ReadKey>,
) {
    let submit = &request.submit;
    let typed_row = |table: &TableRef, key: &[u8]| typed_row(lineage_keys, &class(table), table, key, meta.head().system_time);
    if let Some(expiry) = submit.index_stage_expiry() {
        let registry = cells::definitions();
        let iid = lineage_keys.table(&registry).of(&entity_id(&cells::definition_id(&expiry.table)));
        keys.insert(row_read(&registry, iid, meta.head().system_time));
        return;
    }
    keys.insert(whole_table(&cells::definitions()));
    for (table, key) in submit.rows() {
        keys.insert(typed_row(&table.table_ref(), &key));
    }
    for unit in submit.put_units() {
        keys.insert(point(lineage_keys, &erased_units::marker_table(), &erased_units::marker_id(&unit)));
    }
    let binding_table = rtdb_typed::erase::binding::table().table_ref();
    let attachment_table = rtdb_typed::erase::binding::attachment_table().table_ref();
    for binding in submit.binding_points() {
        keys.insert(typed_row(&binding_table, &binding.key()));
        if binding.intent.descendant().is_some() {
            keys.insert(typed_row(&attachment_table, &binding.attachment_key()));
        }
        let proposed = binding.intent.unit().bytes();
        keys.insert(point(lineage_keys, &erased_units::marker_table(), &erased_units::marker_id(&proposed)));
    }
    for (table, key) in submit.removable() {
        let table = table.table_ref();
        keys.extend(deadline_ranges(lineage_keys, &class(&table), &table, key.as_deref()).into_iter().map(|range| ReadKey::Seek {
            table: rtdb_row_deadlines::row_deadlines_table(), lo: range.0, hi: range.1,
        }));
    }
    for guard in submit.selection_guards() {
        if guard.indexed_basis().is_some() { continue; }
        let Some(predicate) = guard.predicate() else { continue; };
        if let adapter::Guard::Unchanged { since, .. } = guard {
            let after = request.staged_unchanged.get(&(predicate.clone(), *since)).map_or(*since, |(through, _)| *through);
            keys.extend(change_keys(predicate, after));
            keys.insert(ReadKey::BatchTime { pos: *since });
        }
        match GuardRows::of(request, guard, predicate) {
            // What the row shows now. The next round reads what changed in it since a basis, if the change index names it.
            GuardRows::Pinned(pinned) => keys.extend(pinned.iter().map(|key| typed_row(&predicate.table.table_ref(), key))),
            GuardRows::Seek(Some(&(through, _))) => {
                keys.extend(change_keys(predicate, through));
                keys.insert(ReadKey::BatchTime { pos: through });
            }
            GuardRows::Seek(None) => keys.extend(sought_keys(predicate, meta.visibility(&predicate.table.table_ref()))),
            GuardRows::None => {}
        }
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
    fn of(request: &'a super::super::AdapterSubmission, guard: &adapter::Guard, predicate: &Predicate) -> Self {
        let prefix = match guard {
            adapter::Guard::Absent { .. } => request.staged_absent.get(predicate),
            adapter::Guard::Unchanged { .. } if predicate.valid.is_present() => None,
            adapter::Guard::Unchanged { .. } | adapter::Guard::Witnessed { .. }
            | adapter::Guard::Answer { .. } | adapter::Guard::Global { .. } => return Self::None,
        };
        predicate.pinned_keys().map_or(Self::Seek(prefix), Self::Pinned)
    }
}

fn range(table: &TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Seek { table: table.clone(), lo, hi }
}

/// How an `absent` guard that pins no `_id` seeks its rows.
pub(super) enum GuardSeek {
    /// The `units` entries of the unit its filter requires, at every place.
    Units(Vec<u8>),
    /// The expiry index, at each place and family, where its filter bounds `_expires` above.
    Expires(Option<i64>, i64),
    /// The rows at its places ([`PlaceSeeks`]), the whole table where it selects every place.
    Places,
}

impl GuardSeek {
    pub(super) fn of(predicate: &Predicate, visibility: Option<&Visibility>) -> Self {
        // A unit or expiry seek would discard governed candidates before the judge
        // could require visibility. Pinned guards already read their exact keys.
        if visibility.is_some() { return Self::Places; }
        let filter = predicate.filter.as_ref();
        if let Some(unit) = filter.and_then(index::sought_unit) {
            return Self::Units(unit);
        }
        match filter.and_then(index::expiry_range) {
            Some((from, to)) if !predicate.every_place() => Self::Expires(from, to),
            _ => Self::Places,
        }
    }
}

/// The first seeks of an `absent` guard's rows ([`GuardSeek`]): the required unit's entries; the expiry index at each
/// place and family; or each explicit place's rows and each family's member places, or the whole table.
pub(super) fn sought_keys(predicate: &Predicate, visibility: Option<&Visibility>) -> Vec<ReadKey> {
    let name = &predicate.table;
    match GuardSeek::of(predicate, visibility) {
        GuardSeek::Units(unit) => vec![range(&Index::Units.of(name), index::unit_entries(&unit))],
        GuardSeek::Expires(from, to) => {
            let expires = Index::Expires.of(name);
            PlaceSeeks::of(predicate).expiry_ranges(from, Some(to)).into_iter().map(|entries| range(&expires, entries)).collect()
        }
        GuardSeek::Places => {
            let table = name.table_ref();
            let seeks = PlaceSeeks::of(predicate);
            let places = Index::Places.of(name);
            seeks.row_ranges(std::iter::empty()).into_iter().map(|rows| range(&table, rows))
                .chain(seeks.family_ranges().into_iter().map(|family| range(&places, family)))
                .collect()
        }
    }
}

/// The change index entries of a predicate's places after `since` ([`PlaceSeeks::change_ranges`]): each explicit
/// place's from `since + 1`, each family's whole and, for every place, the whole index, the entries at or below `since`
/// dropped once read.
pub(super) fn change_keys(predicate: &Predicate, since: u64) -> Vec<ReadKey> {
    let changes = Index::Changes.of(&predicate.table);
    PlaceSeeks::of(predicate).change_ranges(since).into_iter().map(|entries| range(&changes, entries)).collect()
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
pub(in crate::transact) enum Piece { Rows, ExpiryEntries, Changes, Coverage, Deadlines }

impl std::fmt::Display for Piece {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Rows => "rows",
            Self::ExpiryEntries => "expiry entries",
            Self::Changes => "changes",
            Self::Coverage => "index coverage",
            Self::Deadlines => "row deadlines",
        })
    }
}

pub(super) struct ViewPredecessor<'view, 'reads> {
    view: &'view View<'reads>,
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    pub(super) global_through: Version,
    observed_arm: Option<adapter::Branch>,
    family_erasures: std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    head: Head,
    key: RetryIdentity,
    definitions: std::sync::Arc<BTreeMap<TableName, Defined>>,
    reaction_keys: BTreeMap<TableName, Vec<rtdb_typed::changes::DeclaredReactionKey>>,
    label_columns: BTreeMap<TableName, String>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    /// The columns that a row of `rows` does not tell. Only an erase takes such a row.
    unread_cells: BTreeMap<(TableName, Vec<u8>), BTreeSet<String>>,
    bindings: BTreeMap<rtdb_typed::erase::binding::BindingRef, rtdb_typed::erase::binding::BindingEvidence>,
    pub(super) binding_time: rtdb_typed::erase::binding::BindingTime,
    binding_adoption: Option<std::sync::Arc<rtdb_typed::erase::binding::AdoptionEvidence>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    pub(super) unique_counts: BTreeMap<UniqueRead, u64>,
    scoped_holders: BTreeMap<ScopedHolderRead, Option<(ScopedHolder, typed::Row)>>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
    witnesses: BTreeMap<Vec<u8>, WitnessCheck>,
    answers: BTreeMap<(Vec<u8>, [u8; 32]), WitnessCheck>,
    unit_versions: Vec<UnitVersion>,
    /// How many more versions than `unit_versions` holds a row has that carry an erased unit.
    unnamed_versions: BTreeMap<(TableName, Vec<u8>), usize>,
    /// The ends of the rows of `unit_versions`.
    row_ends: BTreeMap<(TableName, Vec<u8>), rtdb_typed::submit::RowEnds>,
    hold_family: Option<std::sync::Arc<[adapter::FamilyHoldVersion]>>,
    /// The versions of `hold_family` and of `unit_versions` that one erase reads. A batch can hold many erases.
    family_lookup: std::sync::OnceLock<FamilyLookup>,
    /// Each unit read, with whether an erase at or before the head closed it.
    erased: BTreeMap<Vec<u8>, bool>,
    /// The units that only a page of the closed units knows. The page is being fetched. The caller hears of it only where the judge
    /// comes to such a unit, which is after the rights and the guards: a filter admits few units that no erase closed.
    not_known: BTreeSet<Vec<u8>>,
    /// Coverage at the decision basis for each new projection a define names.
    coverage: BTreeMap<(TableName, [u8; 32]), SectionCoverage>,
    /// The row deadlines armed at the head on each row a branch may remove (by key) and each table it may drop (no
    /// key): the deadlines a removal cancels.
    deadlines: BTreeMap<(TableName, Option<Vec<u8>>), Vec<HeldDeadline>>,
    /// Each row that a branch may write and of which an erase of an earlier record or of this batch names a version, by the
    /// deadlines that may have ended.
    asked: BTreeMap<(TableName, Vec<u8>), AskedRow>,
    has_open_ancestor: bool,
    /// The first piece that the judge asked for in this round and that was not read.
    pub(super) lacking: std::sync::OnceLock<(Piece, TableName)>,
    /// The refusal of the unit of [`Self::not_known`] that the judge came to in this round.
    pub(super) awaited: std::sync::OnceLock<Anomaly>,
}

/// Those of `keys` that a guard or a put still has to read. A row that an erase read without a cell (`lacks`) is one of them: the
/// guard would find a null where a value is that nobody can tell.
fn still_unread<K: Ord, R, L>(keys: BTreeSet<K>, rows: &BTreeMap<K, R>, lacks: &BTreeMap<K, L>) -> Vec<K> {
    keys.into_iter().filter(|key| !rows.contains_key(key) || lacks.contains_key(key)).collect()
}

#[cfg(test)]
mod read_tests {
    use super::*;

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
    match read {
        Err(error) if error.code == rtdb_erase_ledger::errors::ERASES_NOT_KNOWN => Ok(None),
        read => read.map(Some),
    }
}

/// Where the versions stand that the erases of a batch copy into their holds.
struct FamilyLookup {
    /// The position in the family of each version that carries a unit.
    family: BTreeMap<Vec<u8>, Vec<usize>>,
    /// The position of each version of this database that has its image.
    local: BTreeMap<(TableName, Vec<u8>, VersionAt), usize>,
}

impl FamilyLookup {
    fn of(own: &[UnitVersion], family: &[adapter::FamilyHoldVersion]) -> Self {
        let mut by_unit = BTreeMap::<_, Vec<_>>::new();
        for (at, version) in family.iter().enumerate() {
            for unit in &version.source.units { by_unit.entry(unit.clone()).or_default().push(at); }
        }
        let local = own.iter().enumerate().filter(|(_, version)| version.row.is_some())
            .map(|(at, version)| ((version.table.clone(), version.key.clone(), version.version), at)).collect();
        Self { family: by_unit, local }
    }
}

impl<'view, 'reads> ViewPredecessor<'view, 'reads> {
    pub(super) fn read(
        view: &'view View<'reads>, key: RetryIdentity, request: &super::super::AdapterSubmission, assigned: Option<Timestamp>, typed_places: crate::typed::placer::TypedPlaces,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        predecessor_through: Option<Version>,
    ) -> Result<Self> {
        let submit = &request.submit;
        let mut head = head(view);
        if let Some(through) = predecessor_through {
            head.cut.through = head.cut.through.max(through);
        }
        let mut predecessor = Self {
            view,
            generation_floors: view.meta().generation_floors().clone(),
            global_through: head.cut.through, observed_arm: None,
            family_erasures: view.head.snapshot().lineage_erasures().clone(),
            head, key,
            definitions: std::sync::Arc::new(BTreeMap::new()), reaction_keys: BTreeMap::new(), label_columns: BTreeMap::new(), rows: BTreeMap::new(), unread_cells: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            bindings: BTreeMap::new(),
            binding_time: Default::default(),
            binding_adoption: request.binding_adoption.clone(),
            unique_counts: BTreeMap::new(), scoped_holders: BTreeMap::new(), sought: BTreeMap::new(),
            changes: BTreeMap::new(), indexed_guards: BTreeMap::new(), witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), unnamed_versions: BTreeMap::new(), erased: BTreeMap::new(), not_known: BTreeSet::new(),
            hold_family: request.hold_family.clone(), family_lookup: Default::default(),
            coverage: BTreeMap::new(), deadlines: BTreeMap::new(), asked: BTreeMap::new(),
            has_open_ancestor: !view.meta().ancestors().is_empty() && !request.closed_ancestors, lacking: Default::default(), awaited: Default::default(),
        };
        if rtdb_typed::bound::require_fit_authority(submit, request.visibility.bound_authority()).is_err() {
            return Ok(predecessor);
        }
        if let Some(expiry) = submit.index_stage_expiry() {
            let registry = cells::definitions();
            let id = entity_id(&cells::definition_id(&expiry.table));
            let iid = view.reads.entity_iid(&registry, &id)?;
            let events = unmasked(view, &registry, view.reads.believed(&registry, iid, view.meta().head().system_time)?);
            if let Some(StoredOperation::Put(stored)) = events.first().map(|event| &event.operation) {
                let defined = cells::decode_definition(stored)?;
                if defined.def.table != expiry.table { return Err(invalid_record()); }
                std::sync::Arc::make_mut(&mut predecessor.definitions).insert(expiry.table.clone(), defined);
            }
            return Ok(predecessor);
        }
        predecessor.definitions = definitions_arc(view)?;
        if let Some(keys) = view.reads.reaction_keys() {
            predecessor.reaction_keys = keys.bind(|table| predecessor.definitions.get(table).map(|defined| &defined.def))?;
        }
        let Some(assigned) = assigned else { return Ok(predecessor) };
        let assigned = Some(assigned).filter(|time| submit.within.is_none_or(|within| within.judge(*time).is_ok()));
        predecessor.label_columns = predecessor.definitions.keys().filter_map(|table| {
            let visibility = view.meta().visibility(&table.table_ref())?;
            Some((table.clone(), visibility.column.clone()))
        }).collect();
        predecessor.coverage = definition_coverage(view, &predecessor.definitions, submit)?;
        predecessor.read_guards(request, submit.selection_guards(), assigned, answer_replays, submit.rows())?;
        if submit.erases() {
            let found = erasure::unit_versions(view, &predecessor.definitions, submit)?;
            predecessor.unit_versions = found.versions;
            predecessor.unnamed_versions = found.beyond;
            predecessor.row_ends = found.ends;
            let erased = predecessor.unit_versions.iter().map(|version| (version.table.clone(), version.key.clone())).collect();
            predecessor.read_erased_rows(erased, assigned)?;
        }
        let erased_rows = predecessor.unit_versions.iter().map(|version| (version.table.clone(), Some(version.key.clone())));
        let removable: BTreeSet<_> = submit.removable().into_iter().chain(erased_rows)
            .filter(|(table, _)| predecessor.definitions.contains_key(table)).collect();
        let held = all_read(removable.into_iter().map(|(table, key)| {
            let held = held_deadlines(view, &table.table_ref(), key.as_deref())?;
            Ok(((table, key), held))
        }))?;
        predecessor.deadlines.extend(held);
        let mut asked: BTreeSet<_> = predecessor.unit_versions.iter().map(|version| (version.table.clone(), version.key.clone())).collect();
        for (table, key) in submit.rows() {
            if predecessor.definitions.contains_key(&table) && erase_names_row(view, &table.table_ref(), &key) { asked.insert((table, key)); }
        }
        let now = assigned.unwrap_or(view.cut.system_time);
        let asked = all_read(asked.into_iter().filter(|(table, _)| predecessor.definitions.contains_key(table)).map(|(table, key)| {
            let row = asked_row(view, &table.table_ref(), &key, now)?;
            Ok(((table, key), row))
        }))?;
        predecessor.asked.extend(asked);
        let read_units = predecessor.rows.values().flatten().flat_map(|row| row.units.iter().cloned());
        // What a copy of each version would carry beside the unit of its hold. A version without an image gets no copy.
        let held_attachments = predecessor.unit_versions.iter()
            .chain(predecessor.hold_family.iter().flat_map(|versions| versions.iter().map(|version| &version.source)))
            .filter(|version| !version.table.is_legal_hold())
            .filter_map(|version| version.row.as_ref())
            .flat_map(rtdb_typed::erase::source_attachments);
        let unique_units: BTreeSet<Vec<u8>> = submit.put_units().into_iter().chain(read_units).chain(held_attachments)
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
        if let Some(time) = assigned {
            let locator = crate::typed::placer::Locator::new(view.head, typed_places);
            predecessor.preload_unit_bindings(submit, &locator, time)?;
        }
        Ok(predecessor)
    }

    pub(super) fn read_arm(
        &mut self, request: &super::super::AdapterSubmission, branch: adapter::Branch,
        assigned: Option<Timestamp>, answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<()> {
        self.read_guards(request, request.submit.arm_observations(branch), assigned, answer_replays, BTreeSet::new())?;
        self.observed_arm = Some(branch);
        Ok(())
    }

    fn read_guards<'guard>(
        &mut self, request: &super::super::AdapterSubmission, guards: impl IntoIterator<Item = &'guard adapter::Guard>,
        assigned: Option<Timestamp>, answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        mut ids: BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        use std::collections::btree_map::Entry;

        let view = self.view;
        for guard in guards {
            if let adapter::Guard::Answer { sealed, recipe } = guard {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if self.answers.contains_key(&key) { continue; }
                let result = match (assigned, request.answers.get(&key)) {
                    (Some(_), Some(Ok(answer))) if request.answer_floor.passed(answer.witness().cut().basis.position()) => WitnessCheck::Invalid,
                    (Some(time), Some(Ok(answer))) => answer_changed(
                        view, &self.definitions, answer, request.visibility.read_scope(), time,
                        answer_replays.map(|replays| (replays, &key)),
                    )?,
                    (Some(_), Some(Err(error))) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    (_, Some(Err(error))) => WitnessCheck::unopened(error),
                    _ => WitnessCheck::Invalid,
                };
                self.answers.insert(key, result);
                continue;
            }
            if let adapter::Guard::Witnessed { sealed } = guard {
                if self.witnesses.contains_key(sealed) { continue; }
                use super::super::OpenedWitness;
                let result = match request.witnesses.get(sealed) {
                    Some(Ok(OpenedWitness::ReactionLayout(witness))) => {
                        let at = head(view).cut.through;
                        if view.meta().placed() || witness.principal != request.principal
                            || *request.visibility.read_scope() != rtdb_value::labels::ReaderScope::Unrestricted
                            || witness.observed > at
                        {
                            WitnessCheck::Invalid
                        } else {
                            let unchanged = view.meta().incarnation_at(at.0) == witness.incarnation
                                && view.reads.reaction_layout(witness.id) == Some((witness.principal, witness.layout));
                            WitnessCheck::Checked { first: (!unchanged).then_some(at), expiry: None }
                        }
                    }
                    Some(Ok(OpenedWitness::Derived(witness))) => witnessed_changes(view, &self.definitions, witness, request.visibility.read_scope(), None)?,
                    Some(Err(error)) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    Some(Err(error)) => WitnessCheck::unopened(error),
                    None => WitnessCheck::Invalid,
                };
                self.witnesses.insert(sealed.clone(), result);
                continue;
            }
            let Some(predicate) = guard.predicate() else { continue; };
            let Some(def) = self.definitions.get(&predicate.table) else { continue };
            let predicate = if let Some((predicate, since)) = guard.indexed_basis() {
                if assigned.is_none() || predicate.check_read(&def.def).is_err() { continue; }
                let selection = match self.indexed_guards.entry((predicate.clone(), since)) {
                    Entry::Occupied(slot) => slot.into_mut(),
                    Entry::Vacant(slot) => slot.insert(indexed_guard_selection(
                        view, &self.definitions, predicate, since, request.visibility.read_scope(),
                    )?),
                };
                let Some(data) = selection.as_ref().ok().and_then(|selection| selection.data.as_ref()) else { continue; };
                data
            } else { predicate };
            match GuardRows::of(request, guard, predicate) {
                GuardRows::Pinned(pinned) => ids.extend(pinned.into_iter().map(|key| (predicate.table.clone(), key))),
                GuardRows::Seek(prefix) => if !self.sought.contains_key(predicate) {
                    let rows = staged_absence_rows(view, def, predicate, prefix)?;
                    self.sought.insert(predicate.clone(), rows);
                },
                GuardRows::None => {}
            }
            // The judge refuses a batch outside its window before it asks a guard.
            if let adapter::Guard::Unchanged { since, .. } = guard && let Some(commit) = assigned {
                let since = Version(*since);
                if let Entry::Vacant(slot) = self.changes.entry((predicate.clone(), since)) {
                    let changes = if since > self.head.cut.through { Err(ChangeError::Unavailable) } else {
                        let prefix = request.staged_unchanged.get(&(predicate.clone(), since.0));
                        staged_place_changes(view, def, predicate, since, prefix, commit)?
                    };
                    slot.insert(changes);
                }
            }
        }
        self.read_rows(ids, assigned)
    }

    /// Reads those of `keys`, the rows of an erase, that are not read yet. What else the submission names was read before, and
    /// refused where a cell of it does not decode. A row that only an erase takes is read without such a cell.
    fn read_erased_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        let view = self.view;
        let mut whole = BTreeSet::new();
        let read = all_read(keys.into_iter().filter(|key| !self.rows.contains_key(key)).filter_map(|key| {
            let defined = self.definitions.get(&key.0)?;
            Some(erased_rows(view, defined, &key.1).map(|read| (key, read)))
        }))?;
        for (key, (rows, lacks)) in read {
            if lacks.is_empty() { whole.insert(key); continue; }
            self.unread_cells.insert(key.clone(), lacks);
            self.rows.insert(key, rows);
        }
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
            left.row(table, rtdb_typed::judge::stays_charged(defined, lacks), rtdb_typed::judge::goes_uncounted(defined, lacks, expires, at.0));
        }
        left
    }

    /// Reads those of `keys` that are not read yet, each with the version that a fold of its expiry at `assigned` names. A cell that
    /// no reader decodes refuses the read.
    fn read_rows(&mut self, keys: BTreeSet<(TableName, Vec<u8>)>, assigned: Option<Timestamp>) -> Result<()> {
        let view = self.view;
        let missing_ids: Vec<_> = still_unread(keys, &self.rows, &self.unread_cells).into_iter()
            .filter(|key| self.definitions.contains_key(&key.0)).collect();
        let loaded_rows = all_read(missing_ids.into_iter().map(|(table, id)| {
            let def = self.definitions.get(&table).ok_or_else(invalid_record)?;
            let rows = entity_rows(view, def, &id)?;
            let expiry = if let Some(time) = assigned
                && rtdb_typed::index_projection::expiry_fold_projections(def, time.0).next().is_some()
                && rows.iter().any(|row| row.valid.contains(time.0) && !row.live_at(time.0))
            {
                Some(expired_event(view, &table.table_ref(), &id, time)?.ok_or_else(invalid_record)?.version)
            } else {
                None
            };
            Ok((table, id, rows, expiry))
        }))?;
        for (table, id, rows, expiry) in loaded_rows {
            if let Some(version) = expiry {
                self.expiry_versions.insert((table.clone(), id.clone()), version);
            }
            self.rows.insert((table, id), rows);
        }
        Ok(())
    }

    fn now(&self) -> i64 { self.head.time.map_or(i64::MIN, |time| time.0) }

    fn preload_unit_bindings(
        &mut self, submit: &adapter::Submit, locator: &crate::typed::placer::Locator, time: Timestamp,
    ) -> Result<()> {
        use rtdb_typed::erase::binding;

        if !self.definitions.contains_key(&binding::table()) {
            return Ok(());
        }
        let table_ref = binding::table().table_ref();
        let bindings: BTreeSet<&binding::BindingRef> = submit.all_ops()
            .flat_map(adapter::Mutation::binding_refs)
            .filter(|binding| {
                !binding.place.is_empty()
                    && binding.place.len() <= rtdb_typed::model::MAX_KEY_BYTES
                    && !self.bindings.contains_key(*binding)
                    && matches!(locator.cell(&table_ref, &binding.key()), rtdb_value::cell::Cell::At(_))
            })
            .collect();
        if bindings.is_empty() {
            return Ok(());
        }
        let loaded = all_read(bindings.into_iter().map(|binding| {
            Ok((binding.clone(), if_known(self.load_unit_binding(binding, locator, time))?))
        }))?;
        // The judge asks again for a binding whose unit is not known, once it comes to it.
        for (binding, entry) in loaded {
            if let Some(entry) = entry { self.apply_unit_binding(binding, entry); }
        }
        Ok(())
    }

    fn load_unit_binding(
        &self, binding: &rtdb_typed::erase::binding::BindingRef,
        locator: &crate::typed::placer::Locator, time: Timestamp,
    ) -> Result<(
        Option<(TableName, Vec<u8>, Vec<typed::Row>)>,
        Option<(TableName, Vec<u8>, Vec<typed::Row>)>,
        Option<Vec<u8>>,
        rtdb_typed::erase::binding::BindingEvidence,
    )> {
        use rtdb_typed::erase::binding::{self, BindingEvidence, BindingState};
        use rtdb_value::cell::Cell;

        let table = binding::table();
        let table_ref = table.table_ref();
        let key = binding.key();
        let Cell::At(cell) = locator.cell(&table_ref, &key) else { return Err(invalid_record()); };
        let point = binding.point(cell);
        let proposed = binding.intent.unit();
        if proposed.anchor().cell_number() != cell {
            // The common judge checks the complete proposal before it can create or use this point.
            return Ok((None, None, None, BindingEvidence::Vacant { point }));
        }
        let attachment_table = binding::attachment_table();
        let attachment = binding.intent.descendant().and_then(|_| self.definitions.get(&attachment_table))
            .map(|def| (def, binding.attachment_key()));
        let loaded_attachment = match attachment {
            Some((def, key)) => {
                let rows = entity_rows(self.view, def, &key)?;
                Some((attachment_table, key, rows))
            }
            None => None,
        };
        let def = self.definitions.get(&table).ok_or_else(invalid_record)?;
        let rows = entity_rows(self.view, def, &key)?;
        let state = unit_binding_state(self.view, &rows, time, Some(point))?;
        let current = match state {
            BindingState::Vacant => BindingEvidence::Vacant { point },
            BindingState::Live(unit) => BindingEvidence::Live { point, unit },
            BindingState::Freezing => BindingEvidence::Freezing,
            BindingState::Closed => BindingEvidence::Closed,
        };
        let evidence = if matches!(state, BindingState::Vacant | BindingState::Live(_)) && state != BindingState::Live(proposed) {
            match binding_unit_state(self.view, proposed)? {
                BindingUnitStatus::Open => current,
                BindingUnitStatus::Freezing => BindingEvidence::Freezing,
                BindingUnitStatus::Closed => BindingEvidence::Closed,
            }
        } else {
            current
        };
        let open_unit = matches!(evidence, BindingEvidence::Live { .. } | BindingEvidence::Vacant { .. })
            .then(|| proposed.bytes());
        let rows = if state == BindingState::Vacant { Vec::new() } else { rows };
        Ok((loaded_attachment, Some((table, key, rows)), open_unit, evidence))
    }

    fn apply_unit_binding(
        &mut self, binding: rtdb_typed::erase::binding::BindingRef,
        (attachment, binding_rows, open_unit, evidence): (
            Option<(TableName, Vec<u8>, Vec<typed::Row>)>,
            Option<(TableName, Vec<u8>, Vec<typed::Row>)>,
            Option<Vec<u8>>,
            rtdb_typed::erase::binding::BindingEvidence,
        ),
    ) {
        if let Some((table, key, rows)) = attachment {
            self.rows.insert((table, key), rows);
        }
        if let Some(unit) = open_unit {
            self.erased.insert(unit, false);
        }
        if let Some((table, key, rows)) = binding_rows {
            self.rows.insert((table, key), rows);
        }
        self.bindings.insert(binding, evidence);
    }

    pub(super) fn read_unit_binding(
        &mut self, binding: &rtdb_typed::erase::binding::BindingRef, _carrier: &adapter::Key,
        locator: &crate::typed::placer::Locator, time: Timestamp,
    ) -> Result<()> {
        let entry = self.load_unit_binding(binding, locator, time)?;
        self.apply_unit_binding(binding.clone(), entry);
        Ok(())
    }

    /// Read the judge's missing bound rows at the same predecessor. Each round must add evidence.
    pub(super) fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>) -> Result<()> {
        read_bound_rows(view, &self.definitions, keys, &mut self.rows)
    }

    pub(super) fn read_scoped_holders(&mut self, keys: BTreeSet<ScopedHolderRead>) -> Result<()> {
        let view = self.view;
        let rows = all_read(keys.into_iter().map(|read| {
            let defined = self.definitions.get(&read.table).ok_or_else(invalid_record)?;
            let table = read.table.table_ref();
            let iid = view.reads.entity_iid(&table, &entity_id(&read.key))?;
            let history = unmasked(view, &table, view.reads.believed(&table, iid, view.cut.system_time)?);
            let visible = cells::visible_versions(defined, &read.key, history.iter().map(Cow::as_ref), |_| true)?;
            let current = visible.into_iter().find(|(_, row)| row.valid.contains(read.time.0) && row.live_at(read.time.0))
                .map(|(event, row)| {
                    let StoredOperation::Put(stored) = &event.operation else { return Err(invalid_record()); };
                    let basis = cells::written_basis(stored).ok_or_else(invalid_record)?;
                    Ok((ScopedHolder::of(&row, basis.database_id(), basis.position()), row))
                }).transpose()?;
            Ok((read, current))
        }))?;
        self.scoped_holders.extend(rows);
        Ok(())
    }

    pub(super) fn read_hold_destinations(&mut self, keys: BTreeSet<Vec<u8>>) -> Result<()> {
        let table = typed::legal_hold_definition().table;
        let defined = self.definitions.get(&table).ok_or_else(invalid_record)?;
        let rows = all_read(keys.into_iter().map(|key| {
            let rows = entity_rows(self.view, defined, &key)?;
            Ok(((table.clone(), key), rows))
        }))?;
        self.rows.extend(rows);
        Ok(())
    }
}

impl rtdb_typed::erase::ErasedUnits for ViewPredecessor<'_, '_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        if let Some(closed) = self.erased.get(unit) { return Ok(*closed); }
        if !self.not_known.contains(unit) { return Err(super::super::db_writer::need_reads()); }
        self.awaited.get_or_init(rtdb_erase_ledger::erase_ledger::unit_not_known);
        Err(rtdb_erase_ledger::erase_ledger::unit_not_known())
    }
}

/// Adds to `rows` the bound rows at `keys` it lacks. A round that adds none could not settle, so it is refused.
pub(super) fn read_bound_rows(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, keys: Vec<(TableName, Vec<u8>)>,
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
    let digest = rtdb_value::unit_digest::UnitDigest::of(unit).0;
    let in_family = view.head.snapshot().closes_one([digest]);
    if matches!(in_family, Ok(true)) {
        return Ok(true);
    }
    let marked = view.reads.events(&erased_units::marker_table(), &erased_units::marker_id(unit))?.iter()
        .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .any(|event| matches!(event.operation, StoredOperation::Put(_)));
    is_closed(in_family, marked)
}

impl ViewPredecessor<'_, '_> {
    /// Notes what was not read, for the answer of the decision.
    fn lacks(&self, piece: Piece, table: &TableName) -> Refusal {
        self.lacking.get_or_init(|| (piece, table.clone()));
        Refusal::EvidenceUnavailable
    }
}

impl Predecessor for ViewPredecessor<'_, '_> {
    fn require_series_labels(
        &self, edit: &rtdb_typed::instant::Edit, admits: &dyn Fn(&rtdb_typed::instant::Sample) -> bool,
    ) -> std::result::Result<(), Refusal> {
        use rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey;
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let Some((first, last)) = edit.op.extent() else { return Ok(()); };
        let manifest = self.view.meta().instant_series();
        let cut = manifest.check_retained_version(self.head.cut.through).map_err(|_| Refusal::EvidenceUnavailable)?;
        let Some(store) = manifest.series_store(&key) else { return Ok(()); };
        for block in store.blocks().iter().filter(|block| block.created_at <= cut.version()) {
            // The judge has no budget to refuse with: a refusal here would answer for the labels.
            let samples = block.samples(|_| Ok(())).map_err(|_| Refusal::EvidenceUnavailable)?;
            let start = samples.partition_point(|sample| sample.at_micros < first);
            let end = samples.partition_point(|sample| sample.at_micros <= last);
            for (i, sample) in samples.iter().enumerate().take(end).skip(start) {
                if !block.retractions.at(cut).hides(i as u32) && !admits(sample) {
                    return Err(Refusal::ProtectedRowUnreadable);
                }
            }
        }
        Ok(())
    }

    fn arm_observations_loaded(&self, branch: adapter::Branch) -> bool { self.observed_arm == Some(branch) }

    fn binding_time(&self) -> rtdb_typed::erase::binding::BindingTime { self.binding_time }
    fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> { self.binding_adoption.as_deref() }

    fn unit_binding(&self, binding: &rtdb_typed::erase::binding::BindingRef, carrier: &adapter::Key)
        -> std::result::Result<rtdb_typed::erase::binding::BindingEvidence, Refusal>
    {
        self.bindings.get(binding).copied().ok_or_else(|| Refusal::BindingUnread {
            binding: binding.clone(),
            carrier: carrier.clone(),
        })
    }

    fn global_generation(&self, record: &rtdb_typed::submit::GlobalRef) -> Option<Version> {
        self.view.meta().global_generation_at(record, self.global_through)
    }

    fn global_guard_ordinal(&self, index: usize) -> Option<usize> {
        // The deciding view judges the assembled Submit, including all manifest parts at Publish.
        Some(index)
    }


    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor {
        self.generation_floors.get(protection).including_purge(self.family_erasures.purged_generation(protection))
    }

    fn head(&self) -> Head {
        self.head
    }

    fn label_column(&self, table: &TableName) -> Option<&str> {
        lookup::at(&self.label_columns, table).map(|name: &String| name.as_str())
    }

    fn receipt(&self, principal: &[u8; 32], key: &RetryIdentity) -> std::result::Result<Option<RetainedReceipt<adapter::Recorded>>, Refusal> {
        if rtdb_typed::submit::receipt_key(principal, key) != self.key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(None)
    }

    fn definition(&self, table: &TableName) -> std::result::Result<Option<&Defined>, Refusal> {
        Ok(lookup::at(&self.definitions, table))
    }

    fn declared_reaction_keys(&self, table: &TableName) -> &[rtdb_typed::changes::DeclaredReactionKey] {
        self.reaction_keys.get(table).map_or(&[], Vec::as_slice)
    }

    fn row(&self, table: &TableName, id: &[u8]) -> std::result::Result<Option<typed::Row>, Refusal> {
        let now = self.now();
        Ok(self.versions(table, id)?.iter().find(|row| row.valid.contains(now)).cloned())
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Cow::Borrowed(&[])); }
        lookup::at(&self.rows, &(table.clone(), id.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice()))
            .ok_or_else(|| self.lacks(Piece::Rows, table))
    }

    fn unread_cells(&self, table: &TableName, key: &[u8]) -> Option<&BTreeSet<String>> {
        self.unread_cells.get(&(table.clone(), key.to_vec()))
    }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> std::result::Result<rtdb_index::projection::VersionId, Refusal> {
        lookup::at(&self.expiry_versions, &(table.clone(), key.to_vec())).copied().ok_or_else(|| self.lacks(Piece::ExpiryEntries, table))
    }

    fn unique_holders(&self, read: &UniqueRead) -> std::result::Result<u64, Refusal> {
        self.unique_counts.get(read).copied().ok_or_else(|| Refusal::UniqueUnread(BTreeSet::from([read.clone()])))
    }

    fn scoped_holder(&self, read: &ScopedHolderRead) -> std::result::Result<Option<(ScopedHolder, typed::Row)>, Refusal> {
        self.scoped_holders.get(read).cloned().ok_or_else(|| Refusal::ScopedHoldersUnread(BTreeSet::from([read.clone()])))
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> std::result::Result<Vec<Cow<'_, typed::Row>>, Refusal> {
        match predicate.pinned_keys() {
            Some(_) if !self.definitions.contains_key(table) => Ok(Vec::new()),
            Some(keys) => {
                let mut rows = Vec::new();
                for key in keys {
                    let versions = self.rows.get(&(table.clone(), key)).ok_or_else(|| self.lacks(Piece::Rows, table))?;
                    rows.extend(versions.iter().map(Cow::Borrowed));
                }
                Ok(rows)
            }
            None => self.sought.get(predicate).map(|rows| rows.iter().map(Cow::Borrowed).collect())
                .ok_or_else(|| self.lacks(Piece::Rows, table)),
        }
    }

    fn changes(&self, predicate: &Predicate, after: Version) -> std::result::Result<&TableChanges, ChangeError> {
        match self.changes.get(&(predicate.clone(), after)) {
            Some(Ok(changes)) => Ok(changes),
            Some(Err(error)) => Err(*error),
            None => {
                self.lacks(Piece::Changes, &predicate.table);
                Err(ChangeError::Unavailable)
            }
        }
    }

    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> std::result::Result<&IndexedGuardSelection, IndexedGuardError> {
        self.indexed_guards.get(&(predicate.clone(), since)).ok_or_else(|| {
            self.lacks(Piece::Changes, &predicate.table);
            IndexedGuardError::History(ChangeError::Unavailable)
        })?.as_ref().map_err(|error| *error)
    }

    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> std::result::Result<Option<Version>, WitnessError> {
        match self.witnesses.get(sealed).ok_or(WitnessError::Invalid)? {
            WitnessCheck::Invalid => Err(WitnessError::Invalid),
            WitnessCheck::TooOld { answer_floor } => Err(WitnessError::TooOld { answer_floor: *answer_floor }),
            WitnessCheck::Checked { first, expiry } =>
                Ok(witness_line::ended(first.map(|at| at.0), expiry.map(|at| at.0), time.0, self.head.cut.through.0).map(Version)),
        }
    }

    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], _: Timestamp) -> std::result::Result<Option<Version>, WitnessError> {
        match self.answers.get(&(sealed.to_vec(), rtdb_typed::recorded_answer::recipe_digest(recipe))) {
            Some(WitnessCheck::Checked { first, .. }) => Ok(*first),
            Some(WitnessCheck::TooOld { answer_floor }) => Err(WitnessError::TooOld { answer_floor: *answer_floor }),
            Some(WitnessCheck::Invalid) | None => Err(WitnessError::Invalid),
        }
    }

    fn unit_versions(&self) -> std::result::Result<&[UnitVersion], Refusal> {
        Ok(&self.unit_versions)
    }

    fn unnamed_versions(&self, table: &TableName, key: &[u8]) -> usize {
        self.unnamed_versions.get(&(table.clone(), key.to_vec())).copied().unwrap_or(0)
    }

    fn row_ends(&self, table: &TableName, key: &[u8]) -> std::result::Result<rtdb_typed::submit::RowEnds, Refusal> {
        self.row_ends.get(&(table.clone(), key.to_vec())).cloned().ok_or(Refusal::EvidenceUnavailable)
    }

    fn erases_in_parts(&self) -> bool { true }

    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> std::result::Result<Vec<adapter::FamilyHoldVersion>, Refusal> {
        let versions = self.hold_family.as_deref().ok_or(Refusal::EvidenceUnavailable)?;
        let issuer = self.view.cut.basis.database_id();
        // A version without an image here, of a dropped table or an earlier generation, is copied from the captured evidence.
        let lookup = self.family_lookup.get_or_init(|| FamilyLookup::of(&self.unit_versions, versions));
        let named: BTreeSet<usize> = units.iter().filter_map(|unit| lookup.family.get(unit)).flatten().copied().collect();
        let mut seen = BTreeMap::new();
        let mut selected = Vec::new();
        for version in named.into_iter().filter_map(|at| versions.get(at)) {
            let key = (version.source.table.clone(), version.source.key.clone(), version.source.version);
            let image = (&version.source.row, version.label_column.as_deref());
            let own = if version.database.0 == issuer { lookup.local.get(&key).and_then(|at| self.unit_versions.get(*at)) } else { None };
            let own = own.map(|local| (&local.row, self.label_column(&version.source.table)) == image);
            let slot = (version.database.0, key);
            let prior = seen.get(&slot).map(|prior| *prior == image);
            match copied(own, prior, version.presence == adapter::CopyPresence::Absent) {
                Copied::Contradicted => return Err(Refusal::EvidenceUnavailable),
                Copied::Held => {}
                Copied::Taken { local } => {
                    seen.insert(slot, image);
                    // §2.10-H.15.7: a pre-copied version that is also the issuer's own is judged here once, and copied by neither path.
                    let presence = if local { adapter::CopyPresence::PresentLocal } else { version.presence };
                    selected.push(adapter::FamilyHoldVersion { presence, ..version.clone() });
                }
            }
        }
        Ok(selected)
    }

    fn has_open_ancestor(&self) -> bool { self.has_open_ancestor }

    fn require_hold_destinations(&self, mut keys: BTreeSet<Vec<u8>>) -> std::result::Result<(), Refusal> {
        let table = typed::legal_hold_definition().table;
        keys.retain(|key| !self.rows.contains_key(&(table.clone(), key.clone())));
        if keys.is_empty() { Ok(()) } else { Err(Refusal::HoldDestinationsUnread(keys)) }
    }

    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> std::result::Result<SectionCoverage, Refusal> {
        self.coverage.get(&(table.clone(), *identity)).copied().ok_or_else(|| self.lacks(Piece::Coverage, table))
    }

    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> std::result::Result<Vec<HeldDeadline>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Vec::new()); }
        self.deadlines.get(&(table.clone(), key.map(<[u8]>::to_vec))).cloned().ok_or_else(|| self.lacks(Piece::Deadlines, table))
    }

    fn ended_deadlines(&self, table: &TableName, key: &[u8], erased: &[VersionAt]) -> std::result::Result<Vec<HeldDeadline>, Refusal> {
        // A row that is not among them has no version that an erase names, so none of its deadlines has ended.
        let Some(asked) = self.asked.get(&(table.clone(), key.to_vec())) else { return Ok(Vec::new()) };
        let erased = erased.iter().map(|at| EraseMark { time: at.system_from, version: at.version, ordinal: at.ordinal }).collect();
        Ok(asked.ended(&erased))
    }
}

/// Reads coverage at the decision basis for the new projections of either definition arm.
fn definition_coverage(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, submit: &adapter::Submit,
) -> Result<BTreeMap<(TableName, [u8; 32]), SectionCoverage>> {
    let time = view.cut.system_time;
    let mut keys = BTreeSet::new();
    for target in submit.definitions() {
        let table = &target.table;
        let Some(defined) = definitions.get(table) else { continue };
        let Ok(next) = target.evolution(&defined.def) else { continue };
        let generation = view.meta().definition_at_version(&table.table_ref(), view.cut.basis.version()).map_or(0, |definition| definition.generation);
        keys.extend(rtdb_typed::index_projection::unmaintained(&next, &defined.def)
            .map(|(_, identity)| (table, identity, generation)));
    }
    for condition in submit
        .all_ops()
        .filter_map(|op| match op {
            adapter::Mutation::RequireUnique(condition) => Some(condition),
            _ => None,
        })
        .chain(submit.alternative.iter().flat_map(|alt| alt.condition.unique_conditions()))
    {
        let Some(defined) = definitions.get(&condition.table) else { continue };
        if defined.def.index(&condition.index).is_some() {
            continue;
        }
        let Some(staged) = defined
            .live_staged(time.0)
            .find(|stage| stage.index.name == condition.index)
        else {
            continue;
        };
        if !matches!(staged.index.kind, rtdb_typed::model::IndexKind::Ordered { .. }) {
            continue;
        }
        let generation = view.meta().definition_at_version(&condition.table.table_ref(), view.cut.basis.version()).map_or(0, |definition| definition.generation);
        keys.extend(
            rtdb_typed::index_projection::staged_projections(&defined.def, staged)
                .map(|projection| (&condition.table, projection.identity(), generation)),
        );
    }
    let answers = all_read(keys.into_iter().map(|(table, identity, generation)| {
        let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;
        Ok(((table.clone(), identity), coverage.counts()))
    }))?;
    Ok(answers.into_iter().collect())
}

/// Every typed table's definition at the head, `sys.held` and the escrowed bounds' tables (SHARD-v2 R59) included.
pub(in crate::transact) fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, Defined>> {
    definitions_arc(view).map(|defs| (*defs).clone())
}

#[derive(Default)]
struct CachedDefinitions(std::sync::OnceLock<(u64, std::sync::Arc<BTreeMap<TableName, Defined>>)>);

/// Cached variant of [`definitions`]: shares the decoded `sys.definitions` map across every concurrent
/// resolver and rebind check on the same immutable [`rtdb_fold_persisted::snapshot::Snapshot`].
pub(in crate::transact) fn definitions_arc(view: &View<'_>) -> Result<std::sync::Arc<BTreeMap<TableName, Defined>>> {
    let registry = cells::definitions();
    let rows = view.reads.range(&registry, &[], &[])?;
    let can_cache = view.cut == view.head.cut() && view.reads.cut() == view.head.cut();
    let generation = view.meta().table(&registry).map_or(0, |definition| definition.generation);
    if can_cache {
        let slot = view.head.snapshot().memo(CachedDefinitions::default);
        if let Some((cached_gen, cached)) = slot.0.get() && *cached_gen == generation {
            return Ok(std::sync::Arc::clone(cached));
        }
        let decoded = std::sync::Arc::new(decode_definitions_from_rows(view, view.cut, &registry, rows)?);
        let _ = slot.0.set((generation, std::sync::Arc::clone(&decoded)));
        return Ok(decoded);
    }
    decode_definitions_from_rows(view, view.cut, &registry, rows).map(std::sync::Arc::new)
}

pub(super) fn definitions_at(view: &View<'_>, cut: Cut) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let rows = view.reads.range(&registry, &[], &[])?;
    decode_definitions_from_rows(view, cut, &registry, rows)
}

fn decode_definitions_from_rows(
    view: &View<'_>,
    cut: Cut,
    registry: &TableRef,
    rows: &[(Vec<u8>, Vec<StoredEvent>)],
) -> Result<BTreeMap<TableName, Defined>> {
    let mut definitions: BTreeMap<TableName, Defined> = std::iter::once(typed::legal_hold_definition())
        .chain(rtdb_typed::bound::ledger_tables()).map(|def| (def.table.clone(), Defined::fresh(def))).collect();
    for (_, events) in rows {
        let history = unmasked(view, registry, events);
        let Some(StoredOperation::Put(stored)) = history.iter()
            .find(|event| cut == view.cut || !event_after(event, cut)).map(|event| &event.operation) else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}
