//! `rtdb.data.v1.Submit` over typed tables, resolved in the ordered transaction pipeline (`dev/doc/typed-tables.adoc`).
//!
//! A typed table is an ordinary table: each row's entity id is its `_id` bytes under the keyed iid, stored as
//! [`cells`] describes, with its definition a row of the registry [`cells::definitions`].
//! A submission resolves against [`ViewPredecessor`], the immutable predecessor the prefetched view gives it, and its
//! typed writes are lowered to ordinary declarations, puts, deletes and erases.
//! Its record carries its submit frame, which a follower checks the record against instead of resolving it again.

use std::borrow::Cow;
use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use rtdb_typed::place_census;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::index_key::{KeyRange, split_ordered_place};
use rtdb_value::coord::{LogCut, LogId, Version};
use rtdb_value::labels::RowAccess;

use super::candidate::{Candidate, Decided};
use super::decide::Decision;
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{Effect, event_after, event_version, point, typed_point, whole_table};
use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
use rtdb_fold_core::erasure::{EraseMark, Slot};
use super::state::View;
use super::*;
use {rtdb_typed::judge::{BatchOutcome, Resolution, SubmitJudge}, crate::adapter::SubmitFrame};
use super::frame::GrantedTime;
use rtdb_typed::submit::{self as adapter, ChangeError, Evidence, ExpiredEvent, Head, HeldDeadline, IndexedGuardBasis, IndexedGuardError, IndexedGuardSelection, Predecessor, Refusal, RetainedReceipt, TableChanges, UniqueRead, UnitVersion, VersionAt};
use {
    crate::typed::cells,
    rtdb_typed::{filter::Predicate, seek::{self as index, Index, PlaceSeeks}, model::{self as typed, Defined, SectionCoverage, TableDef, TableName}},
};
use crate::erased_units;
use rtdb_index::{footprint::{Effect as Matched, Use}, section::{SectionKey, SignedEntry}, witness::WitnessEvidence};
use rtdb_typed::recorded_answer::RecordedAnswer;

/// Writer-internal lowered operation produced by [`lower`] for an adapter submission, in the submission's order.
/// Keeps `EraseVersions` strictly writer-internal: no [`Effects`] branch can carry it.
pub(super) enum LoweredOp {
    Catalog(CatalogEffect),
    /// A typed table's row or index storage uses binary keys and its own definition registry.
    TypedStorage { table: TableRef, columns: StructFields<LogicalType> },
    Row(RowEffect),
    EraseVersions {
        table: TableRef,
        id: EntityId,
        versions: Vec<EraseMark>,
        permit_digest: Option<[u8; 32]>,
        /// Whether the row's visible version is among them, so the erase removes the row.
        ends_visible: bool,
    },
    /// The units the selected arm's erases close, each marked in [`erased_units::marker_table`].
    CloseUnits(BTreeSet<Vec<u8>>),
    FoldExpired { table: TableName, place: Vec<u8>, projection: [u8; 32], events: BTreeSet<ExpiredEvent> },
}

/// The units the operations of the selected arm erase, which its batch closes.
pub(super) fn closed_units(submit: &adapter::Submit, branch: adapter::Branch) -> Result<BTreeSet<Vec<u8>>> {
    let ops = match branch {
        adapter::Branch::Primary => submit.ops.as_slice(),
        adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
    };
    Ok(ops.iter().filter_map(|op| match op {
        adapter::Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
        _ => None,
    }).flatten().collect())
}

/// How long an adapter receipt answers a retry by default, as the lifecycle's retry keys do.
pub const ADAPTER_RECEIPT_RETENTION: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// The retention of an adapter receipt configured to `configured` in a database keeping `history_window`: bounded by the
/// window, past which the guards a retry was judged under are no longer readable.
pub fn adapter_receipt_retention(configured: std::time::Duration, history_window: std::time::Duration) -> std::time::Duration {
    configured.min(history_window)
}

/// Whether a receipt, or a retry, stamped `time` has expired once the folded keeper-witnessed lower bound on now
/// passes it by `retention`. The node's clock never decides it, so every replica of the log agrees.
pub(super) fn receipt_expired(time: Timestamp, retention: std::time::Duration, witnessed_lo: Option<Timestamp>) -> bool {
    let retention = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
    witnessed_lo.is_some_and(|lo| lo.0 >= time.0.saturating_add(retention))
}

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the rows each `absent` guard that pins no `_id` seeks at its places, the change index entries
/// of each `unchanged` guard's places after its basis, and that basis's batch time. Only a guard selecting every place,
/// which admission grants the writer epoch alone, seeks a whole table or its whole change index.
/// What these reads reveal (a family's member places, the rows a change, unit or expiry entry names, the tables an
/// erase reaches) the next round reads.
pub(super) fn read_keys(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &dyn Fn(&TableRef) -> rtdb_value::id::PlacementClass, request: &super::AdapterSubmission,
    keys: &mut BTreeSet<ReadKey>,
) {
    let submit = &request.submit;
    let typed_point = |table: &TableRef, key: &[u8]| typed_point(lineage_keys, &class(table), table, key);
    keys.insert(whole_table(&cells::definitions()));
    for (table, key) in submit.rows() {
        keys.insert(typed_point(&table.table_ref(), &key));
    }
    for unit in submit.put_units() {
        keys.insert(point(lineage_keys, &erased_units::marker_table(), &erased_units::marker_id(&unit)));
    }
    // Every parent of a table a definition names, which its commit deletes where the definition ends a bound (SHARD-v2 R59): one key
    // range of `sys.bounds`, at home.
    for table in rtdb_typed::bound::defined_tables(submit) {
        keys.insert(range(&rtdb_typed::bound::bounds_table().table.table_ref(), rtdb_typed::bound::parents_range(&table)));
    }
    for (table, key) in submit.removable() {
        keys.extend(deadline_ranges(&table.table_ref(), key.as_deref()).into_iter().map(|range| ReadKey::Seek {
            table: rtdb_fold_persisted::row_deadlines::row_deadlines_table(), lo: range.0, hi: range.1,
        }));
    }
    for guard in submit.all_guards() {
        if guard.indexed_basis().is_some() { continue; }
        match guard {
            adapter::Guard::Absent { predicate } => match predicate.pinned_keys() {
                Some(pinned) => keys.extend(pinned.iter().map(|key| typed_point(&predicate.table.table_ref(), key))),
                None if request.staged_absent.contains_key(predicate) => {
                    let (through, _) = request.staged_absent[predicate];
                    keys.extend(change_keys(predicate, through));
                    keys.insert(ReadKey::BatchTime { pos: through });
                }
                None => keys.extend(sought_keys(predicate)),
            },
            adapter::Guard::Unchanged { predicate, since } => {
                let after = request.staged_unchanged.get(&(predicate.clone(), *since)).map_or(*since, |(through, _)| *through);
                keys.extend(change_keys(predicate, after));
                keys.insert(ReadKey::BatchTime { pos: *since });
            }
            adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } => {}
        }
    }
}

fn range(table: &TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Seek { table: table.clone(), lo, hi }
}

/// How an `absent` guard that pins no `_id` seeks its rows.
enum GuardSeek {
    /// The `units` entries of the unit its filter requires, at every place.
    Units(Vec<u8>),
    /// The expiry index, at each place and family, where its filter bounds `_expires` above.
    Expires(Option<i64>, i64),
    /// The rows at its places ([`PlaceSeeks`]), the whole table where it selects every place.
    Places,
}

impl GuardSeek {
    fn of(predicate: &Predicate) -> Self {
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
fn sought_keys(predicate: &Predicate) -> Vec<ReadKey> {
    let name = &predicate.table;
    match GuardSeek::of(predicate) {
        GuardSeek::Units(unit) => vec![range(&Index::Units.of(name), index::unit_entries(&unit))],
        GuardSeek::Expires(from, to) => {
            let expires = Index::Expires.of(name);
            predicate.places.iter().map(|place| range(&expires, index::expiring_at(place, from, Some(to))))
                .chain(predicate.families.iter().map(|family| range(&expires, index::family_entries(family))))
                .collect()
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
fn change_keys(predicate: &Predicate, since: u64) -> Vec<ReadKey> {
    let changes = Index::Changes.of(&predicate.table);
    PlaceSeeks::of(predicate).change_ranges(since).into_iter().map(|entries| range(&changes, entries)).collect()
}

fn entity_id(id: &[u8]) -> EntityId {
    EntityId::Binary(id.to_vec())
}

/// The adapter's view of the decision's head.
fn head(view: &View<'_>) -> Head {
    let position = view.cut.basis.position();
    Head {
        cut: LogCut { log: LogId::of(view.cut.basis.database), through: Version(position) },
        time: (position > 0).then_some(view.cut.system_time),
    }
}

/// The predecessor a submission resolves against, read once from the prefetched view: the definitions, the visible
/// versions of every row it names, the rows each `absent` guard seeks at its places, the changes at each `unchanged`
/// guard's places, the versions its erases reach, whether an erase closed each unit a row it puts or reads carries,
/// and its receipt.
struct ViewPredecessor<'view, 'reads> {
    view: &'view View<'reads>,
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    family_erasures: std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    head: Head,
    key: Vec<u8>,
    publication_manifest: Option<[u8; 32]>,
    receipt: Option<RetainedReceipt>,
    definitions: BTreeMap<TableName, Defined>,
    label_columns: BTreeMap<TableName, String>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    unique_counts: BTreeMap<UniqueRead, u64>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
    witnesses: BTreeMap<Vec<u8>, WitnessCheck>,
    answers: BTreeMap<(Vec<u8>, [u8; 32]), WitnessCheck>,
    unit_versions: Vec<UnitVersion>,
    /// Each unit read, with whether an erase at or before the head closed it.
    erased: BTreeMap<Vec<u8>, bool>,
    /// Coverage at the decision basis for each new projection a define names.
    coverage: BTreeMap<(TableName, [u8; 32]), SectionCoverage>,
    /// The row deadlines armed at the head on each row a branch may remove (by key) and each table it may drop (no
    /// key): the deadlines a removal cancels.
    deadlines: BTreeMap<(TableName, Option<Vec<u8>>), Vec<HeldDeadline>>,
    has_open_ancestor: bool,
    /// Where a row's spend of an escrowed bound is charged (SHARD-v2 R59): `None` while no shard owns a placed range, when every
    /// row spends `Home`'s block.
    bound_owners: Option<BoundOwners>,
}

/// The owner of a typed row's cell at the head: the shard whose block of a bound the row spends.
struct BoundOwners {
    locator: crate::typed::placer::Locator,
    placement: rtdb_fold_persisted::history::ShardPlacement,
}

impl<'view, 'reads> ViewPredecessor<'view, 'reads> {
    fn read(
        view: &'view View<'reads>, key: Vec<u8>, request: &super::AdapterSubmission, stored: Option<&StoredReceipt>,
        retention: std::time::Duration, assigned: Option<Timestamp>, typed_places: crate::typed::placer::TypedPlaces,
        answer_replays: Option<&super::answer_replay::AnswerReplays>,
    ) -> Result<Self> {
        let submit = &request.submit;
        let head = head(view);
        let retention = adapter_receipt_retention(retention, view.meta().readable_window());
        let expired = |time: Timestamp| receipt_expired(time, retention, view.meta().witnessed_lo());
        let receipt = match stored {
            Some(stored) if expired(stored.receipt.system_time) => Some(RetainedReceipt::Expired),
            Some(stored) => Some(retained(stored, head.cut.log)?),
            None => None,
        };
        let mut predecessor = Self {
            view,
            generation_floors: view.meta().generation_floors().clone(),
            family_erasures: view.head.snapshot().lineage_erasures().clone(),
            head, key, publication_manifest: request.publication_manifest, receipt,
            definitions: BTreeMap::new(), label_columns: BTreeMap::new(), rows: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            unique_counts: BTreeMap::new(), sought: BTreeMap::new(),
            changes: BTreeMap::new(), indexed_guards: BTreeMap::new(), witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), erased: BTreeMap::new(),
            coverage: BTreeMap::new(), deadlines: BTreeMap::new(),
            has_open_ancestor: !view.meta().ancestors().is_empty() && !request.closed_ancestors,
            bound_owners: view.meta().shard_placement().has_placed_owners().then(|| BoundOwners {
                locator: crate::typed::placer::Locator::new(view.head, typed_places),
                placement: view.meta().shard_placement().clone(),
            }),
        };
        if predecessor.receipt.is_some() {
            return Ok(predecessor);
        }
        predecessor.definitions = definitions(view)?;
        let Some(assigned) = assigned else { return Ok(predecessor) };
        if submit.fit_condition().is_some() {
            if rtdb_typed::bound::require_fit_clearance(submit, &request.visibility, &predecessor, assigned.0).is_err() {
                return Ok(predecessor);
            }
        }
        let assigned = Some(assigned).filter(|time| submit.within.is_none_or(|within| within.judge(*time).is_ok()));
        predecessor.label_columns = predecessor.definitions.keys().filter_map(|table| {
            let visibility = view.meta().visibility(&table.table_ref())?;
            Some((table.clone(), visibility.column.clone()))
        }).collect();
        predecessor.coverage = definition_coverage(view, &predecessor.definitions, submit)?;
        let mut ids: BTreeSet<(TableName, Vec<u8>)> = submit.rows();
        for guard in submit.all_guards() {
            if let adapter::Guard::Answer { sealed, recipe } = guard {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if predecessor.answers.contains_key(&key) { continue; }
                let result = match (assigned, request.answers.get(&key)) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them
                    // (SHARD-v2 R38): the witness's verdict is theirs, and an answer a changed witness flags is re-evaluated
                    // exactly over every owner's rows and signed kept-count partials.
                    (Some(time), Some(Ok(answer))) => answer_changed(
                        view, &predecessor.definitions, answer, request.visibility.read_scope(), time,
                        request.owner_judgments.get(sealed).copied(), request.owner_kept.as_ref().map(|kept| kept.0.as_ref()),
                        answer_replays.map(|replays| (replays, &key)),
                    )?,
                    (Some(_), Some(Err(error))) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                predecessor.answers.insert(key, result);
                continue;
            }
            if let adapter::Guard::Witnessed { sealed } = guard {
                if predecessor.witnesses.contains_key(sealed) { continue; }
                let result = match request.witnesses.get(sealed) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them (SHARD-v2 R43).
                    Some(Ok(_)) if request.owner_judgments.contains_key(sealed) => match request.owner_judgments[sealed] {
                        super::OwnerJudgment::Invalid => WitnessCheck::Invalid,
                        super::OwnerJudgment::Checked { first, expiry } => WitnessCheck::Checked { first, expiry },
                    },
                    Some(Ok(witness)) => witnessed_changes(view, &predecessor.definitions, witness, request.visibility.read_scope(), false)?,
                    Some(Err(error)) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                predecessor.witnesses.insert(sealed.clone(), result);
                continue;
            }
            let Some(predicate) = guard.predicate() else { unreachable!("witness handled above") };
            let Some(def) = predecessor.definitions.get(&predicate.table) else { continue };
            let predicate = if let Some((predicate, since)) = guard.indexed_basis() {
                if assigned.is_none() || predicate.check_read(&def.def).is_err() { continue; }
                let key = (predicate.clone(), since);
                if let std::collections::btree_map::Entry::Vacant(slot) = predecessor.indexed_guards.entry(key.clone()) {
                    slot.insert(indexed_guard_selection(
                        view, &predecessor.definitions, predicate, since, request.visibility.read_scope(),
                        request.owner_indexed_guards.get(&key),
                    )?);
                }
                let Some(data) = predecessor.indexed_guards[&key].as_ref().ok().and_then(|selection| selection.data.as_ref()) else { continue; };
                data
            } else { predicate };
            match guard {
                adapter::Guard::Absent { .. } => match predicate.pinned_keys() {
                    Some(pinned) => ids.extend(pinned.into_iter().map(|key| (predicate.table.clone(), key))),
                    None => if !predecessor.sought.contains_key(predicate) {
                        let rows = match staged_absence_rows(view, def, predicate, request.staged_absent.get(predicate))? {
                            Some(rows) => rows,
                            None => sought_rows(view, def, predicate)?,
                        };
                        predecessor.sought.insert(predicate.clone(), rows);
                    },
                },
                adapter::Guard::Unchanged { since, .. } => {
                    let since = Version(*since);
                    if !predecessor.changes.contains_key(&(predicate.clone(), since)) {
                        let prefix = request.staged_unchanged.get(&(predicate.clone(), since.0));
                        let changes = if since > head.cut.through { Err(ChangeError::Unavailable) }
                            else { staged_place_changes(view, def, predicate, since, prefix)? };
                        predecessor.changes.insert((predicate.clone(), since), changes);
                    }
                }
                adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } => unreachable!("sealed guards handled above"),
            }
        }
        for (table, id) in ids {
            let Some(def) = predecessor.definitions.get(&table) else { continue };
            let rows = entity_rows(view, def, &id)?;
            if let Some(time) = assigned
                && rtdb_typed::index_projection::expiry_fold_projections(def, time.0).next().is_some()
                && rows.iter().any(|row| row.valid.contains(time.0) && !row.live_at(time.0))
            {
                let event = expired_event(view, &table.table_ref(), &id, time)?.ok_or_else(invalid_record)?;
                predecessor.expiry_versions.insert((table.clone(), id.clone()), event.version);
            }
            predecessor.rows.insert((table, id), rows);
        }
        // The parents of every bound of a table a definition names, read whole: the judge deletes those the definition ends, and every
        // block they list, in the same commit (SHARD-v2 R59).
        let parents = predecessor.definitions.get(&rtdb_typed::bound::bounds_table().table).ok_or_else(invalid_record)?;
        let parents_table = parents.def.table.table_ref();
        let bounded = rtdb_typed::bound::defined_tables(submit).into_iter()
            .filter(|table| predecessor.definitions.get(table).is_some_and(|defined| rtdb_typed::bound::bounded(&defined.def).next().is_some()));
        let sought = all_read(bounded.map(|table| {
            let predicate = rtdb_typed::bound::parents_of(&table);
            let mut rows = Vec::new();
            for (id, events) in seeks(view, &parents_table, [rtdb_typed::bound::parents_range(&table)])?.into_iter().flatten() {
                rows.extend(cells::visible_rows(parents, id, unmasked(view, &parents_table, events).iter())?);
            }
            Ok((predicate, rows))
        }))?;
        predecessor.sought.extend(sought);
        if submit.erases() {
            predecessor.unit_versions = unit_versions(view, &predecessor.definitions, &submit.erased_units())?;
            for version in &predecessor.unit_versions {
                let key = (version.table.clone(), version.row.key());
                if !predecessor.rows.contains_key(&key) {
                    let def = &predecessor.definitions[&version.table];
                    let rows = entity_rows(view, def, &key.1)?;
                    predecessor.rows.insert(key, rows);
                }
            }
        }
        let erased_rows = predecessor.unit_versions.iter().map(|version| (version.table.clone(), Some(version.row.key())));
        let removable: BTreeSet<_> = submit.removable().into_iter().chain(erased_rows)
            .filter(|(table, _)| predecessor.definitions.contains_key(table)).collect();
        let held = all_read(removable.into_iter().map(|(table, key)| {
            let held = held_deadlines(view, &table.table_ref(), key.as_deref())?;
            Ok(((table, key), held))
        }))?;
        predecessor.deadlines.extend(held);
        let read_units = predecessor.rows.values().flatten().flat_map(|row| row.units.iter().cloned());
        let held_generations = predecessor.unit_versions.iter().filter(|version| !version.table.is_held())
            .flat_map(|version| version.row.units.iter())
            .filter(|unit| rtdb_value::unit_digest::GenerationUnit::from_unit(unit).is_some()).cloned();
        for unit in submit.put_units().into_iter().chain(read_units).chain(held_generations) {
            if !predecessor.erased.contains_key(&unit) {
                let closed = erased_unit(view, &unit)?;
                predecessor.erased.insert(unit, closed);
            }
        }
        Ok(predecessor)
    }

    fn now(&self) -> i64 { self.head.time.map_or(i64::MIN, |time| time.0) }

    /// Reads the bound rows the judge asked for ([`Refusal::BoundUnread`]) at the same view, every one in this round, so the next
    /// judgement runs over them. `false` where it read nothing new: a row that lies at another shard and that this view cannot reach.
    fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>) -> Result<bool> {
        let fresh: Vec<(TableName, Vec<u8>)> = keys.into_iter().filter(|key| !self.rows.contains_key(key)).collect();
        if fresh.is_empty() {
            return Ok(false);
        }
        let read = all_read(fresh.into_iter().map(|(table, key)| {
            let defined = self.definitions.get(&table).ok_or_else(invalid_record)?;
            let rows = entity_rows(view, defined, &key)?;
            Ok(((table, key), rows))
        }))?;
        self.rows.extend(read);
        Ok(true)
    }
}

impl rtdb_typed::erase::ErasedUnits for ViewPredecessor<'_, '_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        self.erased.get(unit).copied().ok_or_else(super::db_writer::need_reads)
    }
}

/// Whether an erase at or before the view's head closed `unit`: an erase ledger of the fork family names it, a shard's
/// ledger holds it, or its marker row holds a version.
pub(super) fn erased_unit(view: &View<'_>, unit: &[u8]) -> Result<bool> {
    let digest = rtdb_value::unit_digest::UnitDigest::of(unit).0;
    if view.head.snapshot().lineage_erasures().closes(&digest) || view.meta().shard_placement().is_unit_erased(&digest) {
        return Ok(true);
    }
    Ok(view.reads.history(&erased_units::marker_table(), &erased_units::marker_id(unit))?.iter().any(|version| version.cells.is_some()))
}

impl super::TransactState {
    /// Read only the definition registry in the first round, since only public non-expiring guards are eligible.
    pub fn staged_guard_reads() -> BTreeSet<ReadKey> { BTreeSet::from([whole_table(&cells::definitions())]) }

    pub fn check_staged_guards(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, part: &crate::publication::Part,
    ) -> Result<super::Lookup<Option<rtdb_fold_persisted::history::StagedUnchangedPrefix>>> {
        use rtdb_fold_persisted::history::StagedUnchangedPrefix;
        super::receipts::lookup_view(reads, self.head(), |view| {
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

    /// Point reads for the local closure markers of all units in a proposed Stage.
    pub fn staging_unit_reads(&self, units: &BTreeSet<Vec<u8>>) -> BTreeSet<ReadKey> {
        let lineage_keys = self.head().snapshot().lineage_keys();
        let table = erased_units::marker_table();
        units.iter().map(|unit| point(lineage_keys, &table, &erased_units::marker_id(unit))).collect()
    }

    /// Uses the same folded closures as a typed row decision, at this Stage's held head.
    pub fn require_staging_units_open(
        &self, reads: &rtdb_fold_persisted::persisted::ReadSet, units: &BTreeSet<Vec<u8>>,
    ) -> Result<super::Lookup<()>> {
        super::receipts::lookup_view(reads, self.head(), |view| {
            for unit in units {
                if erased_unit(view, unit)? { return Err(Anomaly::erased(unit.clone())); }
            }
            Ok(())
        })
    }
}

impl Predecessor for ViewPredecessor<'_, '_> {
    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor {
        self.generation_floors.get(protection).including_purge(self.family_erasures.purged_generation(protection))
    }

    fn head(&self) -> Head {
        self.head
    }

    fn label_column(&self, table: &TableName) -> Option<&str> {
        self.label_columns.get(table).map(String::as_str)
    }

    fn receipt(&self, principal: &[u8; 32], key: &[u8]) -> std::result::Result<Option<RetainedReceipt>, Refusal> {
        if crate::adapter::submission_key(principal, key, self.publication_manifest) != self.key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(self.receipt.clone())
    }

    fn definition(&self, table: &TableName) -> std::result::Result<Option<&Defined>, Refusal> {
        Ok(self.definitions.get(table))
    }

    fn row(&self, table: &TableName, id: &[u8]) -> std::result::Result<Option<typed::Row>, Refusal> {
        let now = self.now();
        Ok(self.versions(table, id)?.iter().find(|row| row.valid.contains(now)).cloned())
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Cow::Borrowed(&[])); }
        self.rows.get(&(table.clone(), id.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice())).ok_or(Refusal::EvidenceUnavailable)
    }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> std::result::Result<rtdb_index::projection::VersionId, Refusal> {
        self.expiry_versions.get(&(table.clone(), key.to_vec())).copied().ok_or(Refusal::EvidenceUnavailable)
    }

    fn unique_holders(&self, read: &UniqueRead) -> std::result::Result<u64, Refusal> {
        self.unique_counts.get(read).copied().ok_or_else(|| Refusal::UniqueUnread(BTreeSet::from([read.clone()])))
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> std::result::Result<Vec<Cow<'_, typed::Row>>, Refusal> {
        match predicate.pinned_keys() {
            Some(_) if !self.definitions.contains_key(table) => Ok(Vec::new()),
            Some(keys) => {
                let mut rows = Vec::new();
                for key in keys {
                    let versions = self.rows.get(&(table.clone(), key)).ok_or(Refusal::EvidenceUnavailable)?;
                    rows.extend(versions.iter().map(Cow::Borrowed));
                }
                Ok(rows)
            }
            None => self.sought.get(predicate).map(|rows| rows.iter().map(Cow::Borrowed).collect()).ok_or(Refusal::EvidenceUnavailable),
        }
    }

    fn bound_group_clears(
        &self, key: &rtdb_typed::bound::BoundKey, token: rtdb_value::labels::ReaderScopeToken, at: Timestamp,
    ) -> std::result::Result<bool, Refusal> {
        let unavailable = |_| Refusal::EvidenceUnavailable;
        let table = key.table.table_ref();
        let generation = self.view.meta().table(&table).ok_or(Refusal::EvidenceUnavailable)?.generation;
        let defined = self.definitions.get(&key.table).ok_or(Refusal::EvidenceUnavailable)?;
        let identity = rtdb_typed::index_projection::clearance_identity(&defined.def, &key.index).ok_or(Refusal::EvidenceUnavailable)?;
        let coverage = self.view.reads.coverage(&table, identity, generation);
        let support = self.view.reads.clearance(&table, CountRange::TotalClearance {
            identity, generation, scope: key.scope.clone(), token: token.0, at,
        });
        if !coverage.map_err(unavailable)?.complete() { return Err(Refusal::EvidenceUnavailable); }
        Ok(support.map_err(unavailable)?.clears())
    }

    fn changes(&self, predicate: &Predicate, after: Version) -> std::result::Result<&TableChanges, ChangeError> {
        match self.changes.get(&(predicate.clone(), after)) {
            Some(Ok(changes)) => Ok(changes),
            Some(Err(error)) => Err(*error),
            None => Err(ChangeError::Unavailable),
        }
    }

    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> std::result::Result<&IndexedGuardSelection, IndexedGuardError> {
        self.indexed_guards.get(&(predicate.clone(), since)).ok_or(IndexedGuardError::History(ChangeError::Unavailable))?
            .as_ref().map_err(|error| *error)
    }

    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> std::result::Result<Option<Version>, Refusal> {
        match self.witnesses.get(sealed).ok_or(Refusal::InvalidReadWitness)? {
            WitnessCheck::Invalid => Err(Refusal::InvalidReadWitness),
            WitnessCheck::Checked { first, expiry } =>
                Ok(first.or_else(|| expiry.filter(|expiry| *expiry <= time).map(|_| self.head.cut.through))),
        }
    }

    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], _: Timestamp) -> std::result::Result<Option<Version>, Refusal> {
        match self.answers.get(&(sealed.to_vec(), rtdb_typed::recorded_answer::recipe_digest(recipe))) {
            Some(WitnessCheck::Checked { first, .. }) => Ok(*first),
            Some(WitnessCheck::Invalid) | None => Err(Refusal::InvalidReadWitness),
        }
    }

    fn unit_versions(&self) -> std::result::Result<&[UnitVersion], Refusal> {
        Ok(&self.unit_versions)
    }

    fn family_hold_versions(&self, _: &BTreeSet<Vec<u8>>) -> Vec<adapter::FamilyHoldVersion> { Vec::new() }

    fn has_open_ancestor(&self) -> bool { self.has_open_ancestor }

    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> std::result::Result<SectionCoverage, Refusal> {
        self.coverage.get(&(table.clone(), *identity)).copied().ok_or(Refusal::EvidenceUnavailable)
    }

    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> std::result::Result<Vec<HeldDeadline>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Vec::new()); }
        self.deadlines.get(&(table.clone(), key.map(<[u8]>::to_vec))).cloned().ok_or(Refusal::EvidenceUnavailable)
    }

    fn bound_owner(&self, table: &TableName, key: &[u8]) -> u64 {
        self.bound_owners.as_ref().map_or(u64::from(rtdb_format::log_record::shard::ShardId::HOME.0), |owners| {
            u64::from(owners.placement.owner(owners.locator.cell(&table.table_ref(), key)).shard.0)
        })
    }
}

/// Which places of a witness one evaluation reads: the places a shard owns at the observation cut (SHARD-v2 ix-guard).
/// `None` reads every place, the unsharded evaluation.
pub type Owns<'a> = &'a (dyn Fn(&[u8]) -> bool + Send + Sync);

/// An owner's logical places at the judging cut, routed under each place's own table.
/// A part's ownership has a cell dimension (SHARD-v2 R57 §3): asked of a place name alone it answers whether the part holds a partial
/// of the place (it owns a cell of it); asked of a row's key as well it answers whether the part owns that row's cell, so a place
/// several shards own is read at each of them, each over its own rows.
pub type OwnsTablePlace<'a> = &'a (dyn Fn(&TableRef, &[u8], Option<&[u8]>) -> bool + Send + Sync);

/// One owner's observation of a witness since its cut: the complete signed commits that touched the places it owns, with
/// whether each wrote a new family member, router and epoch changes, and expiration evidence at the captured cut.
/// [`judge_witness_parts`] folds the complete version line and the captured expirations from every owner together.
pub struct WitnessPart {
    commits: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)>,
    router: Option<Version>,
    epoch: Option<Version>,
    expiry: Option<Timestamp>,
    summary_slices: Vec<SignedEntry>,
    /// A change the part observed that is not a signed commit (a definition, an erase, a restore): the witness is stale.
    conflict: Option<Version>,
}

impl WitnessPart {
    /// The earliest row expiry the part observed at its captured cut, `None` where it saw a conflict: a part that conflicted
    /// invalidates the witness, so no expiry of it is judged.
    pub fn expiry(&self) -> Option<Timestamp> { if self.conflict.is_some() { None } else { self.expiry } }
}

enum WitnessCheck {
    Invalid,
    Checked { first: Option<Version>, expiry: Option<Timestamp> },
}

/// The first of `commits`, in version order, the footprint's matcher rechecks.
fn first_recheck(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, use_as: Use,
    commits: impl IntoIterator<Item = (u64, (rtdb_index::section::IndexDelta, bool))>,
) -> Option<Version> {
    let mut matcher = witness.footprint().matcher(use_as);
    commits.into_iter().find_map(|(position, (writes, new_member))| {
        (matcher.commit(&writes, new_member, |_, _| true, |_| true) == Matched::Recheck).then_some(Version(position))
    })
}

fn witnessed_changes(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope,
    aggregate_page: bool,
) -> Result<WitnessCheck> {
    Ok(match witness_part_at(view, definitions, witness, scope, Use::Unchanged, None, aggregate_page)? {
        None => WitnessCheck::Invalid,
        Some(part) => {
            let expiry = if part.conflict.is_some() { None } else { part.expiry };
            let first = judge_unchanged_witness_parts(witness, vec![part], view.cut.basis.version())?;
            WitnessCheck::Checked { first, expiry }
        }
    })
}

fn indexed_guard_selection(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, since: Option<Version>,
    scope: &rtdb_value::labels::ReaderScope,
    owners: Option<&std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    use IndexedGuardError::History;

    // At N > 1 the shard writer that collected every registry and data-cell owner at the ordered predecessor supplies the
    // selection (SHARD-v2 R43): Home's one cut, the members each registry owner holds by cell, deduplicated, and the registry
    // judgment over every owner's part. A placed guard without that evidence refuses; it never reads one owner's rows as the whole.
    if !view.meta().shard_placement().is_absent() {
        return Ok(owners.cloned().unwrap_or(Err(History(ChangeError::Unavailable))));
    }
    let cut = if let Some(since) = since {
        if let Some(floor) = view.meta().raised_floor().filter(|floor| since.0 < floor.position) {
            return Ok(Err(History(ChangeError::Retired { floor: Version(floor.position) })));
        }
        let system_time = match change_basis_time(view, since)? {
            Ok(time) => time,
            Err(error) => return Ok(Err(History(error))),
        };
        Cut { basis: Basis::new(view.cut.basis.database_id(), since.0), system_time }
    } else { view.cut };
    let at_basis = if cut != view.cut { Some(definitions_at(view, cut)?) } else { None };
    let basis_definitions = at_basis.as_ref().unwrap_or(definitions);
    let basis = match indexed_guard_basis(view, basis_definitions, predicate, cut, scope, None)? {
        Ok(basis) => basis,
        Err(error) => return Ok(Err(error)),
    };
    let registry_changed = if since.is_some() {
        match witnessed_changes(view, definitions, &basis.registry, scope, false)? {
            WitnessCheck::Checked { first, .. } => first,
            WitnessCheck::Invalid => return Ok(Err(History(ChangeError::Unavailable))),
        }
    } else { None };
    Ok(Ok(IndexedGuardSelection { data: basis.data, registry_changed }))
}

/// The members of an indexed guard's registry at its basis `cut`, replayed under the registry's own visibility, generation and
/// the head's family mask. With `owns`, only the registry rows whose cell the owner holds are replayed (SHARD-v2 R43, R57 §3):
/// each owner of the database answers for its own cells, and the writer unions the parts.
fn indexed_guard_basis(
    view: &View<'_>, basis_definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, cut: Cut,
    scope: &rtdb_value::labels::ReaderScope, owns: Option<OwnsTablePlace<'_>>,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    use rtdb_typed::read::{membership_dependency, replay_members, unknown_table};

    let registry_places: BTreeSet<_> = predicate.memberships().map(|(_, operand)| {
        (&operand.registry.table, &operand.registry.place)
    }).collect();
    let histories = all_read(registry_places.into_iter().map(|(name, place)| {
        let table = name.table_ref();
        let (lo, hi) = index::place_rows(place);
        let rows = if cut == view.cut { view.reads.seek(&table, &lo, &hi)? }
            else { view.reads.range(&table, &lo, &hi)? };
        Ok(((name.clone(), place.clone()), rows))
    }))?.into_iter().collect::<BTreeMap<_, _>>();
    let mut registry_rows = BTreeMap::new();
    let captured = IndexedGuardBasis::capture(predicate, cut, view.meta().incarnation_at(view.cut.basis.position()), scope, |family, operand| {
        let registry = operand.registry;
        let table = registry.table.table_ref();
        let defined = basis_definitions.get(&registry.table).ok_or_else(|| unknown_table(&registry.table))?;
        let definition = view.meta().definition(&table, cut.basis).ok_or_else(|| unknown_table(&registry.table))?;
        let generation = definition.generation;
        let label = definition.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let access = scope.for_table(label.is_some());
        let dependency = membership_dependency(&defined.def, operand, family, generation, cut.system_time)?;
        if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
        let key = (registry.table.clone(), registry.place.clone());
        let rows = match registry_rows.entry(key.clone()) {
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
            std::collections::btree_map::Entry::Vacant(slot) => {
                let mut visible = Vec::new();
                for (id, events) in histories[&key] {
                    // A registry row on a cell another owner holds is that owner's to replay: never dropped, never counted twice.
                    if owns.is_some_and(|owns| !owns(&table, registry.place.as_slice(), Some(id.as_slice()))) { continue; }
                    let history = unmasked_generation(view, &table, generation, events);
                    visible.extend(cells::visible_rows(defined, id, history.iter().filter(|event| cut == view.cut || !event_after(event, cut)))?);
                }
                slot.insert(visible)
            }
        };
        let members = replay_members(&defined.def, generation, &dependency, rows.iter(), access, label)?;
        Ok((members, dependency))
    });
    match captured {
        Ok(basis) => Ok(Ok(basis)),
        Err(error) if error.code == rtdb_typed::errors::INVALID_PREDICATE || error.code == rtdb_typed::errors::UNKNOWN_TABLE =>
            Ok(Err(IndexedGuardError::InvalidPredicate)),
        Err(error) => Err(error),
    }
}

/// One owner's part of an indexed Absent or Unchanged guard of a placed database (SHARD-v2 R43, R57 §3): the registry members
/// of the cells `owns` admits at the decision's ordered predecessor, replayed at the guard's basis `cut` on `head`, the owner's
/// state at that predecessor. Home's version line fixes `cut` once for every owner, so every part reads the one basis. A cell
/// that moved since the basis is answered by its owner at the predecessor, which holds the history it adopted. A basis below the
/// owner's retention floor or outside its readable window refuses as retired: missing history never reads as no member.
pub async fn indexed_guard_part(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, predicate: &Predicate, since: Option<Version>, cut: Cut,
    scope: &rtdb_value::labels::ReaderScope, owns: OwnsTablePlace<'_>,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    use IndexedGuardError::History;

    let mut admission = rtdb_fold_persisted::catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            if let Some(since) = since {
                if let Some(floor) = view.meta().raised_floor().filter(|floor| since.0 < floor.position) {
                    return Ok(Err(History(ChangeError::Retired { floor: Version(floor.position) })));
                }
                let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
                if rtdb_typed::judge::judge_step::retired_basis(since.0, cut.system_time.0, view.cut.system_time.0, window) {
                    return Ok(Err(History(ChangeError::Retired { floor: Version(view.cut.basis.position()) })));
                }
            }
            // An owner's own stream need hold no batch at the basis: the version line's cut is Home's, and the owner's state at the
            // ordered predecessor is complete through it (V5), so its head may stand below the basis without missing a write.
            if cut.basis.database_id() != view.cut.basis.database_id() {
                return Ok(Err(History(ChangeError::Unavailable)));
            }
            let definitions = definitions_at(view, cut)?;
            indexed_guard_basis(view, &definitions, predicate, cut, scope, Some(owns))
        })
    }).await?;
    Ok(part)
}

fn answer_changed(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, answer: &RecordedAnswer,
    scope: &rtdb_value::labels::ReaderScope, time: Timestamp, judged: Option<super::OwnerJudgment>,
    owner_kept: Option<&dyn super::OwnerKept>,
    replay: Option<(&super::answer_replay::AnswerReplays, &(Vec<u8>, rtdb_value::hash::Digest))>,
) -> Result<WitnessCheck> {
    if view.head.check_answer_erasure(answer.erasure()).is_err() {
        return Ok(WitnessCheck::Invalid);
    }
    let check = match judged {
        Some(super::OwnerJudgment::Invalid) => WitnessCheck::Invalid,
        Some(super::OwnerJudgment::Checked { first, expiry }) => WitnessCheck::Checked { first, expiry },
        None => witnessed_changes(view, definitions, answer.witness(), scope, answer.is_aggregate_page())?,
    };
    let WitnessCheck::Checked { first, expiry } = check else { return Ok(WitnessCheck::Invalid); };
    let query = answer.query();
    let table = &query.predicate.table;
    let label = view.meta().visibility(&table.table_ref()).map(|visibility| visibility.column.as_str());
    let access = scope.for_table(label.is_some());
    let first = if first.is_none() && access == RowAccess::All && answer.uses_rank_routers() {
        router_model_change(view, answer)?
    } else { first };
    if first.is_none() && expiry.is_none_or(|expiry| answer.clock_at_ordering(time) < expiry) && !answer.staged_expired_at(time, access, label) {
        return Ok(WitnessCheck::Checked { first: None, expiry: None });
    }
    let conflict = |changed: bool| WitnessCheck::Checked { first: changed.then(|| view.cut.basis.version()), expiry: None };
    let Some(defined) = definitions.get(table) else { return Ok(conflict(true)); };
    if query.check(&defined.def).is_err() { return Ok(conflict(true)); }
    let mut memberships = answer.witness().footprint().memberships().peekable();
    let members = if memberships.peek().is_some() {
        let mut members = query.predicate.places.clone();
        for membership in memberships {
            let table = &membership.section.table;
            let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(conflict(true)); };
            let Some(registry) = definitions.get(&name) else { return Ok(conflict(true)); };
            let registry_predicate = Predicate {
                table: name, places: BTreeSet::from([membership.place.clone()]),
                families: BTreeSet::new(), valid: rtdb_typed::filter::ValidSelect::All, filter: None,
            };
            let registry_rows = sought_rows(view, registry, &registry_predicate)?;
            let label = view.meta().visibility(table).map(|visibility| visibility.column.as_str());
            let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
            let Ok(places) = rtdb_typed::read::replay_members(
                &registry.def, generation, membership, registry_rows.iter(), scope.for_table(label.is_some()), label,
            ) else { return Ok(conflict(true)); };
            members.extend(places);
        }
        Some(members)
    } else {
        None
    };
    if answer.requires_local_signed_replay() {
        let Some((replays, key)) = replay else { return Ok(WitnessCheck::Invalid); };
        // A family's members across owners are not in one owner's index: a database of shards has no evidence for them here.
        if members.is_none() && owner_kept.is_some() && !query.predicate.families.is_empty() {
            return Ok(WitnessCheck::Invalid);
        }
        let places = match members {
            Some(places) => places,
            None => {
                let selection = PlaceSeeks::of(&query.predicate);
                let members = family_members(view, table, &selection)?;
                selection.with_members(members)
            }
        };
        // SHARD-v2 R38: a database of shards replays the signed answer over every owner of its places at the pinned predecessor,
        // each owner's signed entries merged as a read across them merges; an owner with no head at the pin is missing
        // evidence, never unchanged.
        let owners = match owner_kept {
            Some(owners) => match owners.answer_owners(&table.table_ref(), &places)? {
                Some(heads) => heads,
                None => return Ok(WitnessCheck::Invalid),
            },
            None => Vec::new(),
        };
        let agrees = replays.request(key, || super::answer_replay::Observation {
            owners, answer: answer.clone(), defined: defined.clone(),
            generation: view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation),
            places,
            scope: scope.clone(), visibility: label.map(str::to_owned), time,
        })?;
        return Ok(conflict(!agrees));
    }
    let mut selection = query.predicate.clone();
    if answer.reads_ordered_candidates(&defined.def, access) {
        selection.filter = None;
    }
    let rows = match &members {
        Some(places) if places.is_empty() => Vec::new(),
        Some(places) => {
            let predicate = Predicate {
                places: places.clone(), families: BTreeSet::new(), filter: selection.row_filter().cloned(), ..selection
            };
            sought_rows(view, defined, &predicate)?
        }
        None => sought_rows(view, defined, &selection)?,
    };
    if matches!(query.shape, rtdb_typed::query::Shape::Total { .. }) {
        let through = (view.cut.system_time, view.cut.basis.position());
        let generation = view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation);
        let admits_carry = |place: &[u8]| rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place);
        let agrees = answer.agrees_total(defined, generation, rows.iter(), time, access, label, |section, valid_until| {
            let admitted = |place: &[u8]| query.predicate.admits_place(place) && members.as_ref().is_none_or(|members| members.contains(place))
                && rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place);
            // A placed database's residue of a place is the sum of every owner's signed partial at the one pinned predecessor
            // (SHARD-v2 R57 §3.1, R38), never the deciding head's alone.
            if let Some(owners) = owner_kept {
                let places: BTreeSet<Vec<u8>> = owners.places(section, through).into_iter().filter(|place| admitted(place)).collect();
                return places.into_iter().try_fold(0, |count, place| {
                    let kept = rtdb_index::total::kept_total(owners.timeline(section, &place, through)?.into_iter(), valid_until)?;
                    rtdb_index::total::add_kept(count, kept.count)
                });
            }
            let places: BTreeSet<_> = view.meta().kept_erased_places(section, through).filter(|place| admitted(place)).collect();
            places.into_iter().try_fold(0, |count, place| {
                let kept = view.meta().kept_erased_total(section, place, through, valid_until)?;
                rtdb_index::total::add_kept(count, kept.count)
            })
        }, |section, group, valid_until, width| {
            let places = if let Some(places) = &members {
                places.clone()
            } else {
                let selection = PlaceSeeks::of(&query.predicate);
                selection.with_members(family_members(view, table, &selection)?)
            };
            places.into_iter().filter(|place| admits_carry(place)).try_fold(
                rtdb_index::section::WideSummary::zero(width), |total, place| {
                    let (prefix, _) = index::ordered_prefix(&place, group).ok_or_else(invalid_record)?;
                    // A placed database's grouped residue is every owner's partial of the place at the one pinned predecessor,
                    // combined before overflow (SHARD-v2 R44, R57 §3.1), never the deciding head's alone.
                    let carry = match owner_kept {
                        Some(owners) => owners.grouped(section, &place, &prefix, view.cut, valid_until, width)?,
                        None => view.meta().grouped_carries_at(section, &prefix, view.cut, valid_until, width)?.0,
                    };
                    total.add_expiry(&carry)
                },
            )
        })?;
        return Ok(conflict(!agrees));
    }
    Ok(conflict(!answer.agrees(&defined.def, rows.iter(), time, access, label)?))
}

/// A different calibration or model can change an approximate observation without a row write.
fn router_model_change(view: &View<'_>, answer: &RecordedAnswer) -> Result<Option<Version>> {
    use crate::typed::routers::{model_id, router_models_table};

    let models = router_models_table();
    if !view.head.snapshot().contains_table(&models) { return Ok(None); }
    let at = answer.witness().cut();
    let footprint = answer.witness().footprint();
    let indexed = footprint.memberships().next().is_some();
    let predicate = &answer.query().predicate;
    let rows = view.reads.range(&models, &[], &[])?;
    for event in rows.iter().flat_map(|(_, events)| events).filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue; };
        let scope = model_id(cells)?.scope;
        let selected = if indexed {
            predicate.places.contains(&scope.place) || footprint.covers_place(&scope.place)
        } else {
            predicate.admits_place(&scope.place)
        };
        if selected && footprint.sections().any(|key| {
            key.table == scope.table && key.generation == scope.table_generation && key.identity == scope.projection
        }) {
            return Ok(Some(view.cut.basis.version()));
        }
    }
    Ok(None)
}

/// The commits, router change and expiry the places `owns` admits saw since the witness's cut, at `view`'s head; `None`
/// where the witness is invalid there. With `owns` the head is one owner's part of a sharded database: the head's own
/// position may lie below the witness's cut (the owner wrote nothing since), and the cut's exact batch need not be one of
/// its own, so the cut is judged by the caller's pinned cut ([`judge_witness_parts`]).
fn witness_part_at(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, use_as: Use, owns: Option<OwnsTablePlace<'_>>, aggregate_page: bool,
) -> Result<Option<WitnessPart>> {
    let part = owns.is_some();
    let head = view.cut;
    let at = witness.cut();
    let indexed = witness.footprint().memberships().next().is_some();
    let since = at.basis.position();
    let meta = view.meta();
    let latest = head.basis.position();
    let incarnation = meta.incarnation_at(latest);
    let context = witness.check_context(head.basis.database_id(), incarnation, scope);
    if context.is_err()
        || (!part && since > latest) || meta.raised_floor().is_some_and(|floor| since < floor.position)
        || rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()
        || meta.check_not_undone(since).is_err() || (!part && !meta.shard_placement().is_absent())
    {
        return Ok(None);
    }
    let confirmed = if part {
        at
    } else {
        match view.exact(at.basis) {
            Ok(confirmed) => confirmed,
            Err(error) if db_writer::needs_reads(&error) => return Err(error),
            Err(_) => return Ok(None),
        }
    };
    if confirmed != at {
        return Ok(None);
    }
    let census_page = witness.footprint().place_census_range_premise();
    if let Some(premise) = witness.footprint().place_census_premise().or(census_page.map(|page| &page.census)) {
        // A placed census requires cell-filtered parts merged before first occupation is judged.
        if part || use_as != Use::Unchanged {
            return Ok(None);
        }
        let table = witness.selection().table.table_ref();
        let predecessor = place_census::Predecessor {
            version: head.basis.version(),
            retained_generation: meta.definition_at_version(&table, at.basis.version())
                .filter(|definition| !definition.dropped).map(|definition| definition.generation),
            generation: meta.table(&table).filter(|definition| !definition.dropped).map(|definition| definition.generation),
            erasure: view.head.erasure_fingerprint(),
            access: scope.for_table(meta.visibility(&table).is_some()),
        };
        let judgment = if let Some(page) = census_page {
            let name = &page.hold.name;
            let pin = meta.pin(name).filter(|pin| pin.time >= view.head.catalog().fold().read_floor());
            let floor = meta.raised_floor().map_or(Version(0), |floor| Version(floor.position));
            let hold = place_census::named_hold(name.clone(), pin, floor).ok();
            predecessor.judge_range(&table, page, since, hold.as_ref(), |range, generation, since| {
                view.reads.count(ReadKey::Count { table: table.clone(), range: CountRange::CensusPage { generation, since, range: range.clone() } })
                    .map(|count| count != 0)
            })?
        } else {
            let judgment = predecessor.judge(&table, premise, since, |generation, since| {
                view.reads.count(ReadKey::Count { table: table.clone(), range: CountRange::NewlyOccupiedPlaces { generation, since } })
            })?;
            judgment
        };
        let place_census::Judgment::Checked { conflict } = judgment else { return Ok(None); };
        return Ok(Some(WitnessPart {
            commits: BTreeMap::new(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict,
        }));
    }
    let predicate = witness.selection().predicate();
    // Every-place selection requires a separate writer-epoch admission.
    if predicate.every_place() {
        return Ok(None);
    }
    let table = predicate.table.table_ref();
    let owned = |place: &[u8]| owns.is_none_or(|owns| owns(&table, place, None));
    let owned_row = |key: &[u8]| rtdb_value::place::split_key(key).is_none_or(|(place, _)| owns.is_none_or(|owns| owns(&table, place, Some(key))));
    let registry = cells::definitions();
    let definition_id = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&predicate.table)))?;
    let stale = |conflict: Version| Ok(Some(WitnessPart {
        commits: BTreeMap::new(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: Some(conflict),
    }));
    let conflict = Version(latest);
    let Some(defined) = definitions.get(&predicate.table) else { return stale(conflict); };
    let current = meta.table(&table);
    let generation = current.map_or(0, |current| current.generation);
    let sections: BTreeMap<_, _> = rtdb_typed::index_projection::section_keys(&defined.def, generation)
        .map(|(_, projection, key)| (key, projection.kind)).collect();
    if witness.footprint().sections().filter(|key| key.table == table).any(|key| !sections.contains_key(key))
        || meta.defined_at(&table).is_some_and(|basis| basis.database_id() == head.basis.database_id() && basis.position() > since)
        || view.reads.point(&registry, definition_id)?.iter().any(|event| event_after(event, at))
    {
        return stale(conflict);
    }
    let visibility = meta.visibility(&table);
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let row_scope = witness.footprint().row_scope();
    let selected = if let Some((places, _)) = row_scope {
        Some(Predicate { places: places.clone(), families: BTreeSet::new(), ..predicate.clone() })
    } else {
        indexed.then(|| {
            let mut places = BTreeSet::new();
            witness.footprint().visit_ranges(|section, (lo, _)| {
                if section.table == table && let Some((place, _)) = split_ordered_place(lo) {
                    places.insert(place);
                }
            });
            Predicate { places, families: BTreeSet::new(), ..predicate.clone() }
        })
    };
    let admitted_places = selected.as_ref().unwrap_or(&predicate);
    let data_empty = selected.as_ref().is_some_and(|selection| selection.places.is_empty());
    if !data_empty && inherited_erase_since(view, &table, admitted_places, at.basis.version()) {
        return stale(conflict);
    }
    let mut keys = if data_empty { BTreeSet::new() } else { changed_rows(view, &predicate.table, admitted_places, Version(since))? };
    keys.retain(|key| owned_row(key));
    let histories = points(view, &table, keys)?;
    if history_erased_since(view, &table, histories.iter().map(|(key, _)| key.as_slice()), at)? {
        return stale(conflict);
    }
    let place_selection = witness.footprint().is_place_selection() || row_scope.is_some();
    if place_selection && histories.iter().any(|(key, events)| {
        rtdb_value::place::split_key(key).is_some_and(|(place, _)| owned(place))
            && events.iter().any(|event| matches!(&event.operation, StoredOperation::Put(stored)
                if access.admits_cell(label.and_then(|column| stored.get(column)))))
    }) {
        return stale(conflict);
    }
    let mut commits = if place_selection {
        BTreeMap::new()
    } else {
        let histories: Vec<_> = histories.into_iter().flat_map(|(_, events)| unmasked(view, &table, events)).collect();
        let folded_group = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten().filter(|section| {
            matches!(sections.get(*section), Some(rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::ExpiryFoldedTotal { .. })))
                && !rtdb_index::projection::Projection::is_expiry_folded_count(&section.identity)
        });
        let deadlines = if folded_group.is_some() {
            histories.iter().filter_map(|event| match &event.operation {
                StoredOperation::Put(stored) => Some(cells::expiry(stored).map(|deadline| deadline.map(|deadline|
                    (rtdb_fold_persisted::index::derive::version_of(event), deadline)))),
                _ => None,
            }).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect()
        } else {
            BTreeMap::new()
        };
        let valid = (!aggregate_page).then_some(predicate.valid);
        let mut commits = crate::typed::derive::witness_commits(defined, generation, histories, at, valid, access, label, witness.footprint())?;
        if let Some(section) = folded_group {
            for entries in commits.values_mut().filter_map(|writes| writes.get_mut(section)) {
                let transfers = entries.iter().filter_map(|entry| {
                    if entry.sign != rtdb_index::section::Sign::Minus { return None; }
                    let deadline = *deadlines.get(&entry.version)?;
                    let (place, _) = split_ordered_place(&entry.key)?;
                    if !owned(&place) || !rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), &place) { return None; }
                    let identity = rtdb_index::kept_total::KeptEvent {
                        database: view.cut.basis.database_id(), ended_at: entry.at, owner: 0,
                        table: section.table.clone(), generation, projection: section.identity, place,
                        row: entry.version.iid, version: (entry.version.system_from, entry.version.version, entry.version.ordinal), deadline: Some(deadline),
                    };
                    (meta.kept_event_admitted_at(&identity) == Some((Timestamp(entry.time), entry.at))).then(|| {
                        let mut carry = entry.clone();
                        carry.sign = rtdb_index::section::Sign::Plus;
                        carry
                    })
                }).collect::<Vec<_>>();
                entries.extend(transfers);
            }
        }
        commits
    };
    if matches!(use_as, Use::Live) {
        for writes in commits.values_mut() {
            if let Cow::Owned(with_carries) = witness.footprint().with_kept_counts(writes, predicate.valid.section_window(), |section, place, time, version| {
                if !owned(place) || !rtdb_index::total::admits_carry(access, label == Some(rtdb_typed::model::PLACE), place) { return None; }
                meta.kept_count_at(section, place, (time, version))
            })? {
                *writes = with_carries;
            }
        }
    }
    if part {
        // An entry whose place another shard owns at the cut is that owner's to report; one whose place cannot be read
        // from its key stays, so a part never hides a change.
        for writes in commits.values_mut() {
            for entries in writes.values_mut() {
                entries.retain(|entry| split_ordered_place(&entry.key).is_none_or(|(place, _)| owned(&place)));
            }
            writes.retain(|_, entries| !entries.is_empty());
        }
        commits.retain(|_, writes| !writes.is_empty());
    }
    let mut registries = BTreeMap::<_, Vec<_>>::new();
    for membership in witness.footprint().memberships().filter(|membership| {
        owns.is_none_or(|owns| owns(&membership.section.table, &membership.place, None))
    }) {
        registries.entry(&membership.section.table).or_default().push(membership);
    }
    for (table, memberships) in registries {
        let Some(changes) = membership_commits(view, definitions, witness, table, &memberships, scope, owns)? else { return stale(conflict); };
        for (position, writes) in changes {
            commits.entry(position).or_default().extend(writes);
        }
    }
    let commits = commits.into_iter().map(|(position, writes)| {
        let new_member = !predicate.families.is_empty() && !indexed && writes.values().flatten().any(|entry| {
            split_ordered_place(&entry.key).is_some_and(|(place, _)| !witness.footprint().covers_place(&place))
        });
        (position, (writes, new_member))
    }).collect();
    let learned: BTreeSet<_> = witness.footprint().sections()
        .filter(|key| matches!(sections.get(*key), Some(rtdb_index::projection::Kind::Vector { .. })))
        .collect();
    let lifecycle = crate::typed::routers::router_generations_table();
    let snapshot = view.head.snapshot();
    let erasures = snapshot.lineage_erasures();
    let router = if !data_empty && !learned.is_empty() && snapshot.contains_table(&lifecycle) {
        let rows = view.reads.range(&lifecycle, &[], &[])?;
        first_router_change(rows.iter().flat_map(|(_, events)| events), &learned, admitted_places, at, &owned)?
    } else {
        None
    };
    let mut corpus_expiry = None;
    let epoch = witness.footprint().matcher(use_as).first_epoch_change(|section, place, selected| {
        if !owned(place) { return None; }
        if !meta.admits_text_statistics(&section.table, erasures) { return Some(Version(latest.max(since))); }
        let Some(epochs) = meta.text_epochs(section, place) else { return Some(Version(latest.max(since))); };
        corpus_expiry = corpus_expiry.into_iter().chain(epochs.earliest_expiry(selected, Version(latest)).map(Timestamp)).min();
        epochs.first_change(selected, Version(since), Version(latest.max(since)))
    });
    let summary = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten();
    let mut summary_slices = Vec::new();
    let expiry = if let Some(section) = summary {
        let mut grouped_admission = None;
        if !data_empty && let Some(target) = rtdb_typed::index_projection::index_targets(defined, generation, at.system_time.0).find(|target| target.key == *section) {
            let time = witness.footprint().total_time();
            let live_at = time.map_or(at.system_time, |time| time.frame.live_at);
            let moving = time.is_some_and(|time| time.frame.moving_valid_time);
            if moving && rtdb_typed::index_projection::groups_kept_erasures(&target.projection) {
                grouped_admission = time.and_then(|time| time.recheck_at);
            }
            let rows = if moving {
                let mut rows = Vec::new();
                let places: BTreeSet<_> = witness.footprint().summary_places().filter(|place| owned(place)).collect();
                let ranges = places.iter().map(|place| index::place_rows(place));
                for (id, events) in seeks(view, &table, ranges)?.into_iter().flatten() {
                    let history = unmasked(view, &table, events);
                    rows.extend(cells::visible_versions(defined, id, history.iter().filter(|event| !event_after(event, at)), |_| true)?
                        .into_iter().map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
                }
                rows
            } else if defined.def.expires {
                expiring_rows(view, defined, admitted_places, at, live_at)?
            } else {
                Vec::new()
            };
            for (version, row) in rows {
                if owned(&row.place) && owned_row(&rtdb_value::place::row_key(&row.place, &row.id))
                    && access.admits(label.and_then(|column| row.visibility_label(column)))
                {
                    rtdb_typed::index_projection::summary_slice(&target, row, version, at, &mut summary_slices);
                }
            }
            if moving {
                let places: BTreeSet<_> = witness.footprint().summary_places().collect();
                for place in places.iter().filter(|place| owned(place) && rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place)) {
                    for (time, count) in meta.kept_count_timeline(section, place, (at.system_time, at.basis.position())) {
                        summary_slices.extend(witness.footprint().kept_summary_entries(place, at.basis.version(), time, count));
                    }
                }
            }
        }
        grouped_admission
    } else if let Some(time) = witness.footprint().total_time() {
        time.recheck_at
    } else if !data_empty && defined.def.expires {
        expiring_rows(view, defined, admitted_places, at, at.system_time)?.into_iter().filter_map(|(_, row)| {
            if !owned(&row.place) { return None; }
            let label = label.and_then(|column| row.visibility_label(column));
            let expiry = row.expires?;
            if !predicate.valid.admits(&row.valid) || !access.admits(label) { return None; }
            if place_selection { return Some(Timestamp(expiry)); }
            let writes = crate::typed::derive::witness_expiry(defined, generation, row, latest, expiry);
            let matched = witness.footprint().matcher(use_as).commit(&writes, false, |_, _| true, |_| true);
            (matched == rtdb_index::footprint::Effect::Recheck).then_some(Timestamp(expiry))
        }).min()
    } else {
        None
    };
    let expiry = expiry.into_iter().chain(corpus_expiry).min();
    Ok(Some(WitnessPart { commits, router, epoch, expiry, summary_slices, conflict: None }))
}

fn ledger_erase_after(
    meta: &rtdb_fold_persisted::history::DbHead, boundary: &rtdb_fold_core::erasure::LedgerBoundary, since: Version,
) -> bool {
    meta.erase_on_history(boundary.issuer, boundary.version.0).is_none_or(|at| at > since)
}

/// A ledger erase can take effect without an entry in the local row change index.
fn inherited_erase_since(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> bool {
    let snapshot = view.head.snapshot();
    let Some(rows) = snapshot.lineage_erasures().boundaries(table) else { return false; };
    let meta = view.meta();
    let class = snapshot.placement(table);
    let places = (class.placed_by_key_place() && !selection.places.is_empty() && selection.families.is_empty())
        .then(|| selection.places.iter().map(|place| {
            crate::typed::placer::place_in(snapshot.lineage_keys(), class, place)
        }).collect::<BTreeSet<_>>());
    rows.iter().any(|(iid, boundaries)| {
        places.as_ref().is_none_or(|places| places.contains(&rtdb_value::cell::Cell::At(iid.cell()).place()))
            && boundaries.iter().any(|boundary| {
                boundary.issuer != meta.head().basis.database_id()
                    && ledger_erase_after(meta, boundary, since)
            })
    })
}

fn history_erased_since<'a>(
    view: &View<'_>, table: &TableRef, keys: impl Iterator<Item = &'a [u8]>, since: Cut,
) -> Result<bool> {
    let erasures = view.head.snapshot().lineage_erasures();
    let boundaries = erasures.boundaries(table);
    let masks = erasures.table(table);
    let meta = view.meta();
    let since = since.basis.version();
    for key in keys {
        let iid = view.reads.entity_iid(table, &entity_id(key))?;
        let erased_since = match boundaries.and_then(|rows| rows.get(&iid)) {
            Some(boundaries) => boundaries.iter().any(|boundary| ledger_erase_after(meta, boundary, since)),
            // Locally staged marks are already on this history and have no ledger entry yet.
            None => masks.is_some_and(|masks| {
                masks.mark(iid).is_some_and(|mark| mark.version > since.0)
                    || masks.exact().any(|(erased, _, (_, at))| erased == iid && at > since.0)
            }),
        };
        if erased_since { return Ok(true); }
    }
    Ok(false)
}

fn membership_commits(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    table: &TableRef, memberships: &[&rtdb_index::witness::MembershipRange],
    scope: &rtdb_value::labels::ReaderScope, owns: Option<OwnsTablePlace<'_>>,
) -> Result<Option<BTreeMap<u64, rtdb_index::section::IndexDelta>>> {
    let at = witness.cut();
    let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None); };
    let Some(defined) = definitions.get(&name) else { return Ok(None); };
    let generation = view.meta().table(table).map_or(0, |current| current.generation);
    let registry = cells::definitions();
    let definition_id = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&name)))?;
    let sections: BTreeSet<_> = rtdb_typed::index_projection::section_keys(&defined.def, generation).map(|(_, _, key)| key).collect();
    if memberships.iter().any(|membership| !sections.contains(&membership.section))
        || view.reads.point(&registry, definition_id)?.iter().any(|event| event_after(event, at))
    {
        return Ok(None);
    }
    let predicate = Predicate {
        table: name.clone(), places: memberships.iter().map(|membership| membership.place.clone()).collect(), families: BTreeSet::new(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    if inherited_erase_since(view, table, &predicate, at.basis.version()) {
        return Ok(None);
    }
    let mut keys = changed_rows(view, &name, &predicate, at.basis.version())?;
    keys.retain(|key| rtdb_value::place::split_key(key).is_some_and(|(place, _)| {
        owns.is_none_or(|owns| owns(table, place, Some(key)))
    }));
    let histories = points(view, table, keys)?;
    if history_erased_since(view, table, histories.iter().map(|(key, _)| key.as_slice()), at)? {
        return Ok(None);
    }
    let visibility = view.meta().visibility(table);
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let histories = histories.into_iter().flat_map(|(_, events)| unmasked(view, table, events)).collect();
    crate::typed::derive::witness_commits(defined, generation, histories, at, Some(predicate.valid), access, label, witness.footprint()).map(Some)
}

/// One owner's part of a live witness, read at that owner's published head (SHARD-v2 ix-guard): the commits, router change
/// and expiry among the places `owns` admits. A witness whose footprint spans several owners is judged by reading each
/// owner's part under one pinned cut and handing them all to [`judge_witness_parts`].
pub async fn witness_part(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, _now: Timestamp, owns: Owns<'_>,
) -> Result<WitnessPart> {
    if witness.footprint().memberships().next().is_some() {
        use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
        return Err(DerivedReadToken::invalid());
    }
    witness_part_for_tables(head, buffers, witness, scope, Use::Live, &|_, place, _| owns(place)).await
}

/// Collects one owner's evidence for a live or ordered judgment.
/// The caller checks the common cut and supplies ownership for both data and membership at that cut.
pub async fn witness_part_for_tables(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, use_as: Use, owns: OwnsTablePlace<'_>,
) -> Result<WitnessPart> {
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, use_as, Some(owns), false)
        })
    }).await?;
    part.ok_or_else(|| {
        use rtdb_index::read_token::TokenPayload;
        rtdb_index::read_token::DerivedReadToken::invalid()
    })
}

fn require_witness_through(witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, through: Version) -> Result<()> {
    if witness.cut().basis.position() > through.0 {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn merge_witness_parts(parts: Vec<WitnessPart>, through: Version) -> WitnessPart {
    let mut merged: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = BTreeMap::new();
    let (mut router, mut epoch, mut expiry, mut conflict) = (None, None, None, None);
    let mut summary_slices = Vec::new();
    for part in parts {
        for (position, (writes, new_member)) in part.commits.into_iter().filter(|(position, _)| *position <= through.0) {
            let slot = merged.entry(position).or_default();
            for (key, entries) in writes {
                slot.0.entry(key).or_default().extend(entries);
            }
            slot.1 |= new_member;
        }
        router = router.into_iter().chain(part.router.filter(|version| *version <= through)).min();
        epoch = epoch.into_iter().chain(part.epoch.filter(|version| *version <= through)).min();
        expiry = expiry.into_iter().chain(part.expiry).min();
        summary_slices.extend(part.summary_slices);
        conflict = conflict.into_iter().chain(part.conflict).min();
    }
    WitnessPart { commits: merged, router, epoch, expiry, summary_slices, conflict }
}

/// The first conflict of a witnessed guard over the owners at its ordered predecessor.
/// The caller checks the common cut and collects each part in unchanged mode under the effective read scope.
pub fn judge_unchanged_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version,
) -> Result<Option<Version>> {
    require_witness_through(witness, through)?;
    let WitnessPart { commits, router, epoch, conflict, .. } = merge_witness_parts(parts, through);
    Ok(conflict.or_else(|| first_recheck(witness, Use::Unchanged, commits).into_iter().chain(router).chain(epoch).min()))
}

/// Folds the owner's observations at one retained cut into the live witness's next verdict.
/// All signs of one version are compared together, including changes in different owner parts.
pub fn judge_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version, now: Timestamp,
) -> Result<super::LiveWitness> {
    require_witness_through(witness, through)?;
    let WitnessPart { commits: merged, router, epoch, expiry, summary_slices, conflict } = merge_witness_parts(parts, through);
    if conflict.is_some() {
        return Ok(super::LiveWitness::Invalidated);
    }
    if let Some(mut clock) = witness.footprint().summary_clock(witness.cut(), witness.selection().valid.section_window(), summary_slices) {
        let mut matcher = witness.footprint().matcher(Use::Live);
        for (_, (writes, new_member)) in merged {
            if let Some(time) = writes.values().flatten().next().map(|entry| Timestamp(entry.time))
                && clock.commit(time, writes, new_member, &mut matcher) == Matched::Recheck
            {
                return Ok(super::LiveWitness::Invalidated);
            }
        }
        if router.is_some() || epoch.is_some() || expiry.is_some_and(|expiry| expiry <= now)
            || clock.advance(now, &mut matcher) == Matched::Recheck
        {
            return Ok(super::LiveWitness::Invalidated);
        }
        return Ok(super::LiveWitness::Stable { expiry: clock.next().into_iter().chain(expiry).min() });
    }
    let first = first_recheck(witness, Use::Live, merged).into_iter().chain(router).chain(epoch).min();
    Ok(match (first, expiry) {
        (Some(_), _) => super::LiveWitness::Invalidated,
        (None, Some(expiry)) if expiry <= now => super::LiveWitness::Invalidated,
        (None, expiry) => super::LiveWitness::Stable { expiry },
    })
}

/// Evaluate an already redeemed live witness at one held head, using the
/// same authorized, ordered evidence as a searching mutation.
pub async fn live_witness(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, now: Timestamp,
) -> Result<super::LiveWitness> {
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None, false)
        })
    }).await?;
    let Some(part) = part else {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    };
    judge_witness_parts(witness, vec![part], head.cut().basis.version(), now)
}

/// An activation, taint or retirement can change the ranking without writing a signed row in the selected table.
fn first_router_change<'a>(
    events: impl Iterator<Item = &'a StoredEvent>, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, at: Cut,
    owned: &dyn Fn(&[u8]) -> bool,
) -> Result<Option<Version>> {
    use rtdb_index::generation::RouterGenerationState;
    use crate::typed::routers::decode_generation;

    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let generation = decode_generation(cells)?;
        let scope = &generation.id().scope;
        if !predicate.admits_place(&scope.place) || !owned(&scope.place) || !learned.iter().any(|section| {
            section.table == scope.table && section.identity == scope.projection && section.generation == scope.table_generation
        }) {
            continue;
        }
        let version = match generation.state() {
            RouterGenerationState::Active { activated_at } => activated_at,
            RouterGenerationState::Tainted { tainted_at } => tainted_at,
            RouterGenerationState::Retired { retired_at } => retired_at,
            RouterGenerationState::Staged => continue,
        };
        if version > at.basis.version() {
            first = Some(first.map_or(version, |before: Version| before.min(version)));
        }
    }
    Ok(first)
}

/// The folded deadline table's key ranges that hold the deadlines of the row at storage key `key` of `table`, with the
/// markers that end them, or with no key every row's of `table`.
fn deadline_ranges(table: &TableRef, key: Option<&[u8]>) -> Vec<KeyRange> {
    use rtdb_fold_persisted::row_deadlines::{folded_row_ranges, folded_table_range};
    match key {
        Some(key) => folded_row_ranges(table, key).into_iter().collect(),
        None => vec![folded_table_range(table)],
    }
}

/// The row deadlines armed at the view's head on the row at `key` of `table`, or with no key on every row of `table`:
/// the slots its folded entries leave live ([`rtdb_fold_persisted::row_deadlines::live_folded_slots`]), each read at the
/// commit that wrote it. A fire changes no folded entry, so a fired, unclaimed deadline is among them.
fn held_deadlines(view: &View<'_>, table: &TableRef, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>> {
    use rtdb_fold_persisted::row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, SlotWrite, decode_folded_row_deadline, live_folded_slots, row_deadlines_table};
    let folded = row_deadlines_table();
    if !view.head.catalog().tables().any(|existing| *existing == folded) && !view.head.snapshot().contains_table(&folded) {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    for sought in seeks(view, &folded, deadline_ranges(table, key))? {
        for (_, events) in sought {
            let Some(StoredOperation::Put(cells)) = events.first().map(|event| &event.operation) else { continue };
            let Some(rtdb_value::value::Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue };
            entries.push((SlotWrite::from(events[0].header()), decode_folded_row_deadline(bytes)?));
        }
    }
    Ok(live_folded_slots(entries).into_iter()
        .filter(|(row, _)| row.table == *table && key.is_none_or(|key| row.row_key == key))
        .flat_map(|(row, slots)| slots.into_iter().filter_map(move |(role, armed)| Some(HeldDeadline {
            row_key: row.row_key.clone(), role, armed: view.reads.deadline_identity(armed)?,
        })))
        .collect())
}

/// The cancellation evidence of a write with no typed submit frame, in row and role order.
pub(super) fn cancelled_deadlines(
    view: &View<'_>, removals: &rtdb_fold_persisted::row_deadlines::RowRemovals,
) -> Result<Vec<adapter::CancelledDeadline>> {
    let rows = removals.rows.iter().filter(|row| !removals.tables.contains(&row.table))
        .map(|row| (&row.table, Some(row.row_key.as_slice())));
    let tables = removals.tables.iter().map(|table| (table, None));
    let held = all_read(rows.chain(tables).map(|(table, key)| Ok((table, held_deadlines(view, table, key)?))))?;
    let mut cancelled: Vec<_> = held.into_iter().flat_map(|(table, slots)| slots.into_iter().map(move |slot| {
        adapter::CancelledDeadline {
            address: adapter::RowDeadlineAddress {
                key: adapter::Key { table: table.clone(), bytes: slot.row_key.into() }, role: slot.role,
            },
            armed: slot.armed,
        }
    })).collect();
    cancelled.sort_by(|left, right| (&left.address.key, &left.address.role).cmp(&(&right.address.key, &right.address.role)));
    Ok(cancelled)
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
        let generation = view.meta().definition_at(&table.table_ref(), time).map_or(0, |definition| definition.generation);
        keys.extend(rtdb_typed::index_projection::unmaintained(&next, &defined.def)
            .map(|(_, identity)| (table, identity, generation)));
    }
    let answers = all_read(keys.into_iter().map(|(table, identity, generation)| {
        let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;
        Ok(((table.clone(), identity), SectionCoverage {
            held: coverage.held, missing: coverage.missing, owners: coverage.owners,
        }))
    }))?;
    Ok(answers.into_iter().collect())
}

/// A stored receipt as the adapter retains it. A receipt whose body was redacted answers only its position.
fn retained(stored: &StoredReceipt, db_log: LogId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let Some(fingerprint) = stored.fingerprint.digest() else { return Ok(RetainedReceipt::Redacted { position }); };
    let head = Head { cut: LogCut { log: db_log, through: position }, time: Some(receipt.system_time) };
    let recorded = receipt.adapter.as_ref().and_then(|evidence| evidence.recorded(head)).ok_or_else(|| crate::ledger::conflicting_key_with(receipt))?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}

/// Every typed table's definition at the head, `sys.held` and the escrowed bounds' tables (SHARD-v2 R59) included.
fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, Defined>> {
    definitions_at(view, view.cut)
}

fn definitions_at(view: &View<'_>, cut: Cut) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let mut definitions: BTreeMap<TableName, Defined> = [typed::held_table(), rtdb_typed::bound::bounds_table(), rtdb_typed::bound::bound_blocks_table()]
        .into_iter().map(|def| (def.table.clone(), Defined::fresh(def))).collect();
    for (_, events) in view.reads.range(&registry, &[], &[])? {
        let Some(StoredOperation::Put(stored)) = unmasked(view, &registry, events).into_iter()
            .find(|event| cut == view.cut || !event_after(event, cut)).map(|event| event.operation) else { continue };
        let defined = cells::decode_definition(&stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// The events of one entity of `table`, newest first, as the lineage's erase ledgers leave them: without the versions
/// an erase of their entity hides or that were written before the table's current generation, and with each version an
/// erase by unit named exactly read as a tombstone over its own valid-time slice.
fn unmasked(view: &View<'_>, table: &TableRef, events: &[StoredEvent]) -> Vec<StoredEvent> {
    let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
    unmasked_generation(view, table, generation, events)
}

fn unmasked_generation(view: &View<'_>, table: &TableRef, generation: u64, events: &[StoredEvent]) -> Vec<StoredEvent> {
    let erasures = view.head.snapshot().lineage_erasures();
    events.iter().filter_map(|event| match &event.operation {
        StoredOperation::Erase => Some(event.clone()),
        StoredOperation::Put(stored) if generation > 0
            && cells::written_position(stored).is_none_or(|position| position < generation) => None,
        _ => match erasures.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal()) {
            None => Some(event.clone()),
            Some(Slot::Tombstone) => Some(tombstone(event)),
            Some(Slot::Erased) => None,
        },
    }).collect()
}

/// An exactly erased version as every read takes it: a payload-free delete over its own valid-time slice, at its own
/// system time and ordinal.
fn tombstone(event: &StoredEvent) -> StoredEvent {
    StoredEvent { operation: StoredOperation::Delete, ..event.clone() }
}

fn entity_rows(view: &View<'_>, defined: &Defined, id: &[u8]) -> Result<Vec<typed::Row>> {
    let table = defined.def.table.table_ref();
    let iid = view.reads.entity_iid(&table, &entity_id(id))?;
    cells::visible_rows(defined, id, unmasked(view, &table, view.reads.point(&table, iid)?).iter())
}

fn expired_put(key: &[u8], event: &StoredEvent, at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let Some(deadline) = cells::expiry(stored)?.filter(|expiry| *expiry <= at.0) else { return Ok(None); };
    let version = rtdb_index::projection::VersionId {
        iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
    };
    Ok(Some(ExpiredEvent { key: key.to_vec(), version, deadline, group: None }))
}

/// Authenticates a fold against the current unmasked predecessor, including the original expiry deadline.
pub(super) fn expired_event(view: &View<'_>, table: &TableRef, key: &[u8], at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let iid = view.reads.entity_iid(table, &entity_id(key))?;
    let events = unmasked(view, table, view.reads.point(table, iid)?);
    match events.iter().find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at)) {
        Some(ended) => expired_put(key, ended, at),
        None => Ok(None),
    }
}

pub(super) fn verify_expiry_transfers(
    view: &View<'_>, table: &TableName, projection: [u8; 32], claims: &BTreeSet<ExpiredEvent>, at: Timestamp,
) -> Result<bool> {
    let table_ref = table.table_ref();
    let Some(defined) = definitions(view)?.remove(table) else { return Ok(false); };
    for claim in claims {
        let key = &claim.key;
        let iid = view.reads.entity_iid(&table_ref, &entity_id(key))?;
        let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
        let Some(ended) = events.iter().find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
            else { return Ok(false); };
        let Some(mut event) = expired_put(key, ended, at)? else { return Ok(false); };
        event.group = expiry_group(&defined, projection, at, ended, &event)?;
        if &event != claim { return Ok(false); }
    }
    Ok(true)
}

fn expiry_group(defined: &Defined, projection: [u8; 32], at: Timestamp, ended: &StoredEvent, event: &ExpiredEvent)
    -> Result<Option<rtdb_index::kept_total::KeptGroup>>
{
    let StoredOperation::Put(stored) = &ended.operation else { return Err(invalid_record()); };
    let row = cells::row(defined, &event.key, ended.valid_time, stored)?;
    let image = rtdb_typed::index_projection::Image { row, version: event.version };
    rtdb_typed::index_projection::expiry_group(defined, projection, at.0, &image)
}

/// Every read of `reads`, each requested before any miss refuses the round, so that one round asks for every read the
/// next needs instead of one at a time.
pub(super) fn all_read<T>(reads: impl IntoIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let mut found = Vec::new();
    let mut missing = None;
    for read in reads {
        match read {
            Ok(value) => found.push(value),
            Err(error) if db_writer::needs_reads(&error) => missing = Some(error),
            Err(error) => return Err(error),
        }
    }
    missing.map_or(Ok(found), Err)
}

/// The entries of each of `ranges` of `table`, sought through its key index.
fn seeks<'v>(view: &'v View<'_>, table: &TableRef, ranges: impl IntoIterator<Item = KeyRange>) -> Result<Vec<&'v [(Vec<u8>, Vec<StoredEvent>)]>> {
    all_read(ranges.into_iter().map(|(lo, hi)| view.reads.seek(table, &lo, &hi)))
}

/// Every event of the row at each storage key of `keys` of `table`, newest first.
fn points<'v>(view: &'v View<'_>, table: &TableRef, keys: BTreeSet<Vec<u8>>) -> Result<Vec<(Vec<u8>, &'v [StoredEvent])>> {
    all_read(keys.into_iter().map(|key| {
        let iid = view.reads.entity_iid(table, &entity_id(&key))?;
        Ok((key, view.reads.point(table, iid)?))
    }))
}

/// The key ranges of a predicate's rows: each explicit place's, each family member's the places index names, or the
/// whole table where it selects every place.
fn selected_rows(view: &View<'_>, table: &TableName, predicate: &Predicate) -> Result<Vec<KeyRange>> {
    let selection = PlaceSeeks::of(predicate);
    let members = family_members(view, table, &selection)?;
    Ok(selection.row_ranges(members))
}

fn family_members<'v>(view: &'v View<'_>, table: &TableName, selection: &PlaceSeeks) -> Result<impl Iterator<Item = Vec<u8>> + use<'v>> {
    let families = seeks(view, &Index::Places.of(table), selection.family_ranges())?;
    Ok(families.into_iter().flatten().filter_map(|(key, _)| split_ordered_place(key).map(|(place, _)| place)))
}

/// The visible versions an `absent` guard may match ([`GuardSeek`]): the rows the required unit's entries name at its
/// places, the rows the expiry index names where its filter bounds `_expires` above, and each selected place's own key
/// range, or the whole table for every place, otherwise.
fn sought_rows(view: &View<'_>, defined: &Defined, predicate: &Predicate) -> Result<Vec<typed::Row>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let mut rows = Vec::new();
    match GuardSeek::of(predicate) {
        GuardSeek::Units(unit) => {
            let keys = seeks(view, &Index::Units.of(&def.table), [index::unit_entries(&unit)])?.into_iter().flatten()
                .filter_map(|(entry, _)| index::unit_row(entry))
                .filter(|key| rtdb_value::place::split_key(key).is_some_and(|(place, _)| predicate.admits_place(place)))
                .collect();
            for (id, events) in points(view, &table, keys)? {
                rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter())?);
            }
        }
        GuardSeek::Expires(from, to) => {
            let ranges = predicate.places.iter().map(|place| index::expiring_at(place, from, Some(to)))
                .chain(predicate.families.iter().map(|family| index::family_entries(family)));
            let keys = seeks(view, &Index::Expires.of(&def.table), ranges)?.into_iter().flatten()
                .filter_map(|(key, _)| index::entry_row(key, 8)).collect();
            for (id, events) in points(view, &table, keys)? {
                rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter())?);
            }
        }
        GuardSeek::Places => {
            for (id, events) in seeks(view, &table, selected_rows(view, &def.table, predicate)?)?.into_iter().flatten() {
                rows.extend(cells::visible_rows(defined, id, unmasked(view, &table, events).iter())?);
            }
        }
    }
    Ok(rows.into_iter().filter(|row| predicate.admits_place(&row.place)).collect())
}

/// The storage keys of the rows the change index names at a predicate's places after `since`, or at every place.
fn changed_rows(view: &View<'_>, table: &TableName, predicate: &Predicate, since: Version) -> Result<BTreeSet<Vec<u8>>> {
    let changes = Index::Changes.of(table);
    // Every range is requested before any refuses, so one round fetches what each lacks.
    let entries = seeks(view, &changes, PlaceSeeks::of(predicate).change_ranges(since.0))?;
    Ok(entries.into_iter().flatten()
        .filter_map(|(key, _)| index::split_changes_key(key))
        .filter(|(_, position, _)| *position > since.0)
        .map(|(place, _, id)| rtdb_value::place::row_key(&place, id))
        .collect())
}

fn prefix_eligible(view: &View<'_>, definition: &Defined) -> bool {
    !view.meta().shard_placement().has_placed_owners()
        && !definition.def.expires
        && view.meta().visibility(&definition.def.table.table_ref()).is_none()
}

fn definition_at_or_before(view: &View<'_>, table: &TableRef, through: u64) -> bool {
    view.meta().defined_at(table).is_some_and(|basis| {
        basis.database_id() == view.cut.basis.database_id() && basis.position() <= through
    })
}

/// A checked absence only needs the current versions of keys changed since its known-empty cut.
fn staged_absence_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, prefix: Option<&(u64, [u8; 32])>,
) -> Result<Option<Vec<typed::Row>>> {
    let Some(&(through, mask)) = prefix else { return Ok(None); };
    let table = predicate.table.table_ref();
    if through > view.cut.basis.position()
        || !prefix_eligible(view, defined)
        || !definition_at_or_before(view, &table, through)
        || view.meta().restores().iter().any(|restore| restore.at > through)
        || mask != view.head.snapshot().lineage_erasures().read_fingerprint()
        || change_basis_time(view, Version(through))?.is_err()
    {
        return Ok(None);
    }
    let keys = changed_rows(view, &predicate.table, predicate, Version(through))?;
    let mut rows = Vec::new();
    for (id, events) in points(view, &table, keys)? {
        rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter())?);
    }
    Ok(Some(rows))
}

fn staged_place_changes(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, prefix: Option<&(u64, [u8; 32])>,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    if let Some(&(through, mask)) = prefix
        && since.0 <= through && through <= view.cut.basis.position()
        && prefix_eligible(view, defined)
        && mask == view.head.snapshot().lineage_erasures().read_fingerprint()
    {
        match place_changes_after(view, defined, predicate, since, Version(through))? {
            Ok(changes) if changes.wholesale.is_none() => return Ok(Ok(changes)),
            Err(error) => return Ok(Err(error)),
            Ok(_) => {}
        }
    }
    place_changes(view, defined, predicate, since)
}

fn change_basis_time(view: &View<'_>, since: Version) -> Result<std::result::Result<Timestamp, ChangeError>> {
    let head = view.cut;
    let after = match view.exact(Basis::new(head.basis.database_id(), since.0)) {
        Ok(cut) => cut.system_time,
        Err(error) if db_writer::needs_reads(&error) => return Err(error),
        Err(_) => return Ok(Err(ChangeError::Unavailable)),
    };
    let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
    if rtdb_typed::judge::judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {
        return Ok(Err(ChangeError::Retired { floor: Version(head.basis.position()) }));
    }
    Ok(Ok(after))
}

/// The changes at a predicate's places after `since`, over the rows the change index names there: for every row
/// written, deleted or erased after it, the image of each version written since, at its written position, and each
/// version visible at `since`, at the position of the row's first later change. A row an erase after `since` hides
/// keeps its images, so the erase conflicts only at that row's place.
/// A restore that undid batches after `since`, a generation begun after it and a definition recorded after it change
/// the table as a whole.
fn place_changes(view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version) -> Result<std::result::Result<TableChanges, ChangeError>> {
    place_changes_after(view, defined, predicate, since, since)
}

/// Read only candidate keys that changed after the checked prefix, while keeping their original basis and images.
fn place_changes_after(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, changed_after: Version,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    let def = &defined.def;
    let head = view.cut;
    let after = match change_basis_time(view, since)? {
        Ok(after) => after,
        Err(error) => return Ok(Err(error)),
    };
    let basis = Cut { basis: Basis::new(head.basis.database_id(), since.0), system_time: after };
    let latest = Version(head.basis.position());
    let table = def.table.table_ref();
    if inherited_erase_since(view, &table, predicate, since) {
        return Ok(Err(ChangeError::Unavailable));
    }
    let erasures = view.head.snapshot().lineage_erasures();
    let generation = view.meta().table(&table).map_or(0, |definition| definition.generation);
    let erased = erasures.table(&table);
    let boundaries = erasures.boundaries(&table);
    let meta = view.meta();
    let mut changes = TableChanges::default();
    for (key, events) in points(view, &table, changed_rows(view, &def.table, predicate, changed_after)?)? {
        let id = &key;
        // An erase after the basis changes only the rows it hides: their versions stay in the images, so the guard
        // conflicts at their own places and nowhere else in the table. A version an erase by unit named at or before the
        // basis reads as the tombstone it is from then on.
        let mask = |event: &StoredEvent| {
            let header = event.header();
            let source = EraseMark {
                time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal(),
            };
            let mut slot = None;
            let mut later = None;
            if let Some(boundaries) = boundaries.and_then(|rows| rows.get(&event.iid)) {
                for boundary in boundaries {
                    let Some(replacement) = meta.ledger_erase_slot(boundary, source) else { continue; };
                    match meta.erase_on_history(boundary.issuer, boundary.version.0) {
                        Some(at) if at <= since => {
                            if slot != Some(Slot::Erased) { slot = Some(replacement); }
                        }
                        at => later = later.into_iter().chain([at.unwrap_or(latest)]).min(),
                    }
                }
            } else if let Some(erased) = erased {
                // In-flight, unledgered masks were authored on this decision's own version line.
                if let Some(mark) = erased.mark(event.iid).filter(|mark| mark.covers(source.time, source.version, source.ordinal)) {
                    if mark.version <= since.0 { slot = Some(Slot::Erased); }
                    else { later = Some(Version(mark.version)); }
                }
                if let Some((_, at)) = erased.tombstoned_at(event.iid, source.time, source.version, source.ordinal) {
                    if at <= since.0 && slot != Some(Slot::Erased) { slot = Some(Slot::Tombstone); }
                    else if at > since.0 { later = later.into_iter().chain([Version(at)]).min(); }
                }
            }
            (slot, later)
        };
        let mut erased_since = None;
        let owned: Vec<StoredEvent> = events.iter().filter_map(|event| match &event.operation {
            StoredOperation::Erase => Some(event.clone()),
            StoredOperation::Put(stored) if generation > 0
                && cells::written_position(stored).is_none_or(|position| position < generation) => None,
            _ => {
                let (slot, later) = mask(event);
                erased_since = erased_since.into_iter().chain(later).min();
                match slot {
                    Some(Slot::Erased) => None,
                    Some(Slot::Tombstone) => Some(tombstone(event)),
                    None => Some(event.clone()),
                }
            }
        }).collect();
        let events: Vec<&StoredEvent> = owned.iter().collect();
        let later: Vec<&StoredEvent> = events.iter().copied().filter(|event| event_after(event, basis)).collect();
        if later.is_empty() && erased_since.is_none() { continue; }
        let at = |event: &StoredEvent| {
            let position = event_version(event).or_else(|| match &event.operation {
                StoredOperation::Put(stored) => cells::written_position(stored),
                _ => None,
            });
            position.map_or(latest, Version)
        };
        let first = later.iter().map(|event| at(event)).chain(erased_since).min().expect("a later write or erase");
        for event in &later {
            if let StoredOperation::Put(stored) = &event.operation {
                changes.images.push((at(event), cells::row(defined, id, event.valid_time, stored)?));
            }
        }
        // A version already expired at the basis was absent to the guard there, so a later removal of it (a sweep's
        // above all) changes nothing the guard saw.
        let before = cells::visible_rows(defined, id, events.iter().copied().filter(|event| !event_after(event, basis)))?;
        changes.images.extend(before.into_iter().filter(|row| row.live_at(after.0)).map(|row| (first, row)));
    }
    if def.expires {
        changes.expiring = expiring_rows(view, defined, predicate, basis, after)?.into_iter().map(|(_, row)| row).collect();
    }
    let restored = view.meta().restores().iter().any(|restore| restore.at > since.0);
    let regenerated = view.meta().table(&table).is_some_and(|definition| definition.generation > since.0);
    // An evolving definition keeps the table's generation, so its registry row says when the schema last changed.
    let registry = cells::definitions();
    let iid = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&def.table)))?;
    let redefined = view.reads.point(&registry, iid)?.iter().any(|event| event_after(event, basis));
    if restored || regenerated || redefined {
        changes.wholesale = Some(latest);
    }
    Ok(Ok(changes))
}

/// Versions visible at a predicate's places at `basis` with an expiration after the read's evaluation time.
fn expiring_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, basis: Cut, live_at: Timestamp,
) -> Result<Vec<(rtdb_index::projection::VersionId, typed::Row)>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let keys = seeks(view, &Index::Expires.of(&def.table), PlaceSeeks::of(predicate).expiry_ranges())?.into_iter().flatten()
        .filter_map(|(key, _)| index::entry_row(key, 8)).collect();
    let mut rows = Vec::new();
    for (id, events) in points(view, &table, keys)? {
        let at_basis: Vec<StoredEvent> = unmasked(view, &table, events).into_iter().filter(|event| !event_after(event, basis)).collect();
        rows.extend(cells::visible_versions(defined, &id, at_basis.iter(), |_| true)?.into_iter()
            .filter(|(_, row)| predicate.admits_place(&row.place) && row.expires.is_some() && row.live_at(live_at.0))
            .map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
    }
    Ok(rows)
}

/// Every stored version, in every typed table, that carries one of `units` and that no erase already hides, over the
/// rows each table's unit index names for them: the exact versions an erase by unit masks.
fn unit_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<Vec<u8>>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(|unit| index::unit_entries(unit)).collect();
    carrying_versions(view, definitions, &ranges, |row| !row.units.is_disjoint(units))
}

/// Every stored version, in every typed table, that carries a unit whose digest is one of `units` and that no erase
/// already hides: what a fork family member's resolution of a family erase names, holding the units' digests alone.
/// The versions its ancestors' histories hold are hidden already, by the entries of the erases that named them, so
/// only those of its own history are found.
fn digest_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<[u8; 32]>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(index::digest_entries).collect();
    carrying_versions(view, definitions, &ranges, |row| row.units.iter().any(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)))
}

/// Every stored version, in every typed table, of the rows the `units` index entries in `ranges` name, that `carries`
/// and that no erase already hides.
fn carrying_versions(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, ranges: &[KeyRange], carries: impl Fn(&typed::Row) -> bool,
) -> Result<Vec<UnitVersion>> {
    let carrying = all_read(definitions.values().map(|defined| {
        let def = &defined.def;
        let entries = seeks(view, &Index::Units.of(&def.table), ranges.iter().cloned())?;
        let keys: BTreeSet<Vec<u8>> = entries.into_iter().flatten().filter_map(|(entry, _)| index::unit_row(entry)).collect();
        Ok((defined, keys))
    }))?;
    let read = all_read(carrying.into_iter().map(|(defined, keys)| Ok((defined, points(view, &defined.def.table.table_ref(), keys)?))))?;
    let mut found = Vec::new();
    for (defined, rows) in read {
        let table = defined.def.table.table_ref();
        for (key, events) in rows {
            let id = &key;
            // A version an erase already hides is dropped, and one an erase by unit named reads as its tombstone, so
            // neither is found again; nothing below an erase of the whole entity is found either, whether or not its
            // masks are loaded yet.
            for event in unerased_puts(unmasked(view, &table, events)) {
                let StoredOperation::Put(stored) = &event.operation else { continue };
                let row = cells::row(defined, id, event.valid_time, stored)?;
                if carries(&row) {
                    let version = VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
                    let origin = cells::written_position(stored).unwrap_or(0);
                    found.push(UnitVersion { table: defined.def.table.clone(), version, row, origin });
                }
            }
        }
    }
    Ok(found)
}

/// A fork family member's resolution of the family erase closing `units`, as lowered operations: an erase of exactly
/// the versions of its own history that carry one of them, row by row, each as a tombstone over its own valid-time
/// slice, and the end of each such row's `units` entries of those units. It closes no unit by marker: the issuer's
/// ledger entry closed them for the whole family, and the member's own entry names them again.
pub(super) fn resolution_ops(view: &View<'_>, units: &BTreeSet<[u8; 32]>, at: Timestamp) -> Result<Vec<LoweredOp>> {
    let definitions = definitions(view)?;
    let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
    for found in digest_versions(view, &definitions, units)? {
        let (versions, carried) = rows.entry((found.table.clone(), found.row.key())).or_default();
        versions.insert(found.version);
        carried.extend(found.row.units.iter().filter(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)).cloned());
    }
    let rows = all_read(rows.into_iter().map(|((table, key), (versions, carried))| {
        let table_ref = table.table_ref();
        let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
        let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
        let ended = events.iter()
            .find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
            .filter(|event| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
            .filter(|event| matches!(&event.operation, StoredOperation::Put(_)));
        let mut expired = Vec::new();
        let defined = &definitions[&table];
        if defined.def.expires && let Some(ended) = ended && let Some(event) = expired_put(&key, ended, at)? {
            for projection in rtdb_typed::index_projection::expiry_fold_projections(defined, at.0) {
                let group = expiry_group(defined, projection, at, ended, &event)?;
                expired.push((projection, ExpiredEvent { group, ..event.clone() }));
            }
        }
        Ok((table, key, versions, carried, ended.is_some(), expired))
    }))?;
    let mut ops = Vec::with_capacity(rows.len() * 2);
    let mut folded = BTreeMap::<_, BTreeSet<_>>::new();
    for (table, key, versions, carried, ends_visible, expired) in rows {
        ops.push(LoweredOp::EraseVersions {
            table: table.table_ref(), id: entity_id(&key),
            versions: versions.into_iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect(),
            permit_digest: None,
            ends_visible,
        });
        let logical_place = rtdb_value::place::split_key(&key).map(|(place, _)| place);
        for (projection, event) in expired {
            let place = logical_place.ok_or_else(invalid_record)?;
            folded.entry((table.clone(), place.to_vec(), projection)).or_default().insert(event);
        }
        let place = logical_place.filter(|_| view.head.snapshot().placement(&table.table_ref()).placed_by_key_place());
        for unit in carried {
            let entry = entity_id(&index::units_key(&unit, &key));
            ops.push(LoweredOp::Row(match &place {
                Some(place) => RowEffect::ErasePlaced {
                    table: Index::Units.of(&table), rows: vec![PlacedEntity { id: entry, locality: entity_id(place) }], permit_digest: None,
                },
                None => RowEffect::Erase { table: Index::Units.of(&table), ids: vec![entry], permit_digest: None },
            }));
        }
    }
    ops.extend(folded.into_iter().map(|((table, place, projection), events)| LoweredOp::FoldExpired { table, place, projection, events }));
    Ok(ops)
}

/// The put versions of one entity's `events`, newest first, above its newest erase marker: an erase of the whole entity
/// erased every version below it, so none of them may be found, re-erased or held again.
fn unerased_puts(events: Vec<StoredEvent>) -> impl Iterator<Item = StoredEvent> {
    events.into_iter().take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .filter(|event| matches!(event.operation, StoredOperation::Put(_)))
}

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
pub(super) fn answer(key: &[u8], cut: Cut, evidence: Evidence) -> Receipt {
    let outcome = match &evidence {
        Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) =>
            Outcome::Refused { error: index_building() },
        _ => Outcome::Then,
    };
    Receipt {
        key: key.to_vec(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, cancelled_deadlines: Vec::new(), not_after: None,
    }
}

pub(super) struct AdapterResolve<'a> {
    pub(super) request: &'a GuardedWrite,
    pub(super) principal: &'a [u8; 32],
    pub(super) submit: &'a adapter::Submit,
    pub(super) stored: Option<&'a StoredReceipt>,
    pub(super) position: u64,
    /// The time the grant of `position` assigned; `None` where no grant assigned one, and the observed time assigns it here.
    pub(super) time: Option<GrantedTime>,
    pub(super) commit_ts: Option<Timestamp>,
    pub(super) now: Timestamp,
    pub(super) canonical_request: CanonicalRequest,
    pub(super) receipt_retention: std::time::Duration,
    /// Locates a typed row's place name under its table, as a hold's source place is checked (SHARD-v2 R33).
    pub(super) typed_places: crate::typed::placer::TypedPlaces,
    /// The shard deciding a single shard's write, which moves no bound row another shard holds (SHARD-v2 R59).
    pub(super) single_shard: Option<rtdb_format::log_record::shard::ShardId>,
    pub(super) answer_replays: Option<&'a super::answer_replay::AnswerReplays>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned; everything else answers at the head.
pub(super) fn resolve_adapter(view: &View<'_>, input: AdapterResolve<'_>) -> Result<Decision> {
    let AdapterResolve { request, principal, submit, stored, position, time, commit_ts, now, canonical_request, receipt_retention, typed_places, single_shard, answer_replays } = input;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    // A publication settles its staged parts: at its one owner by `publication_settlement`, or, across the owners of a database
    // of shards, by each owner's edit, which the shard runtime judges at that owner and installs in its share (SHARD-v2 R37).
    if stored.is_none() && adapter.publication_manifest.is_some() && adapter.publication_settlement.is_none() && adapter.owner_settlements.is_none() {
        return Err(invalid_record());
    }
    if stored.is_none()
        && let Some(live_until) = adapter.publication_live_until
        && commit_ts.is_none_or(|at| at >= live_until)
    {
        return Err(Anomaly::from_code(
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::PublicationMoved).code(),
            "A staged leg is no longer live at the Publish grant",
        ));
    }
    if stored.is_none()
        && let Some(settlement) = &adapter.publication_settlement
        && view.meta().staging_root() != &settlement.predecessor
    {
        return Err(Anomaly::from_code(
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code(),
            "The staged-publication directory moved during preparation",
        ));
    }
    let visibility = &adapter.visibility;
    if submit.explicitly_raises_generation_floor() && *visibility.read_scope() != rtdb_value::labels::ReaderScope::Unrestricted {
        let kind = rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied);
        return Err(Anomaly::from_code(kind.code(), "Raising a generation floor requires unrestricted database authority"));
    }
    let assign = |previous| match time {
        Some(Ok(granted)) => Ok(granted),
        Some(Err(refusal)) => Err(refusal.into()),
        None => crate::system_time::assign(None, previous, crate::system_time::TimeReq::Observed(now.0))
            .map(Timestamp)
            .map_err(Refusal::from),
    };
    let assigned = assign(head(view).time.map(|time| time.0)).ok();
    let mut predecessor = ViewPredecessor::read(view, request.key.clone(), adapter, stored, receipt_retention, assigned, typed_places, answer_replays)?;
    let fingerprint = |submit: &adapter::Submit| crate::adapter::submission_fingerprint(submit, adapter.publication_manifest, adapter.publication_intent);
    // A batch whose bounds need rows the judge has not read re-plans at the same view (SHARD-v2 R59): the block, then the parent,
    // then every other block for a reclaim at one cut, each judged over the whole batch again, so a commit-time refusal is the
    // serial one. A row this view cannot reach lies at another shard, whose writer the decision must take part in.
    let resolved = loop {
        match SubmitJudge::judge_at_reporting(&predecessor, visibility, *principal, submit, now, fingerprint, assign, adapter.work.as_ref()) {
            Err(Refusal::BoundUnread { keys }) => {
                if !predecessor.read_bound_rows(view, keys)? {
                    return Err(Anomaly::from_code(crate::errors::BOUND_ELSEWHERE, "A spend of an escrowed bound needs a row another shard holds"));
                }
            }
            Err(Refusal::UniqueUnread(reads)) => {
                let counts = all_read(reads.into_iter().map(|read| {
                    let table = read.table.table_ref();
                    let generation = view.meta().table(&table).ok_or_else(invalid_record)?.generation;
                    let range = rtdb_fold_persisted::persisted::CountRange::OrderedPrefix {
                        identity: read.projection, generation, prefix: read.prefix.clone(), at: read.time, sliced: read.sliced,
                    };
                    // The placed reader checks the Coverage owners tile the predecessor before adopting the count.
                    let coverage = view.reads.coverage(&table, read.projection, generation);
                    let count = view.reads.count(ReadKey::Count { table: table.clone(), range });
                    if !coverage?.complete() {
                        return Err(rtdb_fold_persisted::index::section_missing(&table));
                    }
                    Ok((read, count?))
                }))?;
                predecessor.unique_counts.extend(counts);
            }
            resolved => break resolved,
        }
    };
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(Refusal::ProtectedRowUnreadable) => return Err(rtdb_value::labels::ProtectedRowUnreadable.into()),
        Err(refusal) => {
            let reservation_guard = match &refusal {
                Refusal::AssertFailed { guard } => submit.guards.get(*guard).cloned(),
                _ => None,
            };
            let receipt = answer(&request.key, view.cut, Evidence::Unrecorded(refusal));
            return Ok(Decision::Answer(Receipt { reservation_guard, ..receipt }));
        }
    };
    let batch = match resolution {
        Resolution::Replay(_) => {
            let stored = stored.ok_or_else(|| Anomaly::from_code(crate::errors::REPLAY, "A replayed submission has no stored receipt"))?;
            return Ok(Decision::Answer(replay(&stored.receipt)));
        }
        Resolution::Validated { head, branch } if adapter.publication_settlement.is_none() && adapter.owner_settlements.is_none() => {
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Validated { head, branch })));
        }
        Resolution::Validated { head, branch } => SubmitFrame::validated_publication(
            head, Version(position), assigned.ok_or_else(invalid_record)?, now, adapter, branch,
        )?,
        Resolution::Append(batch) => {
            let batch = batch.at_log_position(Version(position)).ok_or_else(||
                Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The adapter batch must follow the applied prefix"))?;
            SubmitFrame::from_batch(batch).with_publication_manifest(adapter.publication_manifest)
        }
    };
    let frame = batch.encode()?;
    let evidence = SubmitFrame::decode(&frame)?.evidence(adapter::batch_digest(&frame));
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, Decided { metadata, effects }) = match batch.outcome() {
        BatchOutcome::Writes { branch, writes, .. } => {
            let mut then = Candidate::new(view, cut, None)?;
            let closed = closed_units(submit, *branch)?;
            then.execute_adapter(&lower(writes, &closed, position, cut.system_time, &placed)?, &request.key)?;
            then.check_constraints(visibility)?;
            let mut decided = then.into_decided();
            // A hold is ordered by the decision of the owner of its source place at the grant (SHARD-v2 R33). An erase is a
            // global record, which only home decides (V6'), so it holds exactly the copies lying at home's own places.
            crate::typed::hold_places::require_owned_holds(
                &decided.effects, view.meta().shard_placement(), Version(position),
                &crate::typed::placer::Locator::new(view.head, typed_places), rtdb_format::log_record::shard::ShardId::HOME,
            )?;
            let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
            decided.metadata.set_generation_floors(rtdb_typed::generation_floor::GenerationFloors::of_arm(selected));
            // A single shard's write that borrows from a bound's parent or reclaims another owner's block moves a row another
            // shard holds (SHARD-v2 R59): it stages nothing here, and its writer re-plans it as an `Xact` with those shards. A
            // definition is a global record every shard folds at its version, each deleting the blocks of the bounds it ends that lie
            // there ([`ResolvedTransact::bound_blocks_at`]): it is re-planned for none.
            if let Some(own) = single_shard.filter(|_| decided.metadata.defines().is_empty()) {
                let elsewhere = crate::typed::bound_places::bound_shards(&decided.effects, view.meta().shard_placement(), own);
                if let Some(shard) = elsewhere.first() {
                    return Err(Anomaly::from_code(crate::errors::BOUND_ELSEWHERE, "A spend of an escrowed bound moves a row another shard holds")
                        .with_context("shard", shard.0.into()));
                }
            }
            let digests = closed.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
            decided.effects.extend(super::decide::router::erase_models(view, &digests, Version(position))?);
            if let Some(settlement) = &adapter.publication_settlement {
                decided.metadata.settle_staging(settlement.clone());
            }
            (Outcome::Then, decided)
        }
        BatchOutcome::Refused(cause) => (Outcome::Refused { error: recorded_refusal(cause) }, Decided::default()),
    };
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, cancelled_deadlines: Vec::new(), not_after: None,
    };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    Ok(Decision::Append {
        position,
        tx: ResolvedTransact {
            fingerprint: *batch.fingerprint(), receipt, metadata, effects, receipt_namespace: None, admitted_at: now, commit_ts,
            request: Some(canonical_request),
            adapter_frame: Some(frame), receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: single_shard, appended: None,
        },
        cut,
    })
}

fn clock_refused() -> Anomaly {
    Anomaly::from_code(crate::errors::CLOCK_REFUSED, "The submission's requested time cannot be assigned")
}

fn recorded_refusal(cause: &Refusal) -> Anomaly {
    if cause.bound_denial().is_some() { Anomaly::capacity_exceeded() } else { clock_refused() }
}

fn index_building() -> Anomaly {
    Anomaly::from_code(crate::errors::INDEX_BUILDING, "A define names an index its table stages that is still being backfilled")
}

/// The batch's writes, at `position`, as table operations, in order. A row is stored at its storage key, its place and
/// id together. An erase by unit masks exactly the versions it names ([`LoweredOp::EraseVersions`]), never the whole row. A definition is a registry row, and every definition declares the table and its indexes erasable, its
/// schema redeclaring a dropped table; an evolving definition keeps the table's rows, and only a drop empties it and
/// its indexes. Each put, delete and erase writes its index entries ([`index`]) beside the row. The units `closed` the
/// batch's erases close are marked first ([`LoweredOp::CloseUnits`]), so no put of the batch carries one.
///
/// A table placed by its key's place (SHARD-v2) declares that placement, the one SQL `PLACE BY` declares, for itself and
/// each of its index tables ahead of its storage, and every row and index entry of it is keyed at its place: a put
/// carries the `_place` cell its locality is read from, and a delete or erase names the place as its row's locality value
/// ([`RowEffect::DeletePlaced`], [`RowEffect::ErasePlaced`]). `placed` says which tables the head already places; a table
/// the batch defines placed is placed from its define on. A table that is not placed lowers exactly as before.
pub(super) fn lower(
    writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>, position: u64, commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<Vec<LoweredOp>> {
    use rtdb_value::time::Interval;
    let from_commit = || Interval::new(commit_time, Timestamp::MAX).map(ValidTime::Literal);
    let registry = cells::definitions();
    let mut ops = Vec::with_capacity(writes.len() + 1);
    if !closed.is_empty() {
        ops.push(LoweredOp::CloseUnits(closed.clone()));
    }
    let mut defined_placed: BTreeSet<TableRef> = BTreeSet::new();
    let put = |table: TableRef, id: &[u8], stored: StructFields<Value>, valid| RowEffect::Put {
        table,
        rows: vec![Row { id: entity_id(id), valid, cells: stored.into_iter().map(|(name, value)| (name, Cell::Value(value))).collect() }],
        if_absent: false,
    };
    // The row `id` of a placed table, named with the locality value that places it: its key's place.
    let located = |id: &[u8], place: &[u8]| PlacedEntity { id: entity_id(id), locality: entity_id(place) };
    let entries = |ops: &mut Vec<LoweredOp>, entries: Vec<index::Entry>, permit: Option<[u8; 32]>, placed: bool, held: Option<&typed::Row>| {
        for entry in entries {
            ops.push(LoweredOp::Row(match entry {
                index::Entry::Put { index, key, row, place } => {
                    let mut cells = StructFields::from([(index::ROW_CELL.to_owned(), Value::Binary(row))]);
                    if placed { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }
                    if let Some(held) = held.filter(|_| index::is_held_units(&index)) {
                        for column in ["source_table", "source_place", "source_id"] {
                            if let Some(value) = held.columns.get(column) {
                                cells.insert(column.to_owned(), cells::stored(value)?);
                            }
                        }
                        cells.insert(rtdb_typed::erase::HELD_POSTING_UNITS.to_owned(),
                            Value::list(held.units.iter().map(|unit| Value::Binary(rtdb_value::unit_digest::UnitDigest::of(unit).0.to_vec())).collect()));
                    }
                    put(index, &key, cells, None)
                }
                index::Entry::Erase { index, key, place } if placed => {
                    RowEffect::ErasePlaced { table: index, rows: vec![located(&key, &place)], permit_digest: permit }
                }
                index::Entry::Erase { index, key, .. } => RowEffect::Erase { table: index, ids: vec![entity_id(&key)], permit_digest: permit },
                index::Entry::End { index, key, place } if placed => RowEffect::DeletePlaced {
                    table: index, rows: vec![located(&key, &place)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
                },
                index::Entry::End { index, key, .. } => RowEffect::Delete {
                    table: index, ids: vec![entity_id(&key)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
                },
            }));
        }
        Ok::<(), Anomaly>(())
    };
    for write in writes {
        match write {
            adapter::Write::Define { def, lineage, visibility, uncovered_fields } => {
                let table = def.table.table_ref();
                // A table is placed by what it declares and never changes it: a define of a table the head places that
                // does not repeat the declaration is refused `rtdb.place/immutable`, as the catalog keeps the class the
                // table was declared with, even across a drop.
                if def.place_by.is_some() || placed(&table) {
                    let class = def.place_by.as_ref().map_or(rtdb_value::id::PlacementClass::Home, |_|
                        rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() });
                    for placed_table in std::iter::once(table.clone()).chain(Index::ALL.map(|kind| kind.of(&def.table))) {
                        ops.push(LoweredOp::Catalog(CatalogEffect::Declare { table: placed_table, change: Declaration::Place(class.clone()) }));
                    }
                }
                if def.place_by.is_some() { defined_placed.insert(table.clone()); }
                let places_entries = def.place_by.is_some() || placed(&table);
                ops.push(LoweredOp::TypedStorage { table: table.clone(), columns: system_schema() });
                if let Some(visibility) = visibility {
                    ops.push(LoweredOp::Catalog(CatalogEffect::Declare {
                        table, change: Declaration::Visibility(visibility.clone()),
                    }));
                }
                for kind in Index::ALL {
                    ops.push(LoweredOp::TypedStorage { table: kind.of(&def.table), columns: index_schema(places_entries) });
                }
                let id = cells::definition_id(&def.table);
                let stored = cells::encode_definition(&lineage.defined(def.clone(), position, uncovered_fields.clone()))?;
                ops.push(LoweredOp::Row(put(registry.clone(), &id, StructFields::from([(cells::DEFINITION_CELL.to_owned(), stored)]), None)));
            }
            adapter::Write::Drop(table) => {
                ops.push(LoweredOp::Catalog(CatalogEffect::Declare { table: table.table_ref(), change: Declaration::Drop }));
                ops.extend(Index::ALL.map(|kind| LoweredOp::Catalog(CatalogEffect::Declare { table: kind.of(table), change: Declaration::Drop })));
                ops.push(LoweredOp::Row(RowEffect::Delete { table: registry.clone(), ids: vec![entity_id(&cells::definition_id(table))], valid: None }));
            }
            adapter::Write::Put { table, row } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                let stored = cells::cells(row)?;
                let valid = if row.valid == typed::ValidTime::ALWAYS {
                    from_commit()?
                } else {
                    ValidTime::Literal(Interval::from_micros(row.valid.from, row.valid.to.unwrap_or(i64::MAX))?)
                };
                ops.push(LoweredOp::Row(put(table.table_ref(), &row.key(), stored, Some(valid))));
                // An escrowed bound's rows are read by key alone and declare no index (SHARD-v2 R59): a block lies at its own
                // shard, and no index entry of it lies anywhere else.
                if !rtdb_typed::bound::is_bound_table(table) {
                    entries(&mut ops, index::put_entries(table, row, position), None, is_placed, table.is_held().then_some(row))?;
                }
            }
            adapter::Write::Delete { table, key, valid } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                let valid = match valid {
                    adapter::DeleteValidTime::FromCommit => Some(from_commit()?),
                    adapter::DeleteValidTime::All => Some(ValidTime::Literal(Interval::ALL)),
                    adapter::DeleteValidTime::Interval(valid) =>
                        Some(ValidTime::Literal(Interval::from_micros(valid.from, valid.to.unwrap_or(i64::MAX))?)),
                };
                ops.push(LoweredOp::Row(match rtdb_value::place::split_key(key) {
                    Some((place, _)) if is_placed => RowEffect::DeletePlaced { table: table.table_ref(), rows: vec![located(key, place)], valid },
                    _ => RowEffect::Delete { table: table.table_ref(), ids: vec![entity_id(key)], valid },
                }));
                // A bound row has no index entry to end (SHARD-v2 R59), as its put writes none.
                if !rtdb_typed::bound::is_bound_table(table) {
                    entries(&mut ops, index::removal_entries(table, key, position, false, &BTreeSet::new()), None, is_placed, None)?;
                }
            }
            adapter::Write::Erase { table, key, permit, units, versions, ends_visible } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                ops.push(LoweredOp::EraseVersions {
                    table: table.table_ref(), id: entity_id(key),
                    versions: versions.iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect(),
                    permit_digest: Some(*permit),
                    ends_visible: *ends_visible,
                });
                entries(&mut ops, index::removal_entries(table, key, position, true, units), Some(*permit), is_placed, None)?;
            }
            adapter::Write::EndExpiries { table, key, expiries } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                entries(&mut ops, index::expiry_ends(table, key, expiries), None, is_placed, None)?;
            }
            adapter::Write::FoldExpired { table, place, projection, events } => {
                ops.push(LoweredOp::FoldExpired { table: table.clone(), place: place.clone(), projection: *projection, events: events.clone() });
            }
        }
    }
    Ok(ops)
}

/// The system columns every typed table declares, which redeclare a dropped table.
fn system_schema() -> StructFields<LogicalType> {
    StructFields::from([(typed::PLACE.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))])
}

/// The columns of an index table's entries: the storage key of the row each names, and, where the table is placed, the
/// place cell the entry's own place is read from, as its rows' are.
fn index_schema(placed: bool) -> StructFields<LogicalType> {
    let mut schema = StructFields::from([(index::ROW_CELL.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))]);
    if placed {
        schema.insert(typed::PLACE.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary));
    }
    schema
}

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and the record writes exactly the frame's keys.
/// A record without a frame carries no adapter receipt.
pub(super) fn check_record(tx: &ResolvedTransact, head: Cut) -> Result<()> {
    let Some(frame_bytes) = &tx.adapter_frame else {
        return if tx.receipt.adapter.is_some() || tx.metadata.staging().is_some() || tx.metadata.generation_floors().is_some() { Err(invalid_record()) } else { Ok(()) };
    };
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (principal, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let manifest = adapter.publication_manifest;
    let frame = SubmitFrame::decode(frame_bytes)?;
    let receipt = &tx.receipt;
    let applied = frame.head();
    let db_log = LogId::of(head.basis.database);
    let predecessor = receipt.basis.position().checked_sub(1).ok_or_else(invalid_record)?;
    if predecessor < head.basis.position()
        || request.key != crate::adapter::submission_key(principal, &submit.retry_key, manifest) || receipt.key != request.key
        || frame.publication_manifest() != manifest
        || tx.metadata.staging().is_some_and(|edit| manifest.is_none() || edit.next.charged_bytes() >= edit.predecessor.charged_bytes())
        || ((manifest.is_some() || adapter.visibility.reader_scope_token().is_some())
            && crate::adapter::submission_fingerprint(submit, manifest, adapter.publication_intent)
                .map(|digest| adapter.visibility.bind_submit_fingerprint(digest)).ok().as_ref() != Some(&tx.fingerprint))
        || frame.principal() != principal || frame.retry_key() != submit.retry_key.as_slice()
        || frame.fingerprint() != &tx.fingerprint
        || frame.predecessor().cut != (LogCut { log: db_log, through: Version(predecessor) })
        || frame.predecessor().time != (head.basis.position() > 0).then_some(head.system_time)
        || applied.cut.through.0 != receipt.basis.position() || applied.time != Some(receipt.system_time)
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
        || tx.receipt_namespace.is_some()
        || receipt.erasure.is_some()
    {
        return Err(invalid_record());
    }
    if submit.names_sweep().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !submit.sweep_entries().is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0))
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    // A system `Xact` (SHARD-v2 R59) is the shard runtime's, under its own receipt scope, and writes the escrow's rows alone.
    let system = submit.names_system().is_some() || *principal == adapter::SYSTEM_PRINCIPAL;
    if system && (
        *principal != adapter::SYSTEM_PRINCIPAL
        || submit.system_move().is_none()
        || !matches!(frame.outcome(), BatchOutcome::Writes { writes, .. } if writes.iter().all(|write| match write {
            adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. } => rtdb_typed::bound::is_bound_table(table),
            _ => false,
        }))
    ) {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, adds: added, condition_adds, row_deadlines, cancelled, erasures, fit_denials } => {
            if let Some(fit) = submit.fit_condition().filter(|_| *branch == adapter::Branch::Alternative) {
                let mut named = fit.groups();
                if (fit_denials.is_empty() && !fit.additional_bounds.is_empty())
                    || !fit_denials.iter().all(|failed| named.any(|group| group == failed))
                {
                    return Err(invalid_record());
                }
            } else if !fit_denials.is_empty() {
                return Err(invalid_record());
            }
            // One owner's share of a publication settled across the owners of a database of shards settles that owner's edit,
            // or none where the owner holds no part (SHARD-v2 R37); a record a log holds whole always settles one.
            let share_settles_none = manifest.is_some() && tx.kept_owner.is_some();
            if manifest.is_some() != tx.metadata.staging().is_some() && !share_settles_none { return Err(invalid_record()); }
            let page = submit.sweep_entries();
            let ops = match branch {
                adapter::Branch::Primary => submit.ops.as_slice(),
                adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
            };
            if tx.metadata.generation_floors().is_some()
                || ops.iter().any(|op| matches!(op, adapter::Mutation::RaiseGenerationFloor { .. }))
            {
                let expected = rtdb_typed::generation_floor::GenerationFloors::of_arm(ops);
                if tx.metadata.generation_floors() != (!expected.is_empty()).then_some(&expected) {
                    return Err(invalid_record());
                }
            }
            let mut ended_rows = BTreeSet::new();
            let mut erased_versions = BTreeSet::new();
            if writes.iter().any(|write| matches!(write, adapter::Write::FoldExpired { .. })) {
                for write in writes {
                    match write {
                        adapter::Write::Put { table, row } => { ended_rows.insert((table, row.key())); }
                        adapter::Write::Delete { table, key, .. } => { ended_rows.insert((table, key.clone())); }
                        adapter::Write::Erase { table, key, versions, ends_visible: true, .. } => {
                            erased_versions.extend(versions.iter().map(|version| ((table, key.clone()), *version)));
                        }
                        _ => {}
                    }
                }
            }
            for write in writes {
                let allowed = match (page, write) {
                    (_, adapter::Write::FoldExpired { table, events, .. }) => {
                        !events.is_empty() && events.iter().all(|event| {
                            let row = (table, event.key.clone());
                            let version = VersionAt { system_from: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
                            event.deadline <= receipt.system_time.0 && (ended_rows.contains(&row) || erased_versions.contains(&(row, version)))
                        })
                    }
                    (Some(entries), adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All }) => {
                        entries.iter().any(|entry| entry.table == *table && entry.key == *key)
                    }
                    (Some(entries), adapter::Write::EndExpiries { table, key, expiries }) => {
                        expiries.iter().all(|&expires| entries.iter().any(|entry|
                            entry.table == *table && entry.key == *key && entry.expires == expires))
                    }
                    (None, adapter::Write::EndExpiries { .. } | adapter::Write::Delete { valid: adapter::DeleteValidTime::All, .. })
                    | (Some(_), _) => false,
                    (None, adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::Interval(valid) }) => {
                        ops.iter().any(|op| match op {
                            adapter::Mutation::Retract { table: target, place, id, from, to } => target == table
                                && rtdb_value::place::row_key(place, id) == *key
                                && adapter::Instant::retract_interval(*from, *to, receipt.system_time)
                                    .is_some_and(|requested| requested.intersection(*valid) == Some(*valid)),
                            _ => false,
                        })
                    }
                    (None, _) => true,
                };
                if !allowed { return Err(invalid_record()); }
            }
            let condition = submit.selected_adds(*branch);
            if !condition_adds.is_empty() && (condition_adds.len() != condition.len()
                || condition_adds.iter().zip(condition).any(|(result, spec)| result.effective_delta != spec.delta))
            {
                return Err(invalid_record());
            }
            let mut adds = added.iter();
            let mut erased = erasures.iter();
            let mut deadlines = row_deadlines.iter();
            for (ordinal, op) in ops.iter().enumerate() {
                if let adapter::Mutation::Add(spec) = op {
                    let add = adds.next().ok_or_else(invalid_record)?;
                    let refuses = spec.overflow == rtdb_index::total::Overflow::Refuse;
                    if add.mutation_ordinal as usize != ordinal
                        || !(spec.delta.min(0)..=spec.delta.max(0)).contains(&add.effective_delta)
                        || refuses && add.effective_delta != spec.delta
                    {
                        return Err(invalid_record());
                    }
                }
                if matches!(op, adapter::Mutation::Erase(_))
                    && erased.next() != Some(&adapter::erasure_id(applied.cut.through, u32::try_from(ordinal).map_err(|_| invalid_record())?))
                {
                    return Err(invalid_record());
                }
                if let adapter::Mutation::RowDeadline(edit) = op {
                    let expected = rtdb_typed::judge::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || erased.next().is_some() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            // Each cancelled deadline's row is one the frame's writes remove: deleted, its visible version erased, or its
            // table dropped.
            let removes = |table: &TableRef, key: &[u8]| writes.iter().any(|write| match write {
                adapter::Write::Delete { valid, .. } if !valid.at(receipt.system_time.0).contains(receipt.system_time.0) => false,
                adapter::Write::Delete { table: removed, key: row, .. } | adapter::Write::Erase { table: removed, key: row, ends_visible: true, .. } =>
                    removed.table_ref() == *table && row.as_slice() == key,
                adapter::Write::Drop(dropped) => dropped.table_ref() == *table,
                adapter::Write::Erase { ends_visible: false, .. } | adapter::Write::Put { .. }
                | adapter::Write::Define { .. } | adapter::Write::EndExpiries { .. } | adapter::Write::FoldExpired { .. } => false,
            });
            if !cancelled.iter().all(|ended| removes(&ended.address.key.table, &ended.address.key.bytes)) {
                return Err(invalid_record());
            }
            for write in writes {
                if let adapter::Write::Define { def, uncovered_fields, .. } = write {
                    let id = cells::definition_id(&def.table);
                    let ground = tx.effects.iter().find_map(|effect| match effect {
                        Effect::Put { table, cells, .. } if *table == crate::typed::cells::definitions()
                            && matches!(cells.get("_id"), Some(Value::Binary(key)) if *key == id) => Some(cells),
                        _ => None,
                    }).ok_or_else(invalid_record)?;
                    if &cells::decode_definition(ground)?.uncovered_fields != uncovered_fields { return Err(invalid_record()); }
                }
                if let adapter::Write::Define { def, visibility: Some(expected), .. } = write {
                    let table = def.table.table_ref();
                    let actual = tx.metadata.defines().iter().rev().find(|(defined, _)| *defined == table)
                        .and_then(|(_, definition)| definition.visibility.as_ref());
                    if actual != Some(expected) { return Err(invalid_record()); }
                }
            }
            // Match deletes over their exact valid-time interval as well as their keys.
            let from_commit = rtdb_value::time::Interval::new(receipt.system_time, Timestamp::MAX)?;
            let closed = closed_units(&submit, *branch)?;
            let written = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &|_| false)?.iter().flat_map(|op| match op {
                LoweredOp::Row(RowEffect::Put { table, rows, .. }) => rows.iter().map(|row| (table.clone(), row.id.clone(), 0u8, None)).collect::<Vec<_>>(),
                LoweredOp::CloseUnits(units) => units.iter().map(|unit| (erased_units::marker_table(), erased_units::marker_id(unit), 0, None)).collect(),
                LoweredOp::Row(RowEffect::Delete { table, ids, valid }) => {
                    let interval = match valid {
                        Some(ValidTime::Literal(interval)) => *interval,
                        _ => from_commit,
                    };
                    ids.iter().map(|id| (table.clone(), id.clone(), 1, Some((interval.lower(), interval.upper())))).collect()
                }
                LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => ids.iter().map(|id| (table.clone(), id.clone(), 2, None)).collect(),
                LoweredOp::EraseVersions { table, id, .. } => vec![(table.clone(), id.clone(), 2, None)],
                _ => Vec::new(),
            }).collect::<BTreeSet<_>>();
            let effected = tx.effects.iter().filter(|effect| !effect.is_tally() && !matches!(effect, Effect::Place { .. })).map(|effect| match effect {
                Effect::Put { table, cells, .. } => match cells.get("_id") {
                    Some(Value::Binary(key)) => Ok((table.clone(), entity_id(key), 0, None)),
                    _ => Err(invalid_record()),
                },
                Effect::Delete { table, id, valid } | Effect::DeletePlaced { table, id, valid, .. } => {
                    Ok((table.clone(), id.clone(), 1, Some((valid.lower(), valid.upper()))))
                }
                Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => {
                    Ok((table.clone(), id.clone(), 2, None))
                }
                _ => Err(invalid_record()),
            }).collect::<Result<BTreeSet<_>>>()?;
            let folded = writes.iter().filter_map(|write| match write {
                adapter::Write::FoldExpired { table, place, projection, events } => Some((table, place, projection, events)),
                _ => None,
            }).collect::<Vec<_>>();
            let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
                Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events)),
                _ => None,
            }).collect::<Vec<_>>();
            // The placements a record declares are the frame's defines': a table placed by its key's place, and each of its
            // index tables, and no other.
            let declared: BTreeMap<TableRef, rtdb_value::id::PlacementClass> = writes.iter().filter_map(|write| match write {
                adapter::Write::Define { def, .. } => def.place_by.as_ref().map(|_| def),
                _ => None,
            }).flat_map(|def| {
                std::iter::once(def.table.table_ref()).chain(Index::ALL.map(|kind| kind.of(&def.table)))
                    .map(|table| (table, rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() })).collect::<Vec<_>>()
            }).collect();
            if receipt.outcome != Outcome::Then || written != effected || folded != applied_folds
                || tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))
            {
                return Err(invalid_record());
            }
        }
        BatchOutcome::Refused(cause) => {
            if !matches!(&receipt.outcome, Outcome::Refused { error } if error.code == recorded_refusal(cause).code)
                || !tx.effects.is_empty() || !tx.metadata.is_empty()
            {
                return Err(invalid_record());
            }
            if let Some((branch, disclosure)) = cause.bound_denial() {
                let ops = submit.selected_ops(branch).ok_or_else(invalid_record)?;
                let adds = submit.selected_adds(branch);
                if adapter.visibility.reader_scope_token().is_none()
                    || disclosure.contributors.mutations.iter().any(|&index| index as usize >= ops.len())
                    || disclosure.contributors.condition_adds.iter().any(|&index| index as usize >= adds.len())
                {
                    return Err(invalid_record());
                }
            }
        }

    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> TableName { TableName::new("app", "accounts").unwrap() }

    #[test]
    fn typed_erase_guard_uses_the_receiving_reflection_for_an_issuer_beyond_the_fork() {
        use rtdb_fold_core::erasure::{LedgerBoundary, LedgerTarget};
        use rtdb_fold_persisted::history::DbHead;

        let (issuer, child) = ([1; 16], [2; 16]);
        let boundary = LedgerBoundary {
            issuer, version: Version(7), time: Timestamp(100), target: LedgerTarget::Whole { ordinal: 1 },
        };
        let open = DbHead::genesis(child).with_ancestors(issuer, 4, &DbHead::genesis(issuer));
        assert!(ledger_erase_after(&open, &boundary, Version(8)));
        let reflected = open.record_lineage_masks(Version(9), &[(issuer, 7)]);
        assert!(ledger_erase_after(&reflected, &boundary, Version(8)));
        assert!(!ledger_erase_after(&reflected, &boundary, Version(9)));
    }

    #[test]
    fn a_membership_owner_can_invalidate_a_witness_without_a_data_write() {
        use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}, witness::{DerivedFootprint, MembershipRange}};
        use rtdb_typed::filter::ValidSelect;
        use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place, prefix_range};

        let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
        let section = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
        let place = b"cleared".to_vec();
        let range = prefix_range(ordered_place(&place));
        let mut key = range.0.clone();
        assert!(ordered_field(&FieldValue::Binary(b"family\0new"), &mut key));
        key.extend(ordered_place(b"grant-42"));
        let membership = MembershipRange {
            section: section.clone(), range, place, family: b"family".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_place(b"family\0existing"))])
            .with_membership(membership);
        let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
        let selection = WitnessSelection {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
        };
        let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(50));
        let grant = SignedEntry {
            key, version: VersionId { iid: [1; 16], system_from: 60, version: 0, ordinal: 0 },
            at: 6, time: 60, sign: Sign::Plus, payload: Vec::new(), summary: Summary { rows: 1, ..Summary::default() },
        };
        let part = |commits| WitnessPart {
            commits, router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
        };
        let owners = || vec![part(BTreeMap::new()), part(BTreeMap::from([
            (6, (IndexDelta::from([(section.clone(), vec![grant.clone()])]), false)),
        ]))];
        assert!(matches!(judge_witness_parts(&witness, owners(), Version(6), Timestamp(60)).unwrap(),
            super::super::LiveWitness::Invalidated));
        assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(5)).unwrap(), None);
        assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(6)).unwrap(), Some(Version(6)));
    }

    #[test]
    fn membership_selectors_are_judged_independently_in_one_commit() {
        use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}, witness::{DerivedFootprint, MembershipRange}};
        use rtdb_typed::filter::ValidSelect;
        use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place, prefix_range};

        let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
        let registry = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
        let prefix = |grant| {
            let mut key = ordered_place(b"registry");
            assert!(ordered_field(&FieldValue::Int64(grant), &mut key));
            key
        };
        let selector = |grant| MembershipRange {
            section: registry.clone(), range: prefix_range(prefix(grant)), place: b"registry".to_vec(),
            family: b"family".to_vec(), arity: 2, member_column: 1, valid: None,
        };
        let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_place(b"family\0member"))])
            .with_membership(selector(1)).with_membership(selector(3));
        let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
        let selection = WitnessSelection {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
        };
        let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(50));
        let signed = |grant, sign| {
            let mut key = prefix(grant);
            assert!(ordered_field(&FieldValue::Binary(b"family\0member"), &mut key));
            SignedEntry {
                key, version: VersionId { iid: [1; 16], system_from: 60, version: 0, ordinal: 0 },
                at: 6, time: 60, sign, payload: Vec::new(), summary: Summary { rows: 1, ..Summary::default() },
            }
        };
        let parts = |entries| vec![WitnessPart {
            commits: BTreeMap::from([(6, (IndexDelta::from([(registry.clone(), entries)]), false))]),
            router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
        }];
        assert_eq!(judge_unchanged_witness_parts(&witness, parts(vec![signed(2, Sign::Plus)]), Version(6)).unwrap(), None);
        let transferred = vec![signed(1, Sign::Minus), signed(3, Sign::Plus)];
        assert_eq!(judge_unchanged_witness_parts(&witness, parts(transferred.clone()), Version(6)).unwrap(), Some(Version(6)));
        assert!(matches!(judge_witness_parts(&witness, parts(transferred), Version(6), Timestamp(60)).unwrap(),
            super::super::LiveWitness::Invalidated));
    }

    /// SHARD-v2 ix-guard: the parts of a witness that spans two owners are judged by one matcher at one cut. A commit on
    /// either owner's place invalidates it, a commit above the cut or on a place outside the footprint does not, and a
    /// stale part, an expired row or a cut below the witness's own is judged as the unsharded evaluator judges them.
    #[test]
    fn a_witness_spanning_two_owners_is_judged_by_one_matcher_at_one_cut() {
        use rtdb_typed::filter::ValidSelect;
        use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, SignedEntry, Summary}, footprint::Footprint};
        use rtdb_value::index_key::{ordered_place, prefix_range};
        use rtdb_index::witness::DerivedFootprint;
        use rtdb_typed::filter::WitnessSelection;

        let key = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
        let (left, right) = (b"left".to_vec(), b"right".to_vec());
        let footprint = DerivedFootprint::new(
            BTreeMap::from([(key.clone(), BTreeSet::from([left.clone(), right.clone()]))]),
            Footprint::keys(vec![prefix_range(ordered_place(&left)), prefix_range(ordered_place(&right))]),
        );
        let selection = WitnessSelection {
            table: table(), places: BTreeSet::from([left.clone(), right.clone()]), families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let cut = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 5), system_time: Timestamp(50) };
        let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(60));
        let write = |place: &[u8], at: u64| -> (u64, (IndexDelta, bool)) {
            let entry = SignedEntry {
                key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: at as i64, version: at, ordinal: 0 },
                at, time: at as i64, sign: Sign::Minus, payload: Vec::new(), summary: Summary::default(),
            };
            (at, (BTreeMap::from([(key.clone(), vec![entry])]), false))
        };
        let part = |commits: Vec<(u64, (IndexDelta, bool))>| WitnessPart {
            commits: commits.into_iter().collect(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
        };
        let judge = |parts: Vec<WitnessPart>, through: u64| judge_witness_parts(&witness, parts, Version(through), Timestamp(70));
        let invalidated = |judged: Result<crate::transact::LiveWitness>| matches!(judged, Ok(crate::transact::LiveWitness::Invalidated));
        let stable = |judged: Result<crate::transact::LiveWitness>| matches!(judged, Ok(crate::transact::LiveWitness::Stable { expiry: None }));

        assert!(stable(judge(vec![part(vec![]), part(vec![])], 8)), "no owner wrote since the cut");
        assert!(invalidated(judge(vec![part(vec![write(b"left", 7)]), part(vec![])], 8)), "a change on the first owner's place");
        assert!(invalidated(judge(vec![part(vec![]), part(vec![write(b"right", 6)])], 8)), "a change on the second owner's place");
        assert!(stable(judge(vec![part(vec![write(b"left", 9)]), part(vec![write(b"right", 9)])], 8)),
            "a part that holds frames above the cut reads what the cut reads");
        assert!(stable(judge(vec![part(vec![write(b"elsewhere", 7)]), part(vec![])], 8)), "a place outside the footprint is not read");
        assert!(invalidated(judge(vec![part(vec![write(b"left", 8)]), part(vec![write(b"right", 8)])], 8)),
            "the commits of one version across owners are one commit, at the cut itself");
        assert!(judge(vec![part(vec![])], 4).is_err(), "a witness minted above the cut is not judged by it");

        let mut stale = part(vec![]);
        stale.conflict = Some(Version(20));
        assert!(invalidated(judge(vec![part(vec![]), stale], 8)), "a stale definition on any owner invalidates, above the cut too");
        let mut routed = part(vec![]);
        routed.router = Some(Version(7));
        assert!(invalidated(judge(vec![routed], 8)));
        let mut late = part(vec![]);
        late.router = Some(Version(9));
        assert!(stable(judge(vec![late], 8)));
        let (mut soon, mut later) = (part(vec![]), part(vec![]));
        soon.expiry = Some(Timestamp(70));
        later.expiry = Some(Timestamp(90));
        assert!(invalidated(judge(vec![later, soon], 8)), "the earliest owner's expiry has passed");
        let mut pending = part(vec![]);
        pending.expiry = Some(Timestamp(90));
        assert!(matches!(judge(vec![pending], 8), Ok(crate::transact::LiveWitness::Stable { expiry: Some(Timestamp(90)) })));
    }

    #[test]
    fn a_vector_witness_detects_new_router_activation_or_taint_only_at_its_places() {
        use rtdb_index::generation::{Coverage, RouterGeneration, RouterScope};
        use {rtdb_typed::filter::ValidSelect, crate::typed::routers::generation_cells};

        let predicate = Predicate {
            table: table(), places: BTreeSet::from([b"here".to_vec()]), families: BTreeSet::new(),
            valid: ValidSelect::At(10), filter: None,
        };
        let key = SectionKey { table: table().table_ref(), identity: [2; 32], generation: 1 };
        let projected = BTreeSet::from([&key]);
        let at = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 10), system_time: Timestamp(10) };
        let staged = |place: &[u8], projection| RouterGeneration::staged(RouterScope {
            table: key.table.clone(), projection, table_generation: key.generation, place: place.to_vec(),
        }, Version(9));
        let coverage = Coverage { segments: 1, built: 1 };
        let event = |time, generation: RouterGeneration| StoredEvent {
            position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
            system_from: Timestamp(time), commit_position: 0, valid_time: rtdb_value::time::Interval::ALL,
            operation: StoredOperation::Put(generation_cells(&generation).unwrap()), recency: None,
        };
        let active = staged(b"here", key.identity).activate(Version(10), coverage).unwrap();
        let tainted = active.clone().taint(Version(14)).unwrap();
        let retired = tainted.clone().retire(Version(15)).unwrap();
        let old_or_unrelated = [
            event(10, active),
            event(11, staged(b"away", key.identity).activate(Version(11), coverage).unwrap()),
            event(12, staged(b"here", [3; 32]).activate(Version(12), coverage).unwrap()),
            event(15, retired),
        ];
        assert_eq!(first_router_change(old_or_unrelated.iter(), &projected, &predicate, at, &|_| true).unwrap(), None);
        let changes = [
            event(14, tainted),
            event(13, staged(b"here", key.identity).activate(Version(13), coverage).unwrap()),
        ];
        assert_eq!(first_router_change(changes.iter().take(1), &projected, &predicate, at, &|_| true).unwrap(), Some(Version(14)));
        assert_eq!(first_router_change(changes.iter().chain(&old_or_unrelated), &projected, &predicate, at, &|_| true).unwrap(), Some(Version(13)));
    }

    #[test]
    fn an_erase_by_unit_finds_no_version_below_an_erase_of_the_whole_entity() {
        let event = |system_from: i64, operation: StoredOperation| StoredEvent {
            position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
            system_from: rtdb_value::timestamp::Timestamp(system_from), commit_position: 0,
            valid_time: rtdb_value::time::Interval::ALL, operation, recency: None,
        };
        let put = || StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(b"a".to_vec()))]));
        // Newest first: a put after the erase is new data; the put the erase erased must never be found again, even
        // where the lineage's masks do not yet hide it.
        let events = vec![event(30, put()), event(25, StoredOperation::Delete), event(20, StoredOperation::Erase), event(10, put())];
        let found: Vec<i64> = unerased_puts(events).map(|event| event.system_from.0).collect();
        assert_eq!(found, [30]);
    }

    fn row(id: &[u8], units: &[&[u8]], expires: Option<i64>) -> typed::Row {
        typed::Row {
            id: id.to_vec(), place: b"tenant\0a".to_vec(), units: units.iter().map(|unit| unit.to_vec()).collect(),
            valid: typed::ValidTime::ALWAYS, expires, columns: BTreeMap::new(),
        }
    }

    /// Each lowered row write as `(table, key, kind)`: a put 0, a delete 1, an erase 2.
    fn written(ops: &[LoweredOp]) -> BTreeSet<(TableRef, Vec<u8>, u8)> {
        let key = |id: &EntityId| match id {
            EntityId::Binary(bytes) => bytes.clone(),
            other => panic!("a binary key: {other:?}"),
        };
        ops.iter().flat_map(|op| match op {
            LoweredOp::Row(RowEffect::Put { table, rows, .. }) => rows.iter().map(|row| (table.clone(), key(&row.id), 0)).collect::<Vec<_>>(),
            LoweredOp::CloseUnits(units) => units.iter().map(|unit| (erased_units::marker_table(), key(&erased_units::marker_id(unit)), 0)).collect(),
            LoweredOp::Row(RowEffect::Delete { table, ids, .. }) => ids.iter().map(|id| (table.clone(), key(id), 1)).collect(),
            LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => ids.iter().map(|id| (table.clone(), key(id), 2)).collect(),
            LoweredOp::EraseVersions { table, id, .. } => vec![(table.clone(), key(id), 2)],
            _ => Vec::new(),
        }).collect()
    }

    #[test]
    fn a_put_writes_its_place_change_unit_and_expiry_entries_beside_the_row() {
        let put = row(b"a", &[b"u1", b"u2"], Some(900));
        let ops = lower(&[adapter::Write::Put { table: table(), row: put.clone() }], &BTreeSet::new(), 7, Timestamp(20), &|_| false).unwrap();
        let place = put.place.clone();
        assert_eq!(written(&ops), BTreeSet::from([
            (table().table_ref(), put.key(), 0),
            (Index::Places.of(&table()), index::places_key(&place), 0),
            (Index::Changes.of(&table()), index::changes_key(&place, 7, b"a"), 0),
            (Index::Units.of(&table()), index::units_key(b"u1", &put.key()), 0),
            (Index::Units.of(&table()), index::units_key(b"u2", &put.key()), 0),
            (Index::Expires.of(&table()), index::expires_key(&place, 900, b"a"), 0),
        ]));
    }

    #[test]
    fn a_delete_records_its_change_and_an_erase_ends_the_erased_units_entries_only() {
        let key = row(b"a", &[], None).key();
        let place = b"tenant\0a".to_vec();
        let deleted = lower(&[adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit }], &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
        assert_eq!(written(&deleted), BTreeSet::from([
            (table().table_ref(), key.clone(), 1),
            (Index::Changes.of(&table()), index::changes_key(&place, 8, b"a"), 0),
        ]));
        let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
        let erase = adapter::Write::Erase {
            table: table(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        };
        let lowered = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &|_| false).unwrap();
        assert!(lowered.iter().any(|op| matches!(op, LoweredOp::EraseVersions { versions, .. }
            if *versions == [EraseMark { time: Timestamp(5), version: 0, ordinal: 2 }])), "an erase by unit names exactly its versions");
        assert!(!lowered.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::Erase { table: erased, .. }) if *erased == table().table_ref())),
            "and never erases the row whole");
        assert_eq!(written(&lowered), BTreeSet::from([
            (table().table_ref(), key.clone(), 2),
            (Index::Changes.of(&table()), index::changes_key(&place, 9, b"a"), 0),
            (Index::Units.of(&table()), index::units_key(b"u1", &key), 2),
        ]));
    }

    fn placed_table() -> TableName { TableName::new("app", "placed").unwrap() }

    fn placed_def() -> TableDef {
        TableDef {
            table: placed_table(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: true,
            place_by: Some(typed::PlaceBy::place()),
        }
    }

    fn locality(place: &[u8]) -> EntityId { EntityId::Binary(place.to_vec()) }

    #[test]
    fn a_placed_define_declares_its_placement_for_the_table_and_each_index_table_ahead_of_their_storage() {
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() };
        let ops = lower(
            &[adapter::Write::Define { def: placed_def(), lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }],
            &BTreeSet::new(), 3, Timestamp(20), &|_| false,
        ).unwrap();
        let declared: Vec<_> = ops.iter().take(5).map(|op| match op {
            LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(placed) }) => (table.clone(), placed.clone()),
            other => panic!("a placement is declared first: {:?}", std::mem::discriminant(other)),
        }).collect();
        let tables: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&placed_table())).chain([placed_table().table_ref()]).collect();
        assert_eq!(declared.iter().map(|(table, _)| table.clone()).collect::<BTreeSet<_>>(), tables);
        assert!(declared.iter().all(|(_, placed)| *placed == class), "every table declares the one placement SQL PLACE BY declares");
        let storage: Vec<_> = ops.iter().filter_map(|op| match op {
            LoweredOp::TypedStorage { table, columns } => Some((table.clone(), columns.contains_key(typed::PLACE))),
            _ => None,
        }).collect();
        assert!(storage.iter().all(|(_, has_place)| *has_place), "every index table of a placed table stores the place cell");
        assert_eq!(storage.len(), 5);
    }

    #[test]
    fn a_table_without_place_by_declares_no_placement_and_lowers_as_before() {
        let def = TableDef { place_by: None, ..placed_def() };
        let ops = lower(
            &[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false,
        ).unwrap();
        assert!(!ops.iter().any(|op| matches!(op, LoweredOp::Catalog(CatalogEffect::Declare { change: Declaration::Place(_), .. }))));
        assert!(ops.iter().all(|op| !matches!(op, LoweredOp::TypedStorage { columns, .. } if columns.len() > 1)),
            "the index tables of an unplaced table keep their one cell");
    }

    #[test]
    fn a_define_that_drops_the_placement_the_head_holds_declares_home_so_the_catalog_refuses_it() {
        let unplaced = TableDef { place_by: None, ..placed_def() };
        let ops = lower(
            &[adapter::Write::Define { def: unplaced, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }],
            &BTreeSet::new(), 3, Timestamp(20), &|table| *table == placed_table().table_ref(),
        ).unwrap();
        assert!(ops.iter().any(|op| matches!(op, LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) })
            if *table == placed_table().table_ref() && class.is_home())),
            "the declaration of Home over a placed table is refused rtdb.place/immutable by the catalog");
    }

    #[test]
    fn a_placed_table_keys_its_rows_and_entries_at_the_place_its_key_carries() {
        let table = placed_table();
        let placed = |checked: &TableRef| *checked == table.table_ref();
        let put = typed::Row {
            id: b"a".to_vec(), place: b"tenant".to_vec(), units: [b"u1".to_vec()].into(), valid: typed::ValidTime::ALWAYS,
            expires: Some(900), columns: BTreeMap::new(),
        };
        let ops = lower(&[adapter::Write::Put { table: table.clone(), row: put.clone() }], &BTreeSet::new(), 7, Timestamp(20), &placed).unwrap();
        let rows: Vec<_> = ops.iter().filter_map(|op| match op { LoweredOp::Row(RowEffect::Put { table, rows, .. }) => Some((table.clone(), &rows[0])), _ => None }).collect();
        assert_eq!(rows.len(), 5, "the row and its four index entries");
        for (written, row) in &rows {
            let has_place = matches!(row.cells.get(typed::PLACE), Some(Cell::Value(Value::Binary(place))) if place == b"tenant");
            assert!(has_place, "{written}: every row and entry carries the place cell its locality is read from");
        }
        let key = put.key();
        let deleted = lower(&[adapter::Write::Delete { table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
        let deletes: Vec<_> = deleted.iter().filter_map(|op| match op { LoweredOp::Row(RowEffect::DeletePlaced { table, rows, .. }) => Some((table.clone(), rows.clone())), _ => None }).collect();
        assert_eq!(deletes.len(), 1);
        assert_eq!(deletes[0].0, table.table_ref());
        assert_eq!(deletes[0].1, vec![PlacedEntity { id: EntityId::Binary(key.clone()), locality: locality(b"tenant") }]);
        assert!(!deleted.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::Delete { table: deleted, .. }) if *deleted == table.table_ref())),
            "a placed row is never deleted by its _id alone");
        let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
        let erase = adapter::Write::Erase {
            table: table.clone(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        };
        let erased = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &placed).unwrap();
        assert!(erased.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::ErasePlaced { table: units, rows, .. })
            if *units == Index::Units.of(&table) && rows[0].locality == locality(b"tenant"))),
            "an erased unit's entry is erased at its row's place");
        let swept = lower(&[adapter::Write::EndExpiries { table: table.clone(), key, expiries: [900].into() }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
        assert!(swept.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::DeletePlaced { table: ended, .. }) if *ended == Index::Expires.of(&table))),
            "an expiry entry is ended at its row's place");
    }

    #[test]
    fn a_table_defined_in_the_same_batch_is_placed_from_its_define_on() {
        let key = typed::Row { id: b"a".to_vec(), place: b"tenant".to_vec(), units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires: None, columns: BTreeMap::new() };
        let writes = [
            adapter::Write::Define { def: placed_def(), lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() },
            adapter::Write::Delete { table: placed_table(), key: key.key(), valid: adapter::DeleteValidTime::FromCommit },
        ];
        let ops = lower(&writes, &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
        assert!(ops.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::DeletePlaced { table, .. }) if *table == placed_table().table_ref())));
    }

    #[test]
    fn a_decision_reads_a_placed_typed_row_at_the_iid_of_the_place_its_key_carries() {
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() };
        let key = rtdb_value::place::row_key(b"tenant", b"a");
        let ReadKey::Point { iid, .. } = typed_point(&keys, &class, &placed_table().table_ref(), &key) else { panic!("a point read") };
        assert_eq!(iid.0[..4], keys.place("", &locality(b"tenant")), "the prefetch reads where the row was written");
        let unplaced = typed_point(&keys, &rtdb_value::id::PlacementClass::Home, &placed_table().table_ref(), &key);
        assert_eq!(unplaced, point(&keys, &placed_table().table_ref(), &EntityId::Binary(key)), "a table not placed is read at Home as before");
    }

    #[test]
    fn a_sweep_lowers_to_its_row_s_delete_and_change_and_ends_exactly_the_entries_it_names() {
        let key = row(b"a", &[], None).key();
        let place = b"tenant\0a".to_vec();
        let swept = [
            adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::All },
            adapter::Write::EndExpiries { table: table(), key: key.clone(), expiries: [110, 300].into() },
        ];
        let lowered = lower(&swept, &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
        assert_eq!(written(&lowered), BTreeSet::from([
            (table().table_ref(), key.clone(), 1),
            (Index::Changes.of(&table()), index::changes_key(&place, 8, b"a"), 0),
            (Index::Expires.of(&table()), index::expires_key(&place, 110, b"a"), 1),
            (Index::Expires.of(&table()), index::expires_key(&place, 300, b"a"), 1),
        ]));
        assert_eq!(index::split_expires_key(&index::expires_key(&place, -7, b"a")), Some((place.clone(), -7, &b"a"[..])));
        for op in lowered {
            if let LoweredOp::Row(RowEffect::Delete { valid, .. }) = op {
                assert!(matches!(valid, Some(ValidTime::Literal(interval)) if interval == rtdb_value::time::Interval::ALL));
            }
        }
    }

    #[test]
    fn a_guard_reads_only_its_places_and_never_a_whole_table() {
        let predicate = Predicate {
            table: table(), places: [b"solo".to_vec()].into(), families: [b"tenant".to_vec()].into(),
            valid: rtdb_typed::filter::ValidSelect::All, filter: None,
        };
        let submit = adapter::Submit {
            database_id: [0; 32], retry_key: vec![1; 16], ops: Vec::new(), alternative: None, within: None,
            guards: vec![adapter::Guard::Absent { predicate: predicate.clone() }, adapter::Guard::Unchanged { predicate, since: 3 }],
        };
        let mut keys = BTreeSet::new();
        let request = GuardedWrite::adapter([1; 32], submit);
        read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
            request.adapter.as_ref().unwrap(), &mut keys);
        let seek = |table: TableRef, (lo, hi): KeyRange| ReadKey::Seek { table, lo, hi };
        assert!(keys.contains(&seek(table().table_ref(), index::place_rows(b"solo"))));
        assert!(keys.contains(&seek(Index::Places.of(&table()), index::family_entries(b"tenant"))));
        assert!(keys.contains(&seek(Index::Changes.of(&table()), index::changed_after(b"solo", 3))));
        assert!(keys.contains(&seek(Index::Changes.of(&table()), index::family_entries(b"tenant"))));
        let guarded: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
        assert!(!keys.iter().any(|key| matches!(key, ReadKey::Range { table, .. } if guarded.contains(table))),
            "no read scans the guarded table or its indexes");
    }

    fn every_place(filter: Option<rtdb_typed::filter::Filter>) -> Predicate {
        Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: rtdb_typed::filter::ValidSelect::All, filter,
        }
    }

    fn guarded(guards: Vec<adapter::Guard>) -> BTreeSet<ReadKey> {
        let submit = adapter::Submit { database_id: [0; 32], retry_key: vec![1; 16], ops: Vec::new(), alternative: None, within: None, guards };
        let mut keys = BTreeSet::new();
        let request = GuardedWrite::adapter([1; 32], submit);
        read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
            request.adapter.as_ref().unwrap(), &mut keys);
        keys
    }

    #[test]
    fn a_staged_guard_prefetches_only_the_change_suffix_and_keeps_its_original_basis() {
        use crate::publication::{self, Part};
        use rtdb_fold_persisted::history::StagedUnchangedPrefix;

        let predicate = Predicate {
            table: table(), places: [b"solo".to_vec()].into(), families: BTreeSet::new(),
            valid: rtdb_typed::filter::ValidSelect::All, filter: None,
        };
        let part = Part::new(vec![adapter::Guard::Unchanged { predicate: predicate.clone(), since: 3 }], vec![], None).unwrap();
        let submit = publication::join(LogId::from_bytes([1; 32]), vec![1; 16], None, [&part]).unwrap();
        let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: [0].into(), absent_guards: Default::default() };
        let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionVisibility::unrestricted())
            .reuse_staged_guards([(&part, &prefix)]).unwrap();
        let mut keys = BTreeSet::new();
        read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
            request.adapter.as_ref().unwrap(), &mut keys);
        assert!(keys.contains(&ReadKey::BatchTime { pos: 3 }));
        assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
        assert!(change_keys(&predicate, 3).iter().all(|key| !keys.contains(key)));
    }

    #[test]
    fn a_staged_absence_prefetches_changes_instead_of_rescanning_its_places() {
        use crate::publication::{self, Part};
        use rtdb_fold_persisted::history::StagedUnchangedPrefix;

        let predicate = Predicate {
            table: table(), places: [b"solo".to_vec()].into(), families: BTreeSet::new(),
            valid: rtdb_typed::filter::ValidSelect::All, filter: None,
        };
        let part = Part::new(vec![adapter::Guard::Absent { predicate: predicate.clone() }], vec![], None).unwrap();
        let submit = publication::join(LogId::from_bytes([1; 32]), vec![1; 16], None, [&part]).unwrap();
        let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: Default::default(), absent_guards: [0].into() };
        let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionVisibility::unrestricted())
            .reuse_staged_guards([(&part, &prefix)]).unwrap();
        let mut keys = BTreeSet::new();
        read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
            request.adapter.as_ref().unwrap(), &mut keys);
        assert!(keys.contains(&ReadKey::BatchTime { pos: 7 }));
        assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
        assert!(sought_keys(&predicate).iter().all(|key| !keys.contains(key)));
    }

    #[test]
    fn an_every_place_guard_seeks_the_whole_table_and_its_whole_change_index_once() {
        let predicate = every_place(None);
        let keys = guarded(vec![adapter::Guard::Absent { predicate: predicate.clone() }, adapter::Guard::Unchanged { predicate, since: 3 }]);
        let seek = |table: TableRef| ReadKey::Seek { table, lo: Vec::new(), hi: Vec::new() };
        assert!(keys.contains(&seek(table().table_ref())));
        assert!(keys.contains(&seek(Index::Changes.of(&table()))));
        assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } if *sought == Index::Places.of(&table()))),
            "every place reads no family's members");
    }

    #[test]
    fn a_guard_requiring_a_unit_seeks_that_unit_s_entries_instead_of_its_places() {
        use rtdb_typed::filter::{Column, Filter};
        let unit = Filter::Contains { column: Column::Units, value: typed::Value::Binary(b"subject".to_vec()) };
        for predicate in [every_place(Some(unit.clone())), Predicate { places: [b"solo".to_vec()].into(), ..every_place(Some(Filter::And(vec![unit.clone()]))) }] {
            let keys = guarded(vec![adapter::Guard::Absent { predicate }]);
            let (lo, hi) = index::unit_entries(b"subject");
            assert!(keys.contains(&ReadKey::Seek { table: Index::Units.of(&table()), lo, hi }));
            assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } if *sought == table().table_ref())),
                "no row range of the table is sought");
        }
    }

    #[test]
    fn an_evolving_definition_records_the_position_of_the_define_that_added_each_column() {
        let column = |name: &str| typed::ColumnDef { name: name.to_owned(), ty: typed::ColumnType::Int64, nullable: true, backfill: Some(typed::Value::Int64(0)) };
        let def = TableDef { table: table(), columns: vec![column("a"), column("b")], indexes: Vec::new(), valid_time: false, expires: false, place_by: None };
        let lineage = adapter::Lineage::Evolves { added: BTreeMap::from([("a".to_owned(), 2)]), adds: BTreeSet::from(["b".to_owned()]), staged: Vec::new() };
        let registry = cells::definitions();
        let stored = lower(&[adapter::Write::Define { def: def.clone(), lineage, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 4, Timestamp(20), &|_| false).unwrap().into_iter().find_map(|op| match op {
            LoweredOp::Row(RowEffect::Put { table, rows, .. }) if table == registry => Some(rows[0].cells.iter().map(|(name, cell)| match cell {
                Cell::Value(value) => (name.clone(), value.clone()),
                _ => panic!("a definition is a plain value"),
            }).collect::<StructFields<Value>>()),
            _ => None,
        }).unwrap();
        assert_eq!(cells::decode_definition(&stored).unwrap(), Defined { def, added: BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 4)]), staged: Vec::new(), uncovered_fields: Default::default() });
    }

    #[test]
    fn a_typed_visibility_declaration_lowers_to_the_native_catalog_effect() {
        let visibility = Visibility { column: typed::PLACE.into() };
        let def = TableDef {
            table: table(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false,
            place_by: None,
        };
        let writes = [adapter::Write::Define {
            def, lineage: adapter::Lineage::Fresh, visibility: Some(visibility.clone()), uncovered_fields: Default::default(),
        }];
        let lowered = lower(&writes, &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
        assert!(matches!(&lowered[1], LoweredOp::Catalog(CatalogEffect::Declare {
            table: written, change: Declaration::Visibility(declared),
        }) if *written == table().table_ref() && declared == &visibility));
    }

    #[test]
    fn a_definition_with_an_ordered_index_declares_no_table_for_it_and_writes_no_entry() {
        let def = TableDef {
            table: table(),
            columns: vec![typed::ColumnDef { name: "part".to_owned(), ty: typed::ColumnType::Binary, nullable: false, backfill: None }],
            indexes: vec![typed::IndexDef { name: "by_part".to_owned(), kind: typed::IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_time: false,
            expires: false,
            place_by: None,
        };
        let fixed: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
        let fresh = lower(&[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
        for op in &fresh {
            if let LoweredOp::TypedStorage { table, .. } = op {
                assert!(fixed.contains(table), "{table} is declared beside the typed table");
            }
        }
        assert!(written(&fresh).iter().all(|(table, _, _)| *table == cells::definitions()), "a definition writes its registry row alone");
    }
}
