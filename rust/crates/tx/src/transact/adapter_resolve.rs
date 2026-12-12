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
    meta: &rtdb_fold_persisted::history::DbHead, keys: &mut BTreeSet<ReadKey>,
) {
    let submit = &request.submit;
    let typed_point = |table: &TableRef, key: &[u8]| {
        let placement = class(table);
        if meta.index().tenancy_namespace(table, meta.head().basis).is_some()
            && let Ok((iid, _)) = crate::typed::placer::sliced_address(lineage_keys, &placement, table, key)
        {
            return ReadKey::Point { table: table.clone(), iid };
        }
        typed_point(lineage_keys, &placement, table, key)
    };
    keys.insert(whole_table(&cells::definitions()));
    for (table, key) in submit.rows() {
        keys.insert(typed_point(&table.table_ref(), &key));
    }
    for unit in submit.put_units() {
        keys.insert(point(lineage_keys, &erased_units::marker_table(), &erased_units::marker_id(&unit)));
    }
    // Every parent of a table a definition names, at the owners of the bound place (R59 and R87 §2.7.1).
    for table in rtdb_typed::bound::defined_tables(submit) {
        keys.insert(range(&rtdb_typed::bound::bounds_table().table.table_ref(), rtdb_typed::bound::parents_range(&table)));
    }
    for (table, key) in submit.removable() {
        keys.extend(deadline_ranges(&table.table_ref(), key.as_deref()).into_iter().map(|range| ReadKey::Seek {
            table: rtdb_fold_persisted::row_deadlines::row_deadlines_table(), lo: range.0, hi: range.1,
        }));
    }
    for guard in submit.selection_guards() {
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
            adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } | adapter::Guard::Global { .. } => {}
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
    global_through: Version,
    observed_arm: Option<adapter::Branch>,
    family_erasures: std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    head: Head,
    key: Vec<u8>,
    publication_manifest: Option<[u8; 32]>,
    receipt: Option<RetainedReceipt>,
    escrow_retry_floor: Option<i64>,
    definitions: BTreeMap<TableName, Defined>,
    reaction_keys: BTreeMap<TableName, Vec<rtdb_typed::changes::DeclaredReactionKey>>,
    label_columns: BTreeMap<TableName, String>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    bindings: BTreeMap<(rtdb_typed::erase::binding::BindingRef, adapter::Key), rtdb_typed::erase::binding::BindingEvidence>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    unique_counts: BTreeMap<UniqueRead, u64>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
    witnesses: BTreeMap<Vec<u8>, WitnessCheck>,
    answers: BTreeMap<(Vec<u8>, [u8; 32]), WitnessCheck>,
    unit_versions: Vec<UnitVersion>,
    hold_family: Option<std::sync::Arc<[adapter::FamilyHoldVersion]>>,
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
            global_through: head.cut.through, observed_arm: None,
            family_erasures: view.head.snapshot().lineage_erasures().clone(),
            head, key, publication_manifest: request.publication_manifest, receipt,
            escrow_retry_floor: view.meta().witnessed_lo().map(|lo| {
                lo.0.saturating_sub(i64::try_from(retention.as_micros()).unwrap_or(i64::MAX))
            }),
            definitions: BTreeMap::new(), reaction_keys: BTreeMap::new(), label_columns: BTreeMap::new(), rows: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            bindings: BTreeMap::new(),
            unique_counts: BTreeMap::new(), sought: BTreeMap::new(),
            changes: BTreeMap::new(), indexed_guards: BTreeMap::new(), witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), erased: BTreeMap::new(),
            hold_family: request.hold_family.clone(),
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
        if let Some(keys) = view.reads.reaction_keys() {
            predecessor.reaction_keys = keys.bind(|table| predecessor.definitions.get(table).map(|defined| &defined.def))?;
        }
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
        predecessor.read_guards(request, submit.selection_guards(), assigned, answer_replays, submit.rows())?;
        if let (Some(at), Some(rtdb_typed::escrow::Order::Release { table, place, id, .. })) = (assigned, submit.external_escrow()) {
            let key = rtdb_value::place::row_key(place, id);
            if predecessor.rows.get(&(table.clone(), key.clone())).is_some_and(|rows| rows.iter().any(|row| row.valid.contains(at.0))) {
                let table_ref = table.table_ref();
                let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
                let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
                let event = events.iter().find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
                    .filter(|event| matches!(event.operation, StoredOperation::Put(_))).ok_or_else(invalid_record)?;
                predecessor.expiry_versions.insert((table.clone(), key), expiry_event_version(event));
            }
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
            predecessor.unit_versions = erasure::unit_versions(view, &predecessor.definitions, &submit.erased_units())?;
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
        let held_generations = predecessor.unit_versions.iter()
            .chain(predecessor.hold_family.iter().flat_map(|versions| versions.iter().map(|version| &version.source)))
            .filter(|version| !version.table.is_legal_hold())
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

    fn read_guards<'guard>(
        &mut self, request: &super::AdapterSubmission, guards: impl IntoIterator<Item = &'guard adapter::Guard>,
        assigned: Option<Timestamp>, answer_replays: Option<&super::answer_replay::AnswerReplays>,
        mut ids: BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        let view = self.view;
        for guard in guards {
            if let adapter::Guard::Answer { sealed, recipe } = guard {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if self.answers.contains_key(&key) { continue; }
                let result = match (assigned, request.answers.get(&key)) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them
                    // (SHARD-v2 R38): the witness's verdict is theirs, and an answer a changed witness flags is re-evaluated
                    // exactly over every owner's rows and signed kept-count partials.
                    (Some(time), Some(Ok(answer))) => answer_changed(
                        view, &self.definitions, answer, request.visibility.read_scope(), time,
                        request.owner_judgments.get(sealed).copied(), request.owner_kept.as_ref().map(|kept| kept.0.as_ref()),
                        answer_replays.map(|replays| (replays, &key)),
                    )?,
                    (Some(_), Some(Err(error))) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                self.answers.insert(key, result);
                continue;
            }
            if let adapter::Guard::Witnessed { sealed } = guard {
                if self.witnesses.contains_key(sealed) { continue; }
                let result = match request.witnesses.get(sealed) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them (SHARD-v2 R43).
                    Some(Ok(_)) if request.owner_judgments.contains_key(sealed) => match request.owner_judgments[sealed] {
                        super::OwnerJudgment::Invalid => WitnessCheck::Invalid,
                        super::OwnerJudgment::Checked { first, expiry } => WitnessCheck::Checked { first, expiry },
                    },
                    Some(Ok(witness)) => witnessed_changes(view, &self.definitions, witness, request.visibility.read_scope(), false)?,
                    Some(Err(error)) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                self.witnesses.insert(sealed.clone(), result);
                continue;
            }
            let Some(predicate) = guard.predicate() else { continue; };
            let Some(def) = self.definitions.get(&predicate.table) else { continue };
            let predicate = if let Some((predicate, since)) = guard.indexed_basis() {
                if assigned.is_none() || predicate.check_read(&def.def).is_err() { continue; }
                let key = (predicate.clone(), since);
                if let std::collections::btree_map::Entry::Vacant(slot) = self.indexed_guards.entry(key.clone()) {
                    slot.insert(indexed_guard_selection(
                        view, &self.definitions, predicate, since, request.visibility.read_scope(),
                        request.owner_indexed_guards.get(&key),
                    )?);
                }
                let Some(data) = self.indexed_guards[&key].as_ref().ok().and_then(|selection| selection.data.as_ref()) else { continue; };
                data
            } else { predicate };
            match guard {
                adapter::Guard::Absent { .. } => match predicate.pinned_keys() {
                    Some(pinned) => ids.extend(pinned.into_iter().map(|key| (predicate.table.clone(), key))),
                    None => if !self.sought.contains_key(predicate) {
                        let rows = match staged_absence_rows(view, def, predicate, request.staged_absent.get(predicate))? {
                            Some(rows) => rows,
                            None => sought_rows(view, def, predicate)?,
                        };
                        self.sought.insert(predicate.clone(), rows);
                    },
                },
                adapter::Guard::Unchanged { since, .. } => {
                    let since = Version(*since);
                    if !self.changes.contains_key(&(predicate.clone(), since)) {
                        let prefix = request.staged_unchanged.get(&(predicate.clone(), since.0));
                        let changes = if since > self.head.cut.through { Err(ChangeError::Unavailable) }
                            else { staged_place_changes(view, def, predicate, since, prefix)? };
                        self.changes.insert((predicate.clone(), since), changes);
                    }
                }
                adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } | adapter::Guard::Global { .. } => unreachable!("sealed guards handled above"),
            }
        }
        for (table, id) in ids {
            if self.rows.contains_key(&(table.clone(), id.clone())) { continue; }
            let Some(def) = self.definitions.get(&table) else { continue };
            let rows = entity_rows(view, def, &id)?;
            if let Some(time) = assigned
                && rtdb_typed::index_projection::expiry_fold_projections(def, time.0).next().is_some()
                && rows.iter().any(|row| row.valid.contains(time.0) && !row.live_at(time.0))
            {
                let event = expired_event(view, &table.table_ref(), &id, time)?.ok_or_else(invalid_record)?;
                self.expiry_versions.insert((table.clone(), id.clone()), event.version);
            }
            self.rows.insert((table, id), rows);
        }
        Ok(())
    }

    fn now(&self) -> i64 { self.head.time.map_or(i64::MIN, |time| time.0) }

    fn steady_binding(
        &self, point: rtdb_typed::erase::binding::BindingPoint, carrier: rtdb_value::cell::Cell,
        proposed: rtdb_typed::erase::binding::BoundUnit, before: u64,
        coordinator: rtdb_format::log_record::shard::ShardId,
    ) -> Result<bool> {
        let placement = self.view.meta().shard_placement();
        if self.view.head.snapshot().lineage_erasures().closes(&proposed.anchor().digest().0) {
            return Ok(false);
        }
        let premise = if placement.owner_at(carrier, before)?.shard == coordinator {
            placement.unit_scopes().binding_at(&point, carrier.place())
        } else {
            self.view.reads.binding_premise(point, carrier)?
        };
        Ok(premise == Some(proposed))
    }

    /// Collect every missing W role of this selected arm in one replan, including composite carriers.
    fn binding_roles(
        &self, ops: &[adapter::Mutation], visibility: &DecisionVisibility,
        locator: &crate::typed::placer::Locator, before: u64,
        coordinator: rtdb_format::log_record::shard::ShardId,
    ) -> Result<BTreeSet<rtdb_format::log_record::shard::ShardId>> {
        use rtdb_typed::erase::binding;
        use rtdb_value::cell::Cell;

        let placement = self.view.meta().shard_placement();
        let table = binding::table().table_ref();
        let mut roles = BTreeSet::new();
        for op in ops {
            let adapter::Mutation::PutBound { table: target, row, bindings } = op else { continue; };
            let carrier = locator.cell(&target.table_ref(), &rtdb_value::place::row_key(&row.place, &row.id));
            for binding in bindings.iter().filter(|binding| visibility.admits_write_label(&binding.place)) {
                let Cell::At(cell) = locator.cell(&table, &binding.key()) else { continue; };
                let point = binding.point(cell);
                let unit = binding.intent.unit();
                if unit.anchor().cell_number() == cell && !self.steady_binding(point, carrier, unit, before, coordinator)? {
                    roles.insert(placement.owner_at(carrier, before)?.shard);
                    roles.insert(placement.owner_at(Cell::At(cell), before)?.shard);
                    roles.insert(placement.unit_anchor_owner_at(unit.anchor(), before)?.shard);
                }
            }
        }
        Ok(roles)
    }

    fn read_unit_binding(
        &mut self, binding: &rtdb_typed::erase::binding::BindingRef, carrier: &adapter::Key,
        locator: &crate::typed::placer::Locator, position: u64, time: Timestamp,
        deciding_owner: Option<rtdb_format::log_record::shard::ShardId>, xact: Option<crate::decide::BindingXact<'_>>,
        selected: &[adapter::Mutation], visibility: &DecisionVisibility,
    ) -> Result<()> {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_typed::erase::binding::{self, BindingEvidence, BindingState};
        use rtdb_value::cell::Cell;

        let table = binding::table();
        let table_ref = table.table_ref();
        let key = binding.key();
        let Cell::At(cell) = locator.cell(&table_ref, &key) else { return Err(invalid_record()); };
        let placement = self.view.meta().shard_placement();
        let point = binding.point(cell);
        let proposed = binding.intent.unit();
        let carrier_cell = locator.cell(&carrier.table, &carrier.bytes);
        let before = position.saturating_sub(1);
        let coordinator = xact.map(|xact| xact.coordinator).or(deciding_owner).unwrap_or(ShardId::HOME);
        if proposed.anchor().cell_number() != cell {
            // The common judge checks the complete proposal before it can create or use this point.
            self.bindings.insert((binding.clone(), carrier.clone()), BindingEvidence::Vacant { point });
            return Ok(());
        }
        if placement.registers_units() && self.view.meta().table(&carrier.table).is_some()
            && self.steady_binding(point, carrier_cell, proposed, before, coordinator)?
        {
            let evidence = if placement.unit_anchor_owner_at(proposed.anchor(), before)?.shard == coordinator {
                match binding_unit_state(self.view, proposed)? {
                    BindingUnitStatus::Open => BindingEvidence::Live { point, unit: proposed },
                    BindingUnitStatus::Freezing => BindingEvidence::Freezing,
                    BindingUnitStatus::Closed => BindingEvidence::Closed,
                }
            } else {
                BindingEvidence::Live { point, unit: proposed }
            };
            if matches!(evidence, BindingEvidence::Live { .. }) { self.erased.insert(proposed.bytes(), false); }
            self.bindings.insert((binding.clone(), carrier.clone()), evidence);
            return Ok(());
        }

        let owner = placement.owner_at(Cell::At(cell), before)?.shard;
        let anchor = placement.unit_anchor_owner_at(proposed.anchor(), before)?.shard;
        let carrier_owner = placement.owner_at(carrier_cell, before)?.shard;
        if [owner, anchor, carrier_owner].into_iter().any(|shard| {
            shard != coordinator && xact.is_none_or(|xact| !xact.participants.contains(&shard))
        }) {
            let roles = self.binding_roles(selected, visibility, locator, before, coordinator)?;
            let roles: Vec<_> = roles.into_iter().map(|shard| shard.0).collect();
            return Err(Anomaly::from_code(crate::errors::BINDING_PARTICIPANTS, "An ordered binding needs a fresh participant grant")
                .with_context("participants", roles.into()));
        }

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
        if matches!(evidence, BindingEvidence::Live { .. } | BindingEvidence::Vacant { .. }) {
            self.erased.insert(proposed.bytes(), false);
        }
        let rows = if state == BindingState::Vacant { Vec::new() } else { rows };
        self.rows.insert((table, key), rows);
        self.bindings.insert((binding.clone(), carrier.clone()), evidence);
        Ok(())
    }

    /// Reads the bound rows the judge asked for ([`Refusal::BoundUnread`]) at the same view, every one in this round, so the next
    /// judgement runs over them. `false` where it read nothing new: a row that lies at another shard and that this view cannot reach.
    fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>, folding: bool) -> Result<bool> {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_typed::bound;

        let fresh: Vec<(TableName, Vec<u8>)> = keys.into_iter().filter(|key| !self.rows.contains_key(key)).collect();
        if fresh.is_empty() {
            return Ok(false);
        }
        let read = all_read(fresh.into_iter().map(|(table, key)| {
            let defined = self.definitions.get(&table).ok_or_else(invalid_record)?;
            if !folding && table == bound::bounds_table().table {
                let cell = crate::typed::placer::declared_cell(view.head, &table.table_ref(), &key);
                if view.head.catalog().pending_merges().values().any(|moved| moved.holds(cell)) {
                    return Err(Anomaly::from_code(crate::errors::MERGE_FOLDING, "The bound parent is still being adopted by home"));
                }
            }
            let rows = entity_rows(view, defined, &key)?;
            if !folding && table == bound::bounds_table().table
                && rows.iter().filter_map(bound::read_parent).any(|parent| {
                    parent.owners().filter_map(|owner| u32::try_from(owner).ok()).any(|owner| {
                        crate::typed::bound_places::folding_owner(view.meta().shard_placement(), ShardId(owner))
                    })
                })
            {
                return Err(Anomaly::from_code(crate::errors::MERGE_FOLDING, "The bound still lists a merging giver's escrow block"));
            }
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
    ) -> Result<super::Lookup<()>> {
        super::receipts::lookup_view(reads, self.head(), |view| {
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
    let local = placement.registers_units() && !placement.has_placed_owners();
    units.binding_proposals.iter().copied().filter(move |_| local)
}

impl Predecessor for ViewPredecessor<'_, '_> {
    fn arm_observations_loaded(&self, branch: adapter::Branch) -> bool { self.observed_arm == Some(branch) }

    fn unit_binding(&self, binding: &rtdb_typed::erase::binding::BindingRef, carrier: &adapter::Key)
        -> std::result::Result<rtdb_typed::erase::binding::BindingEvidence, Refusal>
    {
        let key = (binding.clone(), carrier.clone());
        self.bindings.get(&key).copied().ok_or(Refusal::BindingUnread { binding: key.0, carrier: key.1, branch: adapter::Branch::Primary })
    }

    fn global_generation(&self, record: &rtdb_typed::submit::GlobalRef) -> Option<Version> {
        self.view.meta().global_generation_at(record, self.global_through)
    }


    fn escrow_incarnation(&self) -> Option<[u8; 32]> {
        let mut bytes = [0; 32];
        bytes[..24].copy_from_slice(&self.view.meta().fence_incarnation().bytes());
        Some(bytes)
    }

    fn escrow_retry_floor(&self) -> Option<i64> { self.escrow_retry_floor }

    fn admits_escrow_due(&self) -> bool { !self.view.meta().shard_placement().is_absent() }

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

    fn declared_reaction_keys(&self, table: &TableName) -> &[rtdb_typed::changes::DeclaredReactionKey] {
        self.reaction_keys.get(table).map_or(&[], Vec::as_slice)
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

    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> std::result::Result<Vec<adapter::FamilyHoldVersion>, Refusal> {
        let versions = self.hold_family.as_deref().ok_or(Refusal::EvidenceUnavailable)?;
        let issuer = self.view.cut.basis.database_id();
        let local: BTreeMap<_, _> = self.unit_versions.iter().map(|version| {
            ((version.table.clone(), version.row.key(), version.version), &version.row)
        }).collect();
        let mut seen = BTreeMap::new();
        let mut selected = Vec::new();
        for version in versions.iter().filter(|version| !version.source.row.units.is_disjoint(units)) {
            let key = (version.source.table.clone(), version.source.row.key(), version.source.version);
            let image = (&version.source.row, version.label_column.as_deref());
            if version.database.0 == issuer && let Some(local) = local.get(&key) {
                if (*local, self.label_column(&version.source.table)) != image {
                    return Err(Refusal::EvidenceUnavailable);
                }
                continue;
            }
            if let Some(prior) = seen.insert((version.database.0, key), image) {
                if prior != image { return Err(Refusal::EvidenceUnavailable); }
            } else {
                selected.push(version.clone());
            }
        }
        Ok(selected)
    }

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

pub(super) mod erasure;
mod witness;
pub use witness::{Owns, OwnsTablePlace, WitnessPart, indexed_guard_part, witness_part, witness_part_for_tables, judge_unchanged_witness_parts, judge_witness_parts, live_witness};
use witness::{WitnessCheck, witnessed_changes, indexed_guard_selection, answer_changed, ledger_erase_after, inherited_erase_since, first_router_change};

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
pub(super) fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, Defined>> {
    definitions_at(view, view.cut)
}

fn definitions_at(view: &View<'_>, cut: Cut) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let mut definitions: BTreeMap<TableName, Defined> = [typed::legal_hold_definition(), rtdb_typed::bound::bounds_table(), rtdb_typed::bound::bound_blocks_table()]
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

fn unit_binding_state(view: &View<'_>, rows: &[typed::Row], time: Timestamp, point: Option<rtdb_typed::erase::binding::BindingPoint>)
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

enum BindingUnitStatus { Open, Freezing, Closed }

fn binding_unit_state(view: &View<'_>, unit: rtdb_typed::erase::binding::BoundUnit) -> Result<BindingUnitStatus> {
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

pub(super) fn require_vacant_unit_binding(view: &View<'_>, id: &EntityId, time: Timestamp) -> Result<()> {
    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
    use rtdb_typed::erase::binding::BindingState;
    let def = Defined::fresh(rtdb_typed::erase::binding::definition());
    match unit_binding_state(view, &entity_rows(view, &def, key)?, time, None)? {
        BindingState::Vacant => Ok(()),
        BindingState::Freezing | BindingState::Closed | BindingState::Live(_) => Err(crate::errors::binding_replan()),
    }
}

/// A create share checks the binding owner's own row again before it folds, including on X6 resend.
pub(super) fn check_binding_copy(view: &View<'_>, effects: &[Effect], time: Timestamp) -> Result<()> {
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

fn check_binding_copy_vacancy(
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

fn expired_put(key: &[u8], event: &StoredEvent, at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let Some(deadline) = cells::expiry(stored)?.filter(|expiry| *expiry <= at.0) else { return Ok(None); };
    let version = expiry_event_version(event);
    Ok(Some(ExpiredEvent { key: key.to_vec(), version, deadline, group: None }))
}

fn expiry_event_version(event: &StoredEvent) -> rtdb_index::projection::VersionId {
    rtdb_index::projection::VersionId {
        iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
    }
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

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
pub(super) fn answer(key: &[u8], cut: Cut, evidence: Evidence) -> Receipt {
    let outcome = match &evidence {
        Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) =>
            Outcome::Refused { error: index_building() },
        _ => Outcome::Then,
    };
    Receipt {
        key: key.to_vec(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, xact_opening: None, cancelled_deadlines: Vec::new(), not_after: None,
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
    pub(super) binding_xact: Option<crate::decide::BindingXact<'a>>,
    pub(super) answer_replays: Option<&'a super::answer_replay::AnswerReplays>,
    pub(super) committed_fence_head: Option<&'a rtdb_fold_persisted::history::DbHead>,
    pub(super) scoped_attempt: Option<rtdb_fold_persisted::history::FreezeAttempt>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned; everything else answers at the head.
pub(super) fn resolve_adapter(view: &View<'_>, input: AdapterResolve<'_>) -> Result<Decision> {
    let AdapterResolve { request, principal, submit, stored, position, time, commit_ts, now, canonical_request, receipt_retention, typed_places, single_shard, binding_xact, answer_replays, committed_fence_head, scoped_attempt } = input;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let fence_gate = super::FenceGate::for_predecessor(view.meta(), adapter.fence_gate);
    if let Err(refusal) = fence_gate.require_incarnation(adapter.fences.expected_incarnation) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    if let Some(fence) = fence_gate.unready(view.meta(), &adapter.fences.claims) {
        let refusal = Refusal::Fence(rtdb_typed::fence::FenceRefusal::FencesUnenrolled { fence });
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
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
    if submit.sets_global() && *visibility.read_scope() != rtdb_value::labels::ReaderScope::Unrestricted {
        return Err(Anomaly::from_code(crate::errors::GLOBAL_WRITE_SCOPE, "Setting a named global requires unrestricted database authority"));
    }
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
    predecessor.global_through = Version(position.saturating_sub(1));
    let binding_locator = crate::typed::placer::Locator::new(view.head, typed_places);
    let fingerprint = |submit: &adapter::Submit| crate::adapter::submission_fingerprint(submit, adapter.publication_manifest, adapter.publication_intent)
        .map(|digest| crate::adapter::bind_fence_fingerprint(digest, &adapter.fences));
    // A batch whose bounds need rows the judge has not read re-plans at the same view (SHARD-v2 R59): the block, then the parent,
    // then every other block for a reclaim at one cut, each judged over the whole batch again, so a commit-time refusal is the
    // serial one. A row this view cannot reach lies at another shard, whose writer the decision must take part in.
    let folding = *principal == rtdb_typed::submit::SYSTEM_PRINCIPAL
        && matches!(submit.system_move(), Some(rtdb_typed::submit::SystemOrigin::Fold { .. }));
    let resolved = loop {
        match SubmitJudge::judge_at_with_fences(&predecessor, visibility, *principal, submit, now, fingerprint, assign,
            Some(Version(position)), adapter.work.as_ref(), || fence_gate.judge(view.meta(), &adapter.fences.claims)) {
            Err(Refusal::ArmObservationsUnread(branch)) => {
                if let Some(replays) = answer_replays { replays.require_arm(branch)?; }
                predecessor.read_guards(adapter, submit.arm_observations(branch), assigned, answer_replays, BTreeSet::new())?;
                predecessor.observed_arm = Some(branch);
            }
            Err(Refusal::BindingUnread { binding, carrier, branch }) =>
                predecessor.read_unit_binding(&binding, &carrier, &binding_locator, position, assigned.ok_or_else(invalid_record)?,
                    single_shard, binding_xact, submit.selected_ops(branch).ok_or_else(invalid_record)?, visibility)?,
            Err(Refusal::BoundUnread { keys }) => {
                if !predecessor.read_bound_rows(view, keys, folding)? {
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
        Err(Refusal::BindingParked) => return Err(crate::errors::binding_replan()),
        Err(Refusal::ProtectedRowUnreadable) => return Err(rtdb_value::labels::ProtectedRowUnreadable.into()),
        Err(refusal) => {
            let reservation_guard = match &refusal {
                Refusal::AssertFailed { guard } => submit.all_guards().nth(*guard).cloned(),
                _ => None,
            };
            let receipt = answer(&request.key, view.cut, Evidence::Unrecorded(refusal));
            return Ok(Decision::Answer(Receipt { reservation_guard, ..receipt }));
        }
    };
    let mut batch = match resolution {
        Resolution::Replay(_) => {
            let stored = stored.ok_or_else(|| Anomaly::from_code(crate::errors::REPLAY, "A replayed submission has no stored receipt"))?;
            return Ok(Decision::Answer(replay(&stored.receipt)));
        }
        Resolution::Validated { head, branch } if adapter.publication_settlement.is_none() && adapter.owner_settlements.is_none() => {
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Validated { head, branch, fences: None })));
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
    let fence_edits = if let BatchOutcome::Writes { branch, .. } = batch.outcome() {
        let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        let operations = super::fences::selected_fence_operations(selected);
        let namespace = rtdb_typed::fence::FenceNamespace::of_principal(*principal);
        let incarnation = view.meta().fence_incarnation();
        super::fences::prepare_fence_edits(view.meta(), namespace, incarnation, operations,
            adapter.fence_admission.as_ref(), Version(position))?
    } else {
        None
    };
    let fence_edits = if let Some((edits, folded)) = fence_edits {
        if !folded.changed && submit.fence_only() && adapter.fences.claims.is_empty()
            && adapter.publication_manifest.is_none()
        {
            let (committed, states) = super::fences::committed_fence_noop(&edits, committed_fence_head, Version(position))?;
            let head = Head {
                cut: LogCut { log: LogId::of(committed.basis.database), through: committed.basis.version() },
                time: Some(committed.system_time),
            };
            return Ok(Decision::Answer(answer(&request.key, committed, Evidence::Validated {
                head, branch: adapter::Branch::Primary, fences: Some(states),
            })));
        }
        batch.set_fences(folded.states);
        Some(edits)
    } else {
        None
    };
    let frame = batch.encode()?;
    let evidence = SubmitFrame::decode(&frame)?.evidence(adapter::batch_digest(&frame));
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, Decided { metadata, effects }) = match batch.outcome() {
        BatchOutcome::Writes { branch, writes, bindings, .. } => {
            let mut then = Candidate::new(view, cut, None)?;
            then.use_binding_verdicts(bindings);
            let closed = closed_units(submit, *branch)?;
            then.execute_adapter(&lower(writes, &closed, position, cut.system_time, &placed)?, &request.key, scoped_attempt)
                .map_err(|error| {
                    let resolved = error.erased_unit().is_some_and(|unit| {
                        bindings.iter().any(|verdict| verdict.decision.unit().bytes() == unit)
                    });
                    match (resolved, binding_xact.is_some() || single_shard.is_some()) {
                        (true, true) => {
                            let digest = rtdb_value::unit_digest::UnitDigest::of(error.erased_unit().expect("checked above"));
                            crate::errors::binding_closure(&digest.0)
                        }
                        (true, false) => crate::errors::binding_replan(),
                        (false, _) => error,
                    }
                })?;
            then.record_binding_premises(bindings, binding_xact.map(|xact| xact.coordinator).or(single_shard))?;
            then.check_constraints(visibility)?;
            let mut decided = then.into_decided();
            // A hold is ordered by the decision of the owner of its source place at the grant (SHARD-v2 R33). An erase is a
            // global record, which only home decides (V6'), so it holds exactly the copies lying at home's own places.
            crate::typed::hold_places::require_owned_holds(
                &decided.effects, view.meta().shard_placement(), Version(position),
                &crate::typed::placer::Locator::new(view.head, typed_places), rtdb_format::log_record::shard::ShardId::HOME,
            )?;
            let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
            decided.metadata.set_globals(writes);
            decided.metadata.set_generation_floors(rtdb_typed::generation_floor::GenerationFloors::of_arm(selected));
            if let Some(edits) = fence_edits {
                decided.metadata = decided.metadata.with_fence_edits(edits);
            }
            let digests = closed.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
            decided.effects.extend(super::decide::router::erase_models(view, &digests, Version(position))?);
            if let Some(settlement) = &adapter.publication_settlement {
                decided.metadata.settle_staging(settlement.clone());
            }
            (Outcome::Then, decided)
        }
        BatchOutcome::Refused(cause) => {
            let effects = reclaim_effects(batch.reclaimed_bounds(), cut)?;
            (Outcome::Refused { error: recorded_refusal(cause) }, Decided { effects, ..Decided::default() })
        }
    };
    // A movement whose escrow rows span owners is replanned as an Xact.
    // Definitions already fold globally and delete each owner's ended blocks there.
    if let Some(own) = single_shard {
        let defines = !metadata.defines().is_empty();
        let moving = effects.iter().filter(|effect| {
            !defines || crate::typed::bound_places::definition_delete(view.head, effect).is_none()
        });
        let elsewhere = crate::typed::bound_places::bound_shards(moving, view.head, own);
        if let Some(shard) = elsewhere.first() {
            let code = if defines { crate::errors::GLOBAL_MIXED } else { crate::errors::BOUND_ELSEWHERE };
            return Err(Anomaly::from_code(code, "A spend of an escrowed bound moves a row another shard holds")
                .with_context("shard", shard.0.into()));
        }
    }
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, xact_opening: None, cancelled_deadlines: Vec::new(), not_after: None,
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
    match cause {
        Refusal::Fence(cause) => cause.anomaly(),
        cause if cause.bound_denial().is_some() => Anomaly::capacity_exceeded(),
        _ => clock_refused(),
    }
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
                    entries(&mut ops, index::put_entries(table, row, position), None, is_placed, table.is_legal_hold().then_some(row))?;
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
            adapter::Write::SetGlobal { .. } => {}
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

/// Lower the escrow maintenance of a refused arm, whose complete effect set is bound by the frame.
fn reclaim_effects(writes: &[adapter::Write], cut: Cut) -> Result<Vec<Effect>> {
    if writes.is_empty() {
        return Ok(Vec::new());
    }
    use rtdb_budget::escrow::bound::Mode;
    use rtdb_typed::bound;
    let parents = bound::bounds_table().table;
    let blocks = bound::bound_blocks_table().table;
    let valid = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    let mut keys = BTreeSet::new();
    let mut accounts = BTreeMap::new();
    for write in writes {
        if let adapter::Write::Put { table, row } = write && *table == parents {
            let key = bound::read_parent_key(row).ok_or_else(invalid_record)?;
            let parent = bound::read_parent(row).ok_or_else(invalid_record)?;
            if row.key() != key.parent_key() || bound::block_bound(row) != Some(key.id())
                || parent.mode != Mode::Exact || !parent.asked.is_empty() || !parent.accounts().conserved()
                || accounts.insert(key.id(), parent).is_some()
            {
                return Err(invalid_record());
            }
        }
    }
    let account = |key: &[u8]| {
        let (place, id) = rtdb_value::place::split_key(key)?;
        let owner = u64::from_be_bytes(place.try_into().ok()?);
        u32::try_from(owner).ok()?;
        let id = <[u8; 32]>::try_from(id).ok()?;
        Some((id, owner, accounts.get(&id)?.granted(owner)))
    };
    writes.iter().map(|write| match write {
        adapter::Write::Put { table, row } => {
            let id = row.key();
            if *table != parents {
                let (bound_id, owner, granted) = account(&id).ok_or_else(invalid_record)?;
                let block = bound::read_block(row).ok_or_else(invalid_record)?;
                if *table != blocks || bound::block_bound(row) != Some(bound_id) || bound::block_owner(row) != Some(owner)
                    || block.headroom != 0 || block.lease_until != i64::MIN || block.spent != granted || granted == 0
                {
                    return Err(invalid_record());
                }
            }
            if row.valid != typed::ValidTime::ALWAYS || row.expires.is_some() || !row.units.is_empty()
                || !keys.insert((table.clone(), id.clone()))
            {
                return Err(invalid_record());
            }
            let mut cells = cells::cells(row)?;
            cells.insert("_id".to_owned(), entity_id(&id).as_value());
            cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
            Ok(Effect::Put { table: table.table_ref(), valid, cells })
        }
        adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit } if *table == blocks
            && account(key).is_some_and(|(_, _, granted)| granted == 0)
            && keys.insert((table.clone(), key.clone())) =>
        {
            Ok(Effect::Delete { table: table.table_ref(), id: entity_id(key), valid })
        }
        _ => Err(invalid_record()),
    }).collect()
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
pub(super) fn check_record(tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, head: Cut) -> Result<()> {
    let meta = &view.meta;
    let Some(frame_bytes) = &tx.adapter_frame else {
        return if tx.receipt.adapter.is_some() || tx.metadata.staging().is_some() || tx.metadata.generation_floors().is_some()
            || tx.metadata.fence_edits().is_some() || tx.metadata.sets_globals() { Err(invalid_record()) } else { Ok(()) };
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
    let escrow_order = submit.external_escrow();
    let escrow_share = receipt.xact_opening.is_some() && escrow_order.is_some();
    let routed = receipt.xact_opening.as_ref().filter(|_| escrow_share || submit.binding_points().next().is_some());
    let partial = routed.is_some();
    let local_predecessor = routed.is_none_or(|opening| tx.kept_owner.is_some_and(|owner| owner.0 == opening.coordinator));

    if predecessor < head.basis.position()
        || request.key != crate::adapter::submission_key(principal, &submit.retry_key, manifest) || receipt.key != request.key
        || frame.publication_manifest() != manifest
        || tx.metadata.staging().is_some_and(|edit| manifest.is_none() || edit.next.charged_bytes() >= edit.predecessor.charged_bytes())
        || ((manifest.is_some() || adapter.visibility.reader_scope_token().is_some() || !adapter.fences.is_empty()
            || submit.names_external_escrow().is_some() || submit.binding_points().next().is_some())
            && crate::adapter::submission_fingerprint(submit, manifest, adapter.publication_intent)
                .map(|digest| crate::adapter::bind_fence_fingerprint(digest, &adapter.fences))
                .map(|digest| adapter.visibility.bind_submit_fingerprint(digest)).ok().as_ref() != Some(&tx.fingerprint))
        || frame.principal() != principal || frame.retry_key() != submit.retry_key.as_slice()
        || frame.fingerprint() != &tx.fingerprint
        || frame.predecessor().cut != (LogCut { log: db_log, through: Version(predecessor) })
        || (local_predecessor && frame.predecessor().time != (head.basis.position() > 0).then_some(head.system_time))
        || frame.predecessor().time.is_some_and(|time| time > receipt.system_time)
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
    let due = if *principal == adapter::SWEEP_PRINCIPAL && escrow_order.is_some() {
        let deadline = submit.escrow_due_deadline().ok_or_else(invalid_record)?;
        if meta.shard_placement().is_absent() { return Err(invalid_record()); }
        Some(deadline)
    } else {
        None
    };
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
        BatchOutcome::Writes { branch, writes, adds: added, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => {
            let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
            let escrow = escrow_order.is_some();
            match (escrow_order, frame.escrow()) {
                (Some(order), Some(result)) if *branch == adapter::Branch::Primary
                    && escrow_matches(&order, result, writes, cut, principal, due) => {}
                (Some(rtdb_typed::escrow::Order::Reservation { fit, .. }), None)
                    if *branch == adapter::Branch::Alternative && fit_denials.as_slice() == std::slice::from_ref(&fit.bound)
                        && writes.iter().all(|write| bound_write(write, &fit.bound.bound_key().id())) => {}
                (None, None) if submit.names_external_escrow().is_none() => {}
                _ => return Err(invalid_record()),
            }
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
            check_binding_writes(ops, writes, &tx.effects, receipt.basis.version(), view, partial)?;
            let operations = super::fences::selected_fence_operations(ops);
            match (tx.metadata.fence_edits(), frame.fences()) {
                (Some(edits), Some(states)) if !operations.is_empty()
                    && edits.operations() == operations.as_slice()
                    && edits.namespace() == rtdb_typed::fence::FenceNamespace::of_principal(*principal)
                    && edits.incarnation() == meta.fence_incarnation() =>
                {
                    if edits.fold(meta.fence_floors(), receipt.basis.version())?.states != states {
                        return Err(invalid_record());
                    }
                }
                (None, None) if operations.is_empty() => {}
                _ => return Err(invalid_record()),
            }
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
            let declared: BTreeMap<_, _> = ops.iter().filter_map(|op| match op {
                adapter::Mutation::SetGlobal { key, value_digest } => Some((key.clone(), *value_digest)),
                _ => None,
            }).collect();
            let mut applied_globals = super::Metadata::default();
            applied_globals.set_globals(writes);
            if applied_globals.globals() != tx.metadata.globals()
                || applied_globals.globals().map(|changes| &changes.0) != (!declared.is_empty()).then_some(&declared)
            {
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
                | adapter::Write::Define { .. } | adapter::Write::EndExpiries { .. } | adapter::Write::FoldExpired { .. } | adapter::Write::SetGlobal { .. } => false,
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
            let escrow_blocks = escrow_share.then(|| rtdb_typed::bound::bound_blocks_table().table.table_ref());
            let owns = |table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>| -> Result<bool> {
                let Some(owner) = tx.kept_owner.filter(|_| partial) else { return Ok(true); };
                let snapshot = view.snapshot();
                let class = snapshot.placement(table);
                let placement = meta.shard_placement();
                if escrow_blocks.as_ref() == Some(table) {
                    use rtdb_format::log_record::shard::ShardId;
                    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
                    let holder = rtdb_typed::bound::block_owner_of_key(key).and_then(|owner| u32::try_from(owner).ok())
                        .ok_or_else(invalid_record)?;
                    return Ok(crate::typed::bound_places::block_holder(placement, ShardId(holder)) == owner);
                }
                let cell = if escrow_share && meta.index().tenancy_namespace(table, head.basis).is_some() {
                    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
                    let (iid, _) = crate::typed::placer::sliced_address(snapshot.lineage_keys(), class, table, key)?;
                    rtdb_value::cell::Cell::At(iid.cell())
                } else {
                    super::row_cell(snapshot.lineage_keys(), table, class, id, cells)?
                };
                Ok(placement.owner(cell).shard == owner)
            };
            if escrow {
                for write in writes {
                    let adapter::Write::Put { table, row } = write else { continue; };
                    let cells = cells::cells(row)?;
                    let id = entity_id(&row.key());
                    let required = !(escrow_share && tx.kept_owner.is_none()) && owns(&table.table_ref(), &id, Some(&cells))?;
                    check_escrow_put(table, row, cells, &tx.effects, cut, required)?;
                }
            }
            let placed = |table: &TableRef| partial && view.snapshot().placement(table).placed_by_key_place();
            let lowered = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &placed)?;
            let mut written = BTreeSet::new();
            for op in lowered {
                match op {
                    LoweredOp::Row(RowEffect::Put { table, rows, .. }) => {
                        for row in rows {
                            let cells = row.cells.into_iter().filter_map(|(name, cell)| match cell {
                                Cell::Value(value) => Some((name, value)),
                                Cell::TxTime | Cell::TxBasis => None,
                            }).collect();
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 0u8, None));
                            }
                        }
                    }
                    LoweredOp::CloseUnits(units) => {
                        written.extend(units.iter().map(|unit| (erased_units::marker_table(), erased_units::marker_id(unit), 0, None)));
                    }
                    LoweredOp::Row(RowEffect::Delete { table, ids, valid }) => {
                        let span = replay_delete_span(valid, from_commit)?;
                        for id in ids {
                            if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::DeletePlaced { table, rows, valid }) => {
                        let span = replay_delete_span(valid, from_commit)?;
                        for row in rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => {
                        for id in ids {
                            if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 2, None));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::ErasePlaced { table, rows, .. }) => {
                        for row in rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 2, None));
                            }
                        }
                    }
                    LoweredOp::EraseVersions { table, id, .. } if owns(&table, &id, None)? => {
                        written.insert((table, id, 2, None));
                    }
                    _ => {}
                }
            }
            let effected = tx.effects.iter().filter(|effect| !effect.is_tally() && !matches!(effect,
                Effect::Place { .. } | Effect::Marker { .. } | Effect::BindingPremise { .. }
                | Effect::Anchor { change: rtdb_fold_persisted::history::AnchorChange::Register { .. }, .. }
            )).map(|effect| match effect {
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
            let folded = writes.iter().filter_map(|write| {
                let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
                let events: BTreeSet<_> = events.iter().filter(|event| {
                    let Some(owner) = tx.kept_owner.filter(|_| escrow_share) else { return true; };
                    let cell = if view.snapshot().placement(&table.table_ref()).is_home() {
                        rtdb_value::cell::Cell::Home
                    } else {
                        rtdb_value::cell::Cell::At(rtdb_value::id::Iid(event.version.iid).cell())
                    };
                    meta.shard_placement().owner(cell).shard == owner
                }).cloned().collect();
                (!events.is_empty()).then_some((table, place, projection, events))
            }).collect::<Vec<_>>();
            let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
                Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events.clone())),
                _ => None,
            }).collect::<Vec<_>>();
            let folds_match = if escrow_share && tx.kept_owner.is_none() {
                applied_folds.iter().all(|(table, place, projection, events)| folded.iter().any(|(t, p, k, allowed)|
                    (t, p, k) == (table, place, projection) && events.is_subset(allowed)))
            } else {
                folded == applied_folds
            };
            // The placements a record declares are the frame's defines': a table placed by its key's place, and each of its
            // index tables, and no other.
            let declared: BTreeMap<TableRef, rtdb_value::id::PlacementClass> = writes.iter().filter_map(|write| match write {
                adapter::Write::Define { def, .. } => def.place_by.as_ref().map(|_| def),
                _ => None,
            }).flat_map(|def| {
                std::iter::once(def.table.table_ref()).chain(Index::ALL.map(|kind| kind.of(&def.table)))
                    .map(|table| (table, rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() })).collect::<Vec<_>>()
            }).collect();
            let effects_match = if partial && tx.kept_owner.is_none() {
                // A handoff can retain a subset of a previously authenticated owner share.
                effected.is_subset(&written)
            } else {
                written == effected
            };
            if receipt.outcome != Outcome::Then || !effects_match || !folds_match
                || tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))
            {
                return Err(invalid_record());
            }
        }
        BatchOutcome::Refused(cause) => {
            let mut effects = reclaim_effects(frame.reclaimed_bounds(), Cut { basis: receipt.basis, system_time: receipt.system_time })?;
            if let Some(shard) = tx.kept_owner {
                effects.retain(|effect| crate::typed::bound_places::effect_owner(view, effect) == Some(shard));
            }
            if !matches!(&receipt.outcome, Outcome::Refused { error } if error.code == recorded_refusal(cause).code)
                || tx.effects != effects || !tx.metadata.is_empty()
            {
                return Err(invalid_record());
            }
            if let Refusal::Fence(cause) = cause
                && !adapter.fences.claims.iter().any(|claim| claim.fence == cause.fence())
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

fn replay_delete_span(valid: Option<ValidTime>, from_commit: rtdb_value::time::Interval) -> Result<(Timestamp, Timestamp)> {
    let interval = match valid {
        Some(ValidTime::Literal(interval)) => interval,
        None => from_commit,
        Some(_) => return Err(invalid_record()),
    };
    Ok((interval.lower(), interval.upper()))
}

fn check_binding_writes(
    ops: &[adapter::Mutation], writes: &[adapter::Write], effects: &[Effect], position: Version,
    head: &rtdb_fold_persisted::head::HeadState, partial: bool,
) -> Result<()> {
    use rtdb_typed::erase::binding::{self, BindingDecision, BoundUnit};
    let table = binding::table();
    let mut created = BTreeMap::new();
    for write in writes {
        let adapter::Write::Put { table: target, row } = write else { continue; };
        if *target != table { continue; }
        let Some(typed::Value::Binary(bytes)) = row.columns.get(binding::UNIT) else { return Err(invalid_record()); };
        let unit = BoundUnit::from_bytes(bytes).ok_or_else(invalid_record)?;
        let key = row.key();
        let named = ops.iter().find_map(|op| match op {
            adapter::Mutation::PutBound { bindings, .. } =>
                bindings.iter().find(|binding| matches!(binding.intent, binding::BindingIntent::Propose(proposed) if proposed == unit)
                    && binding.key() == key),
            _ => None,
        }).ok_or_else(invalid_record)?;
        let position = i64::try_from(position.0).map_err(|_| invalid_record())?;
        if *row != named.live_row(unit, position) || created.insert(key.clone(), unit).is_some() {
            return Err(invalid_record());
        }
        let stored = effects.iter().find_map(|effect| match effect {
            Effect::Put { table: target, cells, .. } if *target == table.table_ref()
                && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) => Some(cells),
            _ => None,
        });
        let Some(stored) = stored else {
            if partial { continue; }
            return Err(invalid_record());
        };
        if !matches!(stored.get(binding::UNIT), Some(Value::Binary(value)) if *value == unit.bytes())
            || !matches!(stored.get(binding::SUBJECT), Some(Value::Binary(value)) if value.as_slice() == named.subject.as_slice())
            || !matches!(stored.get(binding::ISSUED), Some(Value::I64(value)) if *value == position)
            || erased_units::row_units(stored.get(typed::UNITS)) != vec![unit.bytes()]
        {
            return Err(invalid_record());
        }
    }
    for op in ops {
        let adapter::Mutation::PutBound { table, row, bindings } = op else { continue; };
        let key = rtdb_value::place::row_key(&row.place, &row.id);
        let has_attachment = writes.iter().any(|write| match write {
            adapter::Write::Put { table: target, row: applied } if target == table && applied.key() == key => {
                let effect_units = effects.iter().find_map(|effect| match effect {
                    Effect::Put { table: target, cells, .. } if *target == table.table_ref()
                        && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) =>
                            Some(erased_units::row_units(cells.get(typed::UNITS))),
                    _ => None,
                });
                let expected: BTreeSet<_> = row.units.iter().cloned()
                    .chain(bindings.iter().map(|binding| binding.intent.unit().bytes())).collect();
                let effect_has_units = effect_units.map_or(partial, |units| units.into_iter().eq(applied.units.iter().cloned()));
                effect_has_units && !bindings.is_empty() && applied.units == expected
            }
            _ => false,
        });
        if !has_attachment { return Err(invalid_record()); }
    }
    for effect in effects {
        let Effect::BindingPremise { carrier, point, decision } = effect else { continue; };
        let unit = decision.unit();
        let named = ops.iter().any(|op| {
            let adapter::Mutation::PutBound { table, row, bindings } = op else { return false; };
            let table = table.table_ref();
            let key = rtdb_value::place::row_key(&row.place, &row.id);
            crate::typed::placer::declared_cell(head, &table, &key) == *carrier
                && bindings.iter().any(|binding| {
                    binding.point(unit.anchor().cell_number()) == *point && binding.intent.unit() == unit
                        && (!matches!(decision, BindingDecision::Create(_)) || created.get(&binding.key()) == Some(&unit))
                })
                && effects.iter().any(|effect| matches!(effect, Effect::Put { table: target, cells, .. }
                    if *target == table && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key)))
        });
        if !named { return Err(invalid_record()); }
    }
    Ok(())
}

fn escrow_matches(
    order: &rtdb_typed::escrow::Order<'_>, result: rtdb_typed::escrow::Receipt,
    writes: &[adapter::Write], cut: Cut, principal: &[u8; 32],
    due: Option<Timestamp>,
) -> bool {
    use rtdb_typed::{bound, escrow::{Action, Order, Receipt}};
    let movement = order.movement();
    let Some((adapter::Write::Put { table, row }, other)) = writes.split_last() else { return false };
    let parent_revision = match row.columns.get("external_accounts") {
        Some(typed::Value::Binary(bytes)) => bytes.first().copied(),
        _ => None,
    };
    let key = movement.bound.bound_key();
    let Some(parent) = bound::read_parent(row) else { return false };
    if *table != bound::bounds_table().table || row.key() != key.parent_key()
        || bound::read_parent_key(row).as_ref() != Some(&key)
        || !parent.accounts().conserved()
    {
        return false;
    }
    match *order {
        Order::Standalone(movement) if matches!(movement.request.action, Action::SettleCapacity { .. }) => {
            if !other.iter().all(|write| match write {
                adapter::Write::Put { table, row } => *table == bound::bound_blocks_table().table
                    && bound_write(write, &key.id())
                    && bound::read_block(row).is_some_and(|block| block.headroom == 0 && block.lease_until == i64::MIN),
                adapter::Write::Delete { .. } => bound_write(write, &key.id()),
                _ => false,
            }) {
                return false;
            }
        }
        Order::Standalone(_) if !other.is_empty() => return false,
        Order::Standalone(_) => {}
        Order::Reservation { table, row, fit, .. } => {
            let Some((adapter::Write::Put { table: actual_table, row: actual }, fit_writes)) = other.split_first() else {
                return false;
            };
            let expected = rtdb_typed::judge::escrow_reservation_row(row, cut.system_time, cut.basis.version());
            if actual_table != table || actual != &expected || !actual.live_at(cut.system_time.0)
                || !fit_writes.iter().all(|write| bound_write(write, &fit.bound.bound_key().id()))
            {
                return false;
            }
            if matches!(parent_revision, Some(4..)) {
                let Action::Redeem { reservation, .. } = movement.request.action else { return false };
                let Some(deadline) = actual.expires else { return false };
                let address = rtdb_typed::escrow::reservation_address(table, &actual.key());
                if reservation != address || parent.external.reservation(movement.request.account, movement.request.generation, reservation)
                    != Some(rtdb_typed::escrow::Reservation {
                        address, created_at: cut.system_time.0, deadline, installation_bound: fit.bound.bound_key().id(),
                    })
                {
                    return false;
                }
            } else if !matches!(parent_revision, Some(1..=3)) {
                return false;
            }
        }
        Order::Release { table, place, id, .. } => {
            let Action::Release { reservation } = movement.request.action else { return false };
            let Some(binding) = parent.external.released_reservation(movement.request.account, movement.request.generation, reservation)
                else { return false };
            if due.is_some_and(|deadline| deadline.0 != binding.deadline || deadline > cut.system_time) { return false; }
            let key = rtdb_value::place::row_key(place, id);
            if binding.address != rtdb_typed::escrow::reservation_address(table, &key) { return false; }
            let remaining = match other.split_first() {
                Some((adapter::Write::Delete { table: actual, key: deleted, valid: adapter::DeleteValidTime::FromCommit }, rest))
                    if actual == table && deleted == &key => rest,
                None if cut.system_time.0 >= binding.deadline => &[],
                _ => return false,
            };
            if !remaining.iter().all(|write| match write {
                adapter::Write::FoldExpired { table: folded, events, .. } => folded == table && events.iter()
                    .all(|event| event.key == key && event.deadline == binding.deadline && event.version.system_from == binding.created_at),
                _ => bound_write(write, &binding.installation_bound),
            }) {
                return false;
            }
        }
    }
    let issuer = *principal == movement.request.account.issuer;
    match (movement.request.action, result) {
        (Action::Issue { units, .. }, Receipt::Issued { units: issued, expires }) =>
            issuer && units == issued && expires == cut.system_time.0.saturating_add(rtdb_budget::escrow::bound::LEASE_MICROS),
        (Action::Redeem { reservation, units }, Receipt::Redeemed { reservation: redeemed, units: charged }) =>
            reservation == redeemed && units == charged,
        (Action::Reclaim, Receipt::Reclaimed { seal: Some(_), .. }) => issuer
            && parent.external.reclaim_receipt(movement.request.account, movement.request.generation) == Some(result),
        (Action::Reclaim, Receipt::Reclaimed { seal: None, .. }) => issuer
            && parent_revision == Some(1),
        (Action::Release { reservation }, Receipt::Released { reservation: released, .. }) => reservation == released,
        (Action::SettleCapacity { units }, Receipt::CapacitySettled { fits }) => {
            use rtdb_budget::escrow::bound::Mode;
            issuer && units != 0 && fits == (units <= parent.free) && !parent.external.has_leases()
                && (fits || !parent.external.has_due_reservations(cut.system_time.0))
                && (parent.mode == Mode::Exact || fits && parent.mode == Mode::Lending)
        }
        _ => false,
    }
}

/// Checks the payload of a frame put where its owner keeps it, including a subset carried by adoption.
fn check_escrow_put(
    table: &TableName, row: &typed::Row, mut expected: StructFields<Value>, effects: &[Effect], cut: Cut, required: bool,
) -> Result<()> {
    let id = entity_id(&row.key()).as_value();
    expected.insert("_id".to_owned(), id.clone());
    expected.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let table = table.table_ref();
    let mut puts = effects.iter().filter(|effect| matches!(effect, Effect::Put { table: target, cells, .. }
        if *target == table && cells.get("_id") == Some(&id)));
    match (puts.next(), puts.next()) {
        (None, None) if !required => Ok(()),
        (Some(Effect::Put { valid, cells, .. }), None)
            if valid.lower() == cut.system_time && valid.upper() == Timestamp::MAX && *cells == expected => Ok(()),
        _ => Err(invalid_record()),
    }
}

fn bound_write(write: &adapter::Write, id: &[u8; 32]) -> bool {
    use rtdb_typed::bound;
    match write {
        adapter::Write::Put { table, row } if *table == bound::bounds_table().table =>
            row.key() == bound::parent_key_of(id) && bound::read_parent_key(row).is_some_and(|key| key.id() == *id)
                && bound::read_parent(row).is_some_and(|parent| parent.accounts().conserved()),
        adapter::Write::Put { table, row } if *table == bound::bound_blocks_table().table =>
            bound::block_bound(row) == Some(*id) && bound::block_owner(row).is_some_and(|owner| row.key() == bound::block_key_of(id, owner))
                && bound::read_block(row).is_some(),
        adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit }
            if *table == bound::bound_blocks_table().table =>
            bound::block_owner_of_key(key).is_some_and(|owner| *key == bound::block_key_of(id, owner)),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
