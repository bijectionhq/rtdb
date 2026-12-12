//! The index entries typed rows derive (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! Each maintained index of a typed table is a [`Projection`]. A staged write derives, for every index of every
//! typed table it writes, the signed entries of its events ([`derive_write`]).
//! An event retracts the entries it supersedes and asserts the resulting slices.
//! The versions a write starts from are read from the row's history at the write's basis
//! ([`RowHistories`]): the leader reads them in the decision's read set, a follower and a replay prefetch them for the
//! entry they apply, so nothing derived is logged.
//!
//! A version an erase by unit named exactly is read as a delete over its own slice, as every read takes it: its entries
//! were asserted when it was put and are hidden by the erase from then on, never retracted.
//! A version written before its table's generation belongs to an earlier table, whose entries a reader never reads.

use rtdb_typed::summary_witness::SummaryWitness;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::occupancy;
use rtdb_index::derive::{Asserted, IndexTarget, carries_valid_slices, signed, whole_slices};
use rtdb_typed::index_projection::{Image, index_targets, maintained_keys, projection, router_target, section_keys};
use rtdb_index::text::{epochs::{CorpusDelta, PartitionDelta, PlaceEpochs, SourceDeltas, TextLabel}, signed_corpus_delta};
use rtdb_fold_core::erasure::{LineageErasures, Slot};
use rtdb_index::{projection::{Kind, Projection, VersionId}, section::{Section, SectionKey, Sign, SignedEntry, ValidSlice}};
use std::sync::Arc;

use rtdb_fold_persisted::{head::HeadState, index::{Maintained, Projections, SectionDerivation, derive::{derive_event, derive_events, derive_file, version_of}, sql::SqlDerivation}, live::StagedWrite, snapshot::Snapshot};
use rtdb_fold_persisted::sections::{SqlTextWriteProjections, TextEraseSources, TextWriteEdit, TextWriteProjections, TextWriteUpdates};
use rtdb_fold_persisted::row_deadlines::ExpiryDeadline;
use rtdb_index::section::IndexDelta;
use rtdb_history::row_deadline::RowAddress;
use rtdb_unit_store::cache::BufferPool;
use rtdb_index::read_token::TokenPayload;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::{
    coord::TimedCut,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    labels::{RowAccess, Visibility},
    time::Interval,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
    value::Value as Stored,
};

use super::{cells, routers::{committed_routers, router_generations_table, router_models_table}};
use rtdb_index::router::CommittedRouter;
use rtdb_typed::model::{ColumnDef, ColumnType, Defined, F64, ID, IndexDef, IndexKind, Row, TableDef, TableName, Value};

use crate::index_derive;

/// Where a write's derivation reads the versions it starts from.
pub trait RowHistories {
    /// Every event of the entity `iid` of `table` at the write's basis, newest first.
    fn history(&self, table: &TableRef, iid: Iid) -> Result<Vec<StoredEvent>>;

    /// The newest-first histories under one logical place's storage prefix.
    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<Vec<StoredEvent>>>;

    /// Each row of a catalog table at the write's basis, its events newest first.
    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<Vec<StoredEvent>>>;

    fn clearance_seed(&self, key: &SectionKey) -> Result<rtdb_index::total::clearance::ClearanceSection>;
}

/// A follower's or a replay's prefetch of the reads a record derives its entries from
/// ([`crate::transact::TransactState::index_reads`]): a history it does not hold refuses `rtdb/read-set-miss`.
impl RowHistories for rtdb_fold_persisted::persisted::ReadSet {
    fn history(&self, table: &TableRef, iid: Iid) -> Result<Vec<StoredEvent>> { Ok(self.point(table, iid)?.to_vec()) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<Vec<StoredEvent>>> {
        let (lo, hi) = epoch_place_range(place);
        Ok(self.range(table, &lo, &hi)?.iter().map(|(_, events)| events.clone()).collect())
    }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<Vec<StoredEvent>>> {
        Ok(self.range(table, &[], &[])?.iter().map(|(_, events)| events.clone()).collect())
    }

    fn clearance_seed(&self, key: &SectionKey) -> Result<rtdb_index::total::clearance::ClearanceSection> {
        rtdb_fold_persisted::persisted::ReadSet::clearance_seed(self, key)
    }
}

fn clearance_definitions(effects: &[crate::transact::Effect]) -> impl Iterator<Item = Result<Defined>> + '_ {
    effects.iter().filter_map(|effect| match effect {
        crate::transact::Effect::Put { table, cells: definition, .. } if *table == cells::definitions() =>
            Some(cells::decode_definition(definition)),
        _ => None,
    })
}

/// Replay fetches the same covered backfill seed the leader needs when it activates a Total.
pub(crate) fn total_clearance_seeds(
    before: &rtdb_fold_persisted::history::DbHead, tx: &crate::transact::ResolvedTransact,
) -> Result<BTreeSet<rtdb_fold_persisted::persisted::ReadKey>> {
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    use rtdb_typed::index_projection::clearance_keys;

    let mut keys = BTreeSet::new();
    for defined in clearance_definitions(tx.effects()) {
        let defined = defined?;
        let table = defined.def.table.table_ref();
        let Some(current) = before.table(&table).filter(|current| !current.dropped) else { continue };
        if tx.metadata().defines().iter().any(|(changed, next)| changed == &table && next.generation != current.generation) {
            continue;
        }
        for key in clearance_keys(&defined.def, current.generation) {
            if before.maintained_total_clearance().section(&key).is_none() {
                keys.insert(ReadKey::Count { table: key.table, range: CountRange::TotalClearanceSeed {
                    identity: key.identity, generation: key.generation,
                }});
            }
        }
    }
    Ok(keys)
}

/// Establish or retire a projection with its definition, then fold exactly this owner's write into its group entries.
pub(crate) fn fold_total_clearance(
    base: &HeadState, next: &mut rtdb_fold_persisted::history::DbHead,
    effects: &[crate::transact::Effect], index: &IndexDelta, histories: &dyn RowHistories,
) -> Result<()> {
    use crate::transact::Effect;
    use rtdb_index::total::clearance::ClearanceIndex;
    use rtdb_typed::index_projection::clearance_keys;

    let before = &base.meta;
    let fold = |image: &mut ClearanceIndex, masks: Option<&LineageErasures>| -> Result<()> {
        for defined in clearance_definitions(effects) {
            let defined = defined?;
            let table = defined.def.table.table_ref();
            let Some(generation) = next.table(&table).filter(|table| !table.dropped).map(|table| table.generation) else { continue };
            let keys: BTreeSet<_> = clearance_keys(&defined.def, generation).collect();
            let held = before.table(&table).is_some_and(|table| !table.dropped && table.generation == generation);
            image.retain_sections(|key| key.table != table || keys.contains(key));
            for key in keys {
                if image.section(&key).is_none() {
                    let section = if held { histories.clearance_seed(&key)? } else { Default::default() };
                    image.install(key, section);
                }
            }
        }
        image.retain_sections(|key| next.table(&key.table).is_some_and(|table| !table.dropped && table.generation == key.generation));
        for (key, entries) in index {
            if image.section(key).is_none() { continue; }
            let section = image.section_mut(key.clone());
            for entry in entries {
                if let Some(masks) = masks
                    && (rtdb_fold_persisted::index::hidden(masks, &key.table, &entry.version)
                        || rtdb_index::total::clearance_unit_closed(entry, |unit| masks.closes(unit))?)
                {
                    continue;
                }
                section.apply(entry)?;
            }
        }
        for unit in crate::erased_units::closed_by(effects) { image.close_unit(&unit.0)?; }
        for effect in effects {
            match effect {
                Effect::Closure { units } => for unit in units { image.close_unit(unit)?; },
                Effect::EraseVersions { table, iid, versions, .. } => {
                    let keys: Vec<_> = image.keys().filter(|key| &key.table == table).cloned().collect();
                    for key in keys {
                        image.section_mut(key).mask_entity(iid.0, |held| {
                            versions.iter().any(|version| (version.time, version.version, version.ordinal)
                                == (Timestamp(held.system_from), held.version, held.ordinal))
                        })?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    };

    let mut image = next.maintained_total_clearance().clone();
    fold(&mut image, None)?;
    let mask = base.snapshot().lineage_erasures();
    let admitted = if mask.is_empty() {
        None
    } else {
        let mut admitted = base.snapshot().total_clearance()?.clone();
        fold(&mut admitted, Some(mask))?;
        Some((std::sync::Arc::clone(mask), admitted))
    };
    next.record_total_clearance(image, admitted);
    Ok(())
}

/// The image of a stored put of `defined`'s table.
fn image(defined: &Defined, event: &StoredEvent, cells: &rtdb_value::ordered::StructFields<Stored>) -> Result<Image> {
    let Some(Stored::Binary(key)) = cells.get(ID) else {
        return Err(Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table)));
    };
    let mut row = cells::row(defined, key, event.valid_time, cells)?;
    if let Some(written) = cells::written_position(cells).and_then(|position| i64::try_from(position).ok()) {
        row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.into(), rtdb_typed::model::Value::Int64(written));
    }
    Ok(Image { row, version: version_of(event) })
}

/// The versions of one row whose entries are asserted at the head of `history` (newest first), as every read takes it:
/// a version hidden by the lineage's erase ledgers is gone and one named exactly is a delete over its own slice, a put
/// before the table's `generation` belongs to an earlier table, and nothing before an erase stays.
fn asserted(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent], erasures: &LineageErasures,
) -> Result<Vec<Asserted<Image>>> {
    let mut covered: Vec<(i64, i64)> = Vec::new();
    let mut asserted = Vec::new();
    for event in history {
        let slot = erasures.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal());
        if !matches!(event.operation, StoredOperation::Erase) && slot == Some(Slot::Erased) { continue; }
        let stored = match &event.operation {
            StoredOperation::Put(stored) if generation > 0 && cells::written_position(stored).is_none_or(|at| at < generation) => continue,
            StoredOperation::Put(stored) if slot.is_none() => Some(stored),
            StoredOperation::Put(_) | StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        if let Some(stored) = stored {
            let remaining = rtdb_index::derive::uncovered(&covered, lo, hi);
            if !remaining.is_empty() {
                asserted.push(Asserted { image: image(defined, event, stored)?, remaining });
            }
        }
        rtdb_index::derive::cover(&mut covered, lo, hi);
    }
    Ok(asserted)
}

/// The typed definitions at the write's basis, with those the write itself puts or deletes in the registry.
fn definitions(write: &StagedWrite, histories: &dyn RowHistories) -> Result<BTreeMap<TableName, Defined>> {
    let mut definitions = BTreeMap::new();
    let mut named: BTreeMap<Iid, TableName> = BTreeMap::new();
    for events in histories.catalog_rows(&cells::definitions())? {
        if let Some(event) = events.first() && let StoredOperation::Put(stored) = &event.operation {
            let defined = cells::decode_definition(stored)?;
            named.insert(event.iid, defined.def.table.clone());
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    let Some(batch) = write.tables().get(&cells::definitions()).and_then(|registry| registry.batch()) else { return Ok(definitions) };
    for row in 0..batch.len() {
        let event = batch.view().read_event(row)?;
        match &event.operation {
            StoredOperation::Put(stored) => {
                let defined = cells::decode_definition(stored)?;
                named.insert(event.iid, defined.def.table.clone());
                definitions.insert(defined.def.table.clone(), defined);
            }
            StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => {
                if let Some(table) = named.remove(&event.iid) { definitions.remove(&table); }
            }
        }
    }
    Ok(definitions)
}

pub(crate) fn epoch_place_range(place: &[u8]) -> rtdb_value::index_key::KeyRange {
    rtdb_value::index_key::prefix_range(rtdb_value::place::row_key(place, &[]))
}

fn place_corpus(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = Vec<StoredEvent>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&Visibility>,
) -> Result<PlaceEpochs> {
    let sources = place_sources(defined, target, place, at, histories, erasures, snapshot, visibility)?;
    PlaceEpochs::from_sources(at, visibility.map(|held| held.column.as_str()), sources)
}

fn place_sources(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = Vec<StoredEvent>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&Visibility>,
) -> Result<SourceDeltas> {
    let position = at.basis.position();
    let mut sources = SourceDeltas::new();
    let mut entries = Vec::new();
    for history in histories {
        let labels = history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect::<BTreeMap<_, _>>();
        for held in asserted(defined, &target.key.table, target.key.generation, &history, erasures)? {
            signed(target, (position, at.system_time.0), &held.image, Sign::Plus, &held.remaining, true, &mut entries);
        }
        let mut places = text_source_deltas(position, at.system_time.0, &entries, &labels, snapshot, &target.key)?;
        entries.clear();
        if let Some(rows) = places.remove(place) {
            sources.extend(rows);
        }
    }
    Ok(sources)
}

pub(crate) fn statistics_label(event: &StoredEvent, visibility: Option<&Visibility>, snapshot: &Snapshot) -> Option<(VersionId, TextLabel)> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    let label = visibility.and_then(|visibility| visibility.label(cells))
        .map(|label| snapshot.lineage_keys().text_statistics_label(label));
    Some((version_of(event), label))
}

pub(crate) type LabelDeltas = BTreeMap<Vec<u8>, BTreeMap<TextLabel, PartitionDelta>>;

fn text_source_deltas(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<BTreeMap<Vec<u8>, SourceDeltas>> {
    let mut versions = BTreeMap::<VersionId, Vec<_>>::new();
    for entry in entries {
        versions.entry(entry.version).or_default().push(entry);
    }
    let mut places = BTreeMap::<_, SourceDeltas>::new();
    for (version, entries) in versions {
        let label = labels.get(&version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        for (place, mut delta) in signed_corpus_delta(at, time, entries)? {
            key_terms(&mut delta.corpus, snapshot, key, &place);
            places.entry(place).or_default().insert(version, (*label, delta));
        }
    }
    Ok(places)
}

pub(crate) fn labelled_corpus_deltas<'a>(
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>, labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<LabelDeltas> {
    let mut partitions = BTreeMap::<_, Vec<_>>::new();
    for entry in entries {
        let label = labels.get(&entry.version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        partitions.entry(*label).or_default().push(entry);
    }
    let mut places = LabelDeltas::new();
    for (label, entries) in partitions {
        for (place, corpus) in signed_corpus_delta(at, time, entries)? {
            places.entry(place).or_default().insert(label, corpus);
        }
    }
    Ok(places)
}

pub(crate) fn key_terms(corpus: &mut rtdb_index::text::epochs::CorpusDelta, snapshot: &Snapshot, key: &SectionKey, place: &[u8]) {
    corpus.frequencies = std::mem::take(&mut corpus.frequencies).into_iter().map(|(term, count)| {
        (snapshot.lineage_keys().text_statistics_term(&key.identity, place, &term).to_vec(), count)
    }).collect();
}

pub(crate) enum TextPublication<'a> {
    Author {
        writes: &'a mut TextWriteProjections,
        sql: &'a mut SqlTextWriteProjections,
        erases: &'a mut TextEraseSources,
    },
    Replay(&'a TextWriteUpdates),
    Derived,
}

/// The signed entries `write`, committed at position `at`, derives for every index of every typed table it writes,
/// keyed by section under each table's generation (`generation`). Each table's events apply in their order over the
/// versions `histories` holds at the write's basis.
pub(crate) fn derive_write(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    mut text_publication: TextPublication<'_>,
    mut automatic_expiries: Option<&mut BTreeMap<ExpiryDeadline, bool>>,
) -> Result<IndexDelta> {
    let snapshot = base.snapshot();
    let typed: Vec<&TableRef> = write.tables().keys().filter(|table| TableName::new(&table.schema, &table.table).is_some()).collect();
    let router_tables = [router_generations_table(), router_models_table()];
    let sql_routes = || write.tables().iter().any(|(table, written)| {
        written.batch().is_some()
            && meta.table(table).is_some_and(|definition| !definition.dropped && definition.maintained_sql_indexes(write.tx_key().system_time.0)
                .any(|declaration| declaration.kind == rtdb_format::vector_index_spec::VECTOR_KIND))
    });
    let routers = if snapshot.contains_table(&router_tables[0]) && (!typed.is_empty() || sql_routes()) {
        committed_routers(&histories.catalog_rows(&router_tables[0])?, &histories.catalog_rows(&router_tables[1])?, snapshot)?
    } else { Vec::new() };
    let mut delta = index_derive::derive_write(write, at, histories, snapshot, meta, &routers, text_erase, &mut text_publication)?;
    let replay = match text_publication {
        TextPublication::Replay(updates) => Some(updates.projections()),
        _ => None,
    };
    if typed.is_empty() {
        if replay.is_some_and(|updates| !updates.is_empty()) { return Err(crate::transact::invalid_record()); }
        return Ok(delta);
    }
    let retiring_places: BTreeSet<_> = match &text_publication {
        TextPublication::Author { erases, .. } => erases.keys().map(|(key, place)| {
            (key.table.clone(), place.clone())
        }).collect(),
        TextPublication::Replay(_) | TextPublication::Derived => BTreeSet::new(),
    };
    let definitions = definitions(write, histories)?;
    let erasures = snapshot.lineage_erasures();
    let time = write.tx_key().system_time.0;
    let mut consumed = BTreeSet::new();
    for table in typed {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        let Some(defined) = definitions.get(&name) else { continue };
        let generation = meta.table(table).map_or(0, |definition| definition.generation);
        // Each owner publishes the epochs of the places it holds in its own head, placed or not (SHARD-v2 ix-stats, R36).
        let epoch_eligible = !defined.def.valid_time;
        let visibility = meta.visibility(table).cloned();
        let track_expiry = defined.def.expires && automatic_expiries.is_some();

        let mut indexes: Vec<_> = index_targets(defined, generation, time).collect();
        for router in routers.iter().filter(|router| router.key.generation == generation && router.key.table == *table) {
            indexes.extend(router_target(defined, router, time)?);
        }
        let postings = delta.entry(occupancy::key(table.clone())).or_default();
        let Some(batch) = write.tables().get(table).and_then(|written| written.batch()) else { continue };
        let columns = [rtdb_typed::model::PLACE.to_owned(), rtdb_typed::model::UNITS.to_owned()];
        let view = batch.view();
        for row in 0..batch.len() {
            let event = view.read_event_with_put_columns(row, Some(&columns))?;
            postings.extend(occupancy_posting(&event, Some(at))?);
        }
        if indexes.is_empty() && !track_expiry { continue; }
        for target in &indexes { delta.entry(target.key.clone()).or_default(); }
        let mut rows: BTreeMap<Iid, Vec<Asserted<Image>>> = BTreeMap::new();
        let mut scheduled = BTreeSet::new();
        let mut labels = BTreeMap::new();
        for row in 0..batch.len() {
            let event = view.read_event(row)?;
            if !rows.contains_key(&event.iid) {
                let history = histories.history(table, event.iid)?;
                if epoch_eligible {
                    labels.extend(history.iter().filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)));
                }
                let held = asserted(defined, table, generation, &history, erasures)?;
                if track_expiry {
                    scheduled.extend(expiry_deadlines(table, &held));
                }
                rows.insert(event.iid, held);
            }
            if epoch_eligible {
                labels.extend(statistics_label(&event, visibility.as_ref(), snapshot));
            }
            let held = rows.get_mut(&event.iid).unwrap_or_else(|| unreachable!("inserted above"));
            let put = match &event.operation {
                StoredOperation::Put(stored) => Some(image(defined, &event, stored)?),
                _ => None,
            };
            derive_event(held, &event, put, Some((at, time)), &indexes, &mut delta);
        }
        if track_expiry && let Some(changes) = automatic_expiries.as_deref_mut() {
            let remaining: BTreeSet<_> = rows.values().flat_map(|held| expiry_deadlines(table, held)).collect();
            changes.extend(scheduled.difference(&remaining).cloned().map(|deadline| (deadline, false)));
            changes.extend(remaining.difference(&scheduled).cloned().map(|deadline| (deadline, true)));
        }
        if epoch_eligible {
            let visibility_column = visibility.as_ref().map(|held| held.column.as_str());
            for target in indexes.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. })) {
                if let Some(recorded) = replay {
                    if let Some(places) = recorded.get(&target.key) {
                        consumed.insert(target.key.clone());
                        for (place, edit) in places {
                            if text_erase.is_some_and(|evidence| evidence.covers(&target.key, place)) {
                                return Err(crate::transact::invalid_record());
                            }
                            publish_text_edit(meta, &target.key, place, visibility_column, edit.clone())?;
                        }
                    }
                    continue;
                }
                for (place, changes) in text_source_deltas(at, time, &delta[&target.key], &labels, snapshot, &target.key)? {
                    if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }
                    // The same-cut changes of a place this decision erases at join its correction, at a shared place too.
                    if let TextPublication::Author { erases, .. } = &mut text_publication
                        && let Some(edit) = erases.get_mut(&(target.key.clone(), place.clone()))
                    {
                        edit.changes = changes;
                        continue;
                    }
                    // A place several shards own takes this owner's deltas into its own partial: never a seed recounted
                    // from this owner's rows, which would count again the moved rows the giver's partial still counts
                    // (SHARD-v2 R57 §3.1).
                    let located = super::placer::place_in(snapshot.lineage_keys(), snapshot.placement(table), &place);
                    if index_derive::shared_text_place(meta, &target.key, &place, located) {
                        meta.fold_text_partial(&target.key, &place, rtdb_value::coord::Version(at), &changes)?;
                        continue;
                    }
                    let edit = if meta.current_text_checkpoint(&target.key, &place, visibility_column).is_some() {
                        TextWriteEdit::Advance(changes)
                    } else {
                        if retiring_places.contains(&(table.clone(), place.clone()))
                            || text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, &place))
                        {
                            continue;
                        }
                        let previous = if snapshot.contains_table(table) {
                            histories.place_rows(table, &place)?
                        } else {
                            Vec::new()
                        };
                        let baseline = base.cut();
                        let sources = place_sources(defined, target, &place, baseline, previous, erasures, snapshot, visibility.as_ref())?;
                        TextWriteEdit::Seed { baseline, sources, changes }
                    };
                    if let TextPublication::Author { writes, .. } = &mut text_publication {
                        writes.entry(target.key.clone()).or_default().insert(place.clone(), edit.clone());
                    }
                    publish_text_edit(meta, &target.key, &place, visibility_column, edit)?;
                }
            }
        }
    }
    if replay.is_some_and(|recorded| recorded.len() != consumed.len()) {
        return Err(crate::transact::invalid_record());
    }
    Ok(delta)
}

fn expiry_deadlines<'a>(table: &'a TableRef, held: &'a [Asserted<Image>]) -> impl Iterator<Item = ExpiryDeadline> + 'a {
    held.iter().filter_map(|version| {
        let row = &version.image.row;
        Some(ExpiryDeadline::row(RowAddress { table: table.clone(), row_key: row.key() }, row.expires?))
    })
}

/// The candidate changes of `write`, decided at `at` over the read set `histories` at its basis `base` (SHARD-v2 R40): for every
/// typed table it writes, the image of each version of a written row that was asserted at the basis and the image each put
/// writes, all at `at`; and every table it defines or drops, changed as a whole. With the write's index delta, they are what a
/// reservation's footprint is judged against ([`rtdb_typed::reservation::Check::defer_with_occupancy`]), as the embedded owner judges the
/// effects of its own decision. A version an erase hid at the basis is no image, as every read takes it.
pub fn candidate_changes(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, base: &HeadState,
) -> Result<BTreeMap<TableName, rtdb_typed::submit::TableChanges>> {
    let at_version = rtdb_value::coord::Version(at);
    let mut changes: BTreeMap<TableName, rtdb_typed::submit::TableChanges> = BTreeMap::new();
    let registry = cells::definitions();
    if let Some(batch) = write.tables().get(&registry).and_then(|written| written.batch()) {
        for row in 0..batch.len() {
            let event = batch.view().read_event(row)?;
            let stored = match &event.operation {
                StoredOperation::Put(stored) => Some(stored.clone()),
                _ => histories.history(&registry, event.iid)?.into_iter().find_map(|prior| match prior.operation {
                    StoredOperation::Put(stored) => Some(stored),
                    _ => None,
                }),
            };
            if let Some(stored) = stored {
                let defined = cells::decode_definition(&stored)?;
                changes.entry(defined.def.table.clone()).or_default().wholesale = Some(at_version);
            }
        }
    }
    let definitions = definitions(write, histories)?;
    let snapshot = base.snapshot();
    let erasures = snapshot.lineage_erasures();
    for (table, written) in write.tables() {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        let Some(defined) = definitions.get(&name) else { continue };
        let Some(batch) = written.batch() else { continue };
        let generation = base.meta.table(table).map_or(0, |definition| definition.generation);
        let change = changes.entry(name).or_default();
        let mut seen = BTreeSet::new();
        for row in 0..batch.len() {
            let event = batch.view().read_event(row)?;
            if seen.insert(event.iid) {
                let history = histories.history(table, event.iid)?;
                for prior in asserted(defined, table, generation, &history, erasures)? {
                    change.images.push((at_version, prior.image.row));
                }
            }
            if let StoredOperation::Put(stored) = &event.operation {
                change.images.push((at_version, image(defined, &event, stored)?.row));
            }
        }
    }
    Ok(changes)
}

fn publish_text_edit(
    meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey,
    place: &[u8], visibility: Option<&str>, edit: TextWriteEdit,
) -> Result<()> {
    use rtdb_value::coord::Version;

    let floor = Version(meta.raised_floor().map_or(0, |floor| floor.position));
    let current = meta.current_text_checkpoint(key, place, visibility);
    match edit {
        TextWriteEdit::Advance(changes) => {
            let changed = changes.keys().map(|version| version.iid).collect::<BTreeSet<_>>();
            let previous = current.ok_or_else(crate::transact::invalid_record)?;
            let next = previous.apply_sources(meta.head(), changes, floor)?;
            meta.install_text_epoch_update(key.clone(), place.to_vec(), next, changed);
        }
        TextWriteEdit::Seed { baseline, sources, changes } => {
            if current.is_some() { return Err(crate::transact::invalid_record()); }
            let baseline = PlaceEpochs::from_sources(baseline, visibility, sources)?;
            let baseline = match meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) {
                Some(previous) => previous.with_restored_successor(baseline),
                None => baseline,
            };
            let next = baseline.apply_sources(meta.head(), changes, floor)?;
            meta.install_text_epochs(key.clone(), place.to_vec(), next);
        }
    }
    Ok(())
}

/// The typed storage key an erase addresses, when its effect names a logical place.
pub(crate) fn erased_epoch_place(effect: &crate::transact::Effect) -> Option<(&TableRef, Vec<u8>)> {
    use crate::transact::Effect;
    use rtdb_value::{id::EntityId, place::split_key};

    let (table, id) = match effect {
        Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => (table, id),
        _ => return None,
    };
    TableName::new(&table.schema, &table.table)?;
    let EntityId::Binary(key) = id else { return None };
    let (place, _) = split_key(key)?;
    Some((table, place.to_vec()))
}

/// A masked payload is absent from both the replacement corpus and its retained epoch history.
/// Rebuild at the erase cut from the same before-image and staged writes on writer and replay.
pub(crate) fn republish_erased_corpora(
    write: &StagedWrite, effects: &[crate::transact::Effect], histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    use crate::transact::Effect;
    use rtdb_fold_core::erasure::EraseMark;
    use std::collections::BTreeSet;

    let mut places = BTreeSet::new();
    let mut held = BTreeSet::new();
    for effect in effects.iter().filter(|effect| effect.is_erase()) {
        if let Some((table, place)) = erased_epoch_place(effect) {
            if corrected.is_some_and(|evidence| evidence.covers_place(table, &place)) { continue; }
            // A shared place's partials and published history are never cleared, and its statistics never recounted from
            // this owner's rows: the erased rows' contributions leave the partial of the owner of their cells (SHARD-v2 R57
            // §3.1, R51).
            let located = super::placer::place_in(base.snapshot().lineage_keys(), base.snapshot().placement(table), &place);
            if index_derive::shared_text_table_place(meta, table, &place, located) { continue; }
            if meta.text_checkpoints_at(table, &place).next().is_some() {
                held.insert((table, place.clone()));
            }
            meta.clear_text_place_epochs(table, &place);
            places.insert((table, place));
        } else if let Some(table) = effect.written_table() {
            index_derive::clear_erased_epochs(table, effect, base.snapshot(), histories, meta, corrected)?;
        }
    }
    if places.is_empty() { return Ok(()); }

    let snapshot = base.snapshot();
    let cut = meta.head();
    let mut erasures = snapshot.lineage_erasures().as_ref().clone();
    for (table, iid, ordinal) in write.erases()? {
        erasures.erase_through(&table, iid, EraseMark { time: cut.system_time, version: cut.basis.position(), ordinal });
    }
    for effect in effects {
        if let Effect::EraseVersions { table, iid, versions, .. } = effect {
            for version in versions {
                erasures.erase_version(table, *iid, *version, (cut.system_time, cut.basis.position()));
            }
        }
    }

    let definitions = definitions(write, histories)?;
    for (table, place) in places {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        let Some(defined) = definitions.get(&name) else { continue };
        if defined.def.valid_time { continue; }
        let visibility = meta.visibility(&table).cloned();
        let generation = meta.table(table).map_or(0, |definition| definition.generation);
        let mut targets = index_targets(defined, generation, cut.system_time.0)
            .filter(|target| matches!(target.projection.kind, Kind::Text { .. })).peekable();
        if targets.peek().is_none() { continue; }
        let rows = place_after_erase(table, &place, write, snapshot, histories)?;
        // A placed owner republishes only a place it holds: one it had epochs for or still has rows at. An erase decided
        // over a place another owner holds publishes nothing here (SHARD-v2 ix-stats, R36).
        if !meta.shard_placement().is_absent() && rows.is_empty() && !held.contains(&(table, place.clone())) { continue; }
        for target in targets {
            let epoch = place_corpus(defined, &target, &place, cut, rows.values().cloned(), &erasures, snapshot, visibility.as_ref())?;
            meta.install_text_epochs(target.key, place.clone(), epoch);
        }
    }
    Ok(())
}

fn place_after_erase(
    table: &TableRef, place: &[u8], write: &StagedWrite, snapshot: &Snapshot, histories: &dyn RowHistories,
) -> Result<BTreeMap<Iid, Vec<StoredEvent>>> {
    use rtdb_value::place::split_key;

    let mut rows = BTreeMap::new();
    if snapshot.contains_table(table) {
        for history in histories.place_rows(table, place)? {
            if let Some(first) = history.first() {
                rows.insert(first.iid, history);
            }
        }
    }
    if let Some(batch) = write.tables().get(table).and_then(|written| written.batch()) {
        for ordinal in 0..batch.len() {
            let event = batch.view().read_event(ordinal)?;
            let inserted_here = matches!(&event.operation, StoredOperation::Put(cells)
                if matches!(cells.get(ID), Some(Stored::Binary(key))
                    if split_key(key).is_some_and(|(here, _)| here == place)));
            if inserted_here || rows.contains_key(&event.iid) {
                rows.entry(event.iid).or_default().push(event);
            }
        }
    }
    for history in rows.values_mut() {
        history.sort_unstable_by_key(|event| std::cmp::Reverse(event.header().precedence()));
    }
    Ok(rows)
}

/// Every event `live` holds, in its batches' order.
pub fn live_events(live: &rtdb_fold_persisted::live::LiveTable) -> Result<Vec<StoredEvent>> {
    let mut events = Vec::new();
    for batch in live.batches() {
        for row in 0..batch.len() {
            events.push(batch.view().read_event(row)?);
        }
    }
    Ok(events)
}

/// The typed definitions the definition registry's `events` hold: the newest event of each registry row, where it is a
/// put.
pub fn registry_definitions(events: Vec<StoredEvent>) -> Result<BTreeMap<TableName, Defined>> {
    let mut newest: BTreeMap<Iid, StoredEvent> = BTreeMap::new();
    for event in events {
        let order = |event: &StoredEvent| event.header().precedence();
        if newest.get(&event.iid).is_none_or(|held| order(held) < order(&event)) {
            newest.insert(event.iid, event);
        }
    }
    let mut definitions = BTreeMap::new();
    for event in newest.into_values() {
        if let StoredOperation::Put(stored) = &event.operation {
            let defined = cells::decode_definition(stored)?;
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    Ok(definitions)
}

/// Reads only the place and erasure identity of a stored put. The physical version coordinates are preserved by
/// compaction and fork births, while apply supplies the just-assigned version explicitly.
fn occupancy_posting(event: &StoredEvent, applied_at: Option<u64>) -> Result<Option<SignedEntry>> {
    use rtdb_typed::model::{PLACE, UNITS};

    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let invalid = || Anomaly::from_code(crate::errors::STORED_ROW, "A typed put has malformed place or attachment metadata");
    let Some(Stored::Binary(place)) = stored.get(PLACE) else { return Err(invalid()); };
    let units = match stored.get(UNITS) {
        None => Vec::new(),
        Some(Stored::List(units)) => units.iter().map(|unit| match unit.as_ref() {
            Stored::Binary(unit) => Ok(UnitDigest::of(unit)),
            _ => Err(invalid()),
        }).collect::<Result<Vec<_>>>()?,
        Some(_) => return Err(invalid()),
    };
    let at = applied_at.or_else(|| cells::written_position(stored))
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
        .ok_or_else(invalid)?;
    Ok(Some(occupancy::posting(place, version_of(event), at, units)))
}

/// The entries of one segment's rows alone (`events`, each committed at its own position and system time, applied in
/// commit order), as a filtered fork's birth file holds them: every put asserts its version and every later event of
/// its row retracts what it leaves with no visible valid time.
fn derive_rows(defined: &Defined, generation: u64, cut_time: Timestamp, events: Vec<StoredEvent>) -> Result<IndexDelta> {
    let indexes: Vec<_> = index_targets(defined, generation, cut_time.0).collect();
    derive_events(&indexes, &events, |_| true, |event| retained_image(defined, generation, event))
}

/// A filtered birth materializes the inherited sections from the exact retained events it copies.
pub fn derive_fork_rows(defined: &Defined, generation: u64, cut_time: Timestamp, events: Vec<StoredEvent>) -> Result<IndexDelta> {
    let postings = occupancy_section(&events)?.into_entries();
    let mut sections = derive_rows(defined, generation, cut_time, events)?;
    sections.insert(occupancy::key(defined.def.table.table_ref()), postings);
    Ok(sections)
}

fn occupancy_section(events: &[StoredEvent]) -> Result<Section> {
    let postings = events.iter().filter_map(|event| occupancy_posting(event, None).transpose()).collect::<Result<Vec<_>>>()?;
    Ok(Section::new(postings))
}

/// Reconstruct both signs of each retained commit from the same derivation as apply.
/// The caller supplies complete changed-row histories and reports wholesale
/// invalidations before deriving them. Visibility is applied to an entry's
/// source version even when an invisible replacement caused its retraction.
/// A bounded aggregate observes every signed prefix in its range, including
/// prefixes outside the answer's validity and expiry clocks, and passes no window.
pub fn witness_commits(
    defined: &Defined, generation: u64, events: Vec<StoredEvent>, after: TimedCut,
    valid: Option<rtdb_typed::filter::ValidSelect>, access: RowAccess<'_>, label_column: Option<&str>, footprint: &rtdb_index::witness::DerivedFootprint<SummaryWitness>,
) -> Result<BTreeMap<u64, IndexDelta>> {
    let time = footprint.total_time();
    let live_at = time.map_or(after.system_time, |time| time.frame.live_at);
    let window = valid.map(|valid| {
        let valid = if time.is_some_and(|time| time.frame.moving_valid_time) { rtdb_typed::filter::ValidSelect::All } else { valid };
        valid.section_window()
    });
    let committed = |event: &StoredEvent| crate::transact::db_writer::event_after(event, after);
    if events.iter().filter(|event| committed(event)).any(|event| {
        event.position.is_none_or(|position| u64::try_from(position.transaction.0)
            .map_or(true, |at| at <= after.basis.position()))
    }) {
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    let sections: std::collections::BTreeSet<_> = footprint.sections().collect();
    let indexes: Vec<_> = index_targets(defined, generation, after.system_time.0).filter(|target| sections.contains(&target.key)).collect();
    let admitted: std::collections::BTreeSet<_> = events.iter().filter_map(|event| {
        let StoredOperation::Put(stored) = &event.operation else { return None };
        access.admits_cell(label_column.and_then(|column| stored.get(column))).then(|| version_of(event))
    }).collect();
    let delta = derive_events(&indexes, &events, committed, |event| retained_image(defined, generation, event))?;
    let mut commits = BTreeMap::<u64, IndexDelta>::new();
    for target in indexes {
        let sliced = carries_valid_slices(&target.projection);
        let current_text = matches!(target.projection.kind, Kind::Text { .. }) && !defined.def.valid_time;
        for entry in delta.get(&target.key).into_iter().flatten().filter(|entry| admitted.contains(&entry.version)) {
            if sliced && window.is_some_and(|window| {
                let valid_at_commit = |slice: ValidSlice| {
                    if current_text { slice.from <= entry.time && entry.time < slice.to }
                    else { slice.from < window.to && window.from < slice.to }
                };
                !ValidSlice::split(&entry.key).is_some_and(|(_, slice)| valid_at_commit(slice))
                    || entry.payload.last_chunk::<8>().is_some_and(|expiry| i64::from_be_bytes(*expiry) <= live_at.0)
            })
            {
                continue;
            }
            commits.entry(entry.at).or_default().entry(target.key.clone()).or_default().push(entry.clone());
        }
    }
    Ok(commits)
}

/// One version's contributions absent at its expiry. For a witness, the
/// signed keys and statistics matter and no source identity leaves the judge.
pub fn witness_expiry(defined: &Defined, generation: u64, row: Row, at: u64, time: i64) -> IndexDelta {
    let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
    let image = Image { row, version: VersionId { iid: [0; 16], system_from: time, version: 0, ordinal: 0 } };
    index_targets(defined, generation, time).map(|target| {
        let mut entries = Vec::new();
        signed(&target, (at, time), &image, Sign::Minus, &[slice], true, &mut entries);
        (target.key, entries)
    }).collect()
}

/// The retained put as the typed projection reads it, excluding rows from an earlier table generation.
fn retained_image(defined: &Defined, generation: u64, event: &StoredEvent) -> Result<Option<Image>> {
    match &event.operation {
        StoredOperation::Put(stored) if generation == 0 || cells::written_position(stored).is_some_and(|written| written >= generation) => {
            image(defined, event, stored).map(Some)
        }
        _ => Ok(None),
    }
}

/// The typed store's [`SectionDerivation`] over the tables `definitions` defines at the read: what derives a file's
/// section of one of their indexes again where its stored one is missing or damaged, or where a staged
/// generation has none yet.
pub struct TypedDerivation {
    pub cut_time: Timestamp,
    pub definitions: BTreeMap<TableName, Defined>,
}

impl SectionDerivation for TypedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if occupancy::is_occupancy(key) { return occupancy_section(file); }
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.definitions.get(&name).ok_or_else(missing)?;
        let target = index_targets(defined, key.generation, self.cut_time.0).find(|held| held.key == *key).ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

/// The generation models are held with the definition at the cut for repair and backfill.
pub struct RoutedDerivation {
    pub base: TypedDerivation,
    pub routers: Vec<CommittedRouter>,
}

impl SectionDerivation for RoutedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let Some(router) = self.routers.iter().find(|router| router.key == *key) else {
            return self.base.derive(key, file, histories);
        };
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.base.definitions.get(&name).ok_or_else(missing)?;
        let target = router_target(defined, router, self.base.cut_time.0)?.ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

/// Re-derives a file from the projection that owns the section key at the supplied cut.
struct DatabaseDerivation {
    typed: RoutedDerivation,
    sql: SqlDerivation,
}

impl SectionDerivation for DatabaseDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if self.sql.maintains(key) {
            return self.sql.derive(key, file, histories);
        }
        if let Some(router) = self.typed.routers.iter().find(|router| router.key == *key)
            && let Some((target, class)) = self.sql.router_target(router)?
        {
            return rtdb_fold_persisted::index::sql::derive_target(&target, class, file, histories);
        }
        self.typed.derive(key, file, histories)
    }
}

/// The bytes one read of the definition registry may hold.
const REGISTRY_READ_BYTES: u64 = 64 << 20;

/// The typed store's [`Projections`]: at a head, the definitions the registry holds, and the key of every index they
/// maintain under each table's generation there.
pub struct TypedProjections;

#[async_trait::async_trait]
impl Projections for TypedProjections {
    async fn detached_stages(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<BTreeSet<[u8; 32]>> {
        use rtdb_fold_persisted::persisted::{ReadKey, read_with_limit};

        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(BTreeSet::new()) };
        let registry = cells::definitions();
        let id = cells::definition_id(&name);
        let iid = rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry));
        let cut = head.cut();
        let reads = read_with_limit(head, storage, &BTreeSet::from([ReadKey::Point { table: registry.clone(), iid }]), cut, REGISTRY_READ_BYTES).await?;
        let events = reads.point(&registry, iid)?;
        let current = registry_definitions(events.to_vec())?.remove(&name);
        let mut history = Vec::new();
        for event in events {
            if let StoredOperation::Put(stored) = &event.operation {
                history.push(cells::decode_definition(stored)?);
            }
        }
        Ok(detached_stage_identities(current.as_ref(), &history, cut.system_time))
    }

    async fn maintained(
        &self, head: &HeadState, storage: &Arc<BufferPool>, now: Timestamp, table: &TableRef,
    ) -> Result<Maintained> {
        let cut = head.cut();
        self.maintained_for(head, storage, cut, now.max(cut.system_time), Some(table)).await
    }
}

fn detached_stage_identities(
    current: Option<&Defined>, history: &[Defined], now: Timestamp,
) -> BTreeSet<[u8; 32]> {
    use rtdb_typed::index_projection::{clearance_keys, staged_projections};

    let mut protected = BTreeSet::new();
    if let Some(current) = current {
        // The ordered decision must remove the lease before its files can retire.
        for stage in &current.staged {
            protected.extend(staged_projections(&current.def, stage).map(|p| p.identity()));
        }
    }

    let mut candidates = BTreeSet::new();
    for defined in history {
        protected.extend(section_keys(&defined.def, 0).map(|(.., key)| key.identity));
        protected.extend(clearance_keys(&defined.def, 0).map(|key| key.identity));
        for stage in defined.staged.iter().filter(|stage| stage.expires_at_micros <= now.0) {
            candidates.extend(staged_projections(&defined.def, stage).map(|p| p.identity()));
        }
    }
    candidates.difference(&protected).copied().collect()
}

impl TypedProjections {
    /// A retirement planned at a catalog root must still be safe at the writer's ordering point.
    pub async fn check_section_publication(
        &self, head: &HeadState, storage: &Arc<BufferPool>, record: &rtdb_fold_persisted::catalog::PublishRecord,
    ) -> Result<()> {
        use rtdb_fold_persisted::catalog::Retirement;
        use rtdb_value::error::{ConflictKind, Kind};

        let retired: BTreeSet<_> = record.retirements().iter().filter_map(|retirement| match retirement {
            Retirement::File(name) => Some(*name),
            Retirement::Version { .. } => None,
        }).collect();
        let backfill = record.index_backfill();
        let added: BTreeSet<_> = record.wire().outputs.iter().flat_map(|file| file.index_objects())
            .map(|(identity, _)| identity).collect();
        if retired.is_empty() && added.is_empty() && backfill.is_none() { return Ok(()); }
        let Ok(table) = head.catalog().published_table(record) else { return Ok(()) };
        let moved = || Anomaly::from_code(Kind::Conflict(ConflictKind::PublicationMoved).code(),
            "Index section publication no longer matches the ordered table definition");
        if let Some((identity, generation)) = backfill {
            let maintained = self.maintained(head, storage, head.cut().system_time, table).await?;
            if !maintained.keys.iter().any(|key| key.identity == identity && key.generation == generation) {
                return Err(moved());
            }
        }
        let retiring: BTreeSet<_> = if retired.is_empty() {
            BTreeSet::new()
        } else {
            let tries = head.catalog().tries(table).await?;
            tries.files().iter().flat_map(|file| file.descriptor.index_objects())
                .filter_map(|(identity, name)| retired.contains(&name).then_some(identity)).collect()
        };
        if !retiring.is_empty() || !added.is_empty() {
            let detached = self.detached_stages(head, storage, table).await?;
            if !retiring.is_subset(&detached) || !added.is_disjoint(&detached) {
                return Err(moved());
            }
        }
        Ok(())
    }

    /// Open the exact owner summaries from the admitted root's existing signed sections before serving decisions.
    pub async fn restore_total_clearance(
        &self, head: &HeadState, storage: &Arc<BufferPool>, budget: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<HeadState> {
        self.open_total_clearance(head, storage, budget, rtdb_format::log_record::shard::ShardId::HOME, None).await
    }

    /// Open a shard checkpoint before its tail is replayed (R85).
    pub async fn restore_owner_total_clearance(
        &self, head: &HeadState, storage: &Arc<BufferPool>, budget: &Arc<rtdb_budget::memory::MemoryBudget>,
        owner: rtdb_format::log_record::shard::ShardId,
    ) -> Result<HeadState> {
        self.open_total_clearance(head, storage, budget, owner, None).await
    }

    /// Reopen the authoritative sections after replaying an adoption or composing a merge.
    /// The receiver's checkpoint lists the signed files and an uncheckpointed adoption supplies its own copied tail.
    pub async fn restore_adopted_total_clearance(
        &self, head: &HeadState, storage: &Arc<BufferPool>, budget: &Arc<rtdb_budget::memory::MemoryBudget>,
        owner: rtdb_format::log_record::shard::ShardId, place: rtdb_value::coord::Version,
    ) -> Result<HeadState> {
        self.open_total_clearance(head, storage, budget, owner, Some(place)).await
    }

    async fn open_total_clearance(
        &self, head: &HeadState, storage: &Arc<BufferPool>, budget: &Arc<rtdb_budget::memory::MemoryBudget>,
        owner: rtdb_format::log_record::shard::ShardId, adopted: Option<rtdb_value::coord::Version>,
    ) -> Result<HeadState> {
        use crate::transact::{Owns, OwnedBy, RowCell, db_writer::whole_table};
        use rtdb_index::total::clearance::ClearanceIndex;
        use rtdb_typed::index_projection::clearance_keys;

        let registry = cells::definitions();
        let cut = head.cut();
        let mut keys = BTreeSet::new();
        if head.snapshot().contains_table(&registry) {
            let reads = rtdb_fold_persisted::persisted::read_with_limit(
                head, storage, &BTreeSet::from([whole_table(&registry)]), cut, REGISTRY_READ_BYTES,
            ).await?;
            let definitions = registry_definitions(reads.catalog_rows(&registry)?.into_iter().flatten().collect())?;
            keys.extend(definitions.values().flat_map(|defined| {
                let table = defined.def.table.table_ref();
                head.meta.table(&table).filter(|table| !table.dropped)
                    .into_iter().flat_map(move |table| clearance_keys(&defined.def, table.generation))
            }).filter(|key| adopted.is_some() || head.meta.maintained_total_clearance().section(key).is_none()));
        }
        let pending = head.catalog().pending_merges().keys().copied();
        let mut meta = head.meta.as_ref().clone();
        if keys.is_empty() && adopted.is_none() && head.catalog().pending_merges().is_empty() {
            return Ok(head.clone());
        }
        let tables: Vec<_> = keys.iter().map(|key| key.table.clone()).collect::<BTreeSet<_>>().into_iter().collect();
        let head = head.make_resident(&tables).await?;
        let mut image = if adopted.is_some() { ClearanceIndex::default() } else { meta.maintained_total_clearance().clone() };
        for key in keys {
            let section = rtdb_fold_persisted::index::materialize_total_clearance(
                head.snapshot(), storage, &key, cut.basis.position(), budget,
            ).await?;
            image.install(key, section);
        }
        if !meta.shard_placement().is_absent() {
            let owns = OwnedBy { placement: meta.shard_placement(), shard: owner };
            image.split_off(|key, iid| {
                let cell = if head.snapshot().placement(&key.table).is_home() {
                    RowCell::Home
                } else {
                    RowCell::At(rtdb_value::id::Iid(iid).cell())
                };
                !owns.cell(cell)
            })?;
        }
        meta.record_total_clearance(image, None);
        for place in pending {
            meta.owe_total_clearance(place.0);
        }
        if let Some(place) = adopted {
            meta.complete_total_clearance_reception(place.0);
        }
        Ok(head.with_meta(std::sync::Arc::new(meta)))
    }

    /// The indexes `head` maintains as the definitions stood at `cut` (SHARD-v2 ix-cut): the registry, the committed
    /// routers and each table's generation are read at `cut` and its system time, never at the head's, so a definition
    /// changed after the cut cannot reach a section's derivation. `maintained` is this at the head's own cut.
    pub async fn maintained_at(&self, head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_value::coord::TimedCut) -> Result<Maintained> {
        self.maintained_for(head, storage, cut, cut.system_time, None).await
    }

    async fn maintained_for(
        &self, head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_value::coord::TimedCut,
        lease_time: Timestamp, table: Option<&TableRef>,
    ) -> Result<Maintained> {
        use crate::transact::db_writer::whole_table;
        use rtdb_fold_persisted::persisted::ReadKey;
        let registry = cells::definitions();
        let router_tables = [router_generations_table(), router_models_table()];
        let point = table.and_then(|table| TableName::new(&table.schema, &table.table)).map(|table| {
            let id = cells::definition_id(&table);
            rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry))
        });
        let mut keys = BTreeSet::new();
        match (table, point) {
            (None, _) => { keys.insert(whole_table(&registry)); }
            (Some(_), Some(iid)) => { keys.insert(ReadKey::Point { table: registry.clone(), iid }); }
            (Some(_), None) => {}
        }
        let routed = head.snapshot().contains_table(&router_tables[0]);
        if routed { keys.extend(router_tables.iter().map(whole_table)); }
        let reads = rtdb_fold_persisted::persisted::read_with_limit(head, storage, &keys, cut, REGISTRY_READ_BYTES).await?;
        let definitions = match (table, point) {
            (_, Some(iid)) => registry_definitions(reads.point(&registry, iid)?.to_vec())?,
            (None, None) => registry_definitions(reads.catalog_rows(&registry)?.into_iter().flatten().collect())?,
            (Some(_), None) => BTreeMap::new(),
        };
        let routers = if routed {
            committed_routers(&reads.catalog_rows(&router_tables[0])?, &reads.catalog_rows(&router_tables[1])?, head.snapshot())?
        } else { Vec::new() };
        let time = cut.system_time;
        let mut keys: Vec<_> = definitions.values().flat_map(|defined| {
            let table = defined.def.table.table_ref();
            let generation = head.meta.definition_at_version(&table, cut.basis.version()).map_or(0, |definition| definition.generation);
            std::iter::once(occupancy::key(table))
                .chain(maintained_keys(defined, generation, lease_time.0).map(|(.., key)| key)).collect::<Vec<_>>()
        }).collect();
        for router in &routers {
            let scope = &router.generation.id().scope;
            let Some(name) = TableName::new(&scope.table.schema, &scope.table.table) else { continue };
            let Some(defined) = definitions.get(&name) else { continue };
            if head.meta.definition_at_version(&scope.table, cut.basis.version()).is_some_and(|definition| definition.generation == scope.table_generation)
                && router_target(defined, router, lease_time.0)?.is_some()
            {
                keys.push(router.key.clone());
            }
        }
        // The SQL declarations resolve here beside the typed definitions, at the same cut: one resolution path.
        let declarations = rtdb_fold_persisted::index::declarations_at(&head.meta, cut.basis.version());
        let sql = SqlDerivation::at(&head.meta, head.snapshot(), cut.basis.version(), lease_time, table)?;
        keys.extend(sql.keys().cloned());
        for router in &routers {
            if sql.router_target(router)?.is_some() {
                keys.push(router.key.clone());
            }
        }
        keys.retain(|key| table.is_none_or(|table| &key.table == table));
        let typed = RoutedDerivation { base: TypedDerivation { cut_time: time, definitions }, routers };
        Ok(Maintained { keys, derivation: Box::new(DatabaseDerivation { typed, sql }), declarations })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_index::derive::entry_row;
    use rtdb_index::ranked_sections::RankedSectionsAtPlace;
    use rtdb_index::section::{EraseMask, IndexRead, Section};
    use rtdb_typed::{index_projection::section_key, query::Staged, text::{RankedText, TextRead}};
    use rtdb_value::{position::TxId, time::EventPosition, timestamp::Timestamp};

    use super::*;
    use rtdb_typed::{seek::ordered_prefix, model::{ColumnDef, ColumnType, IndexDef, ValidTime, Value}};

    fn rank_text<'r>(
        text: &TextRead<'_>, partitions: &[(&BTreeSet<Vec<u8>>, IndexRead<'_>)],
        staged: &Staged, additions: impl Iterator<Item = &'r Row>,
    ) -> RankedText<'r> {
        let sources: Vec<_> = partitions.iter().enumerate().flat_map(|(partition, (places, sections))| {
            places.iter().map(move |place| (partition, RankedSectionsAtPlace { place, sections: *sections }))
        }).collect();
        let corpus = text.combine_statistics(
            sources.iter().map(|(_, source)| text.statistics(source, staged)), additions, "part",
        );
        let mut hits = Vec::new();
        for (partition, source) in sources {
            hits.extend(text.score(&source, &corpus, staged, partition).unwrap());
        }
        text.finish(corpus, hits)
    }

    fn parts() -> Defined {
        Defined::fresh(TableDef {
            table: TableName::new("app", "parts").unwrap(),
            columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_time: false,
            expires: false,
            place_by: None,
        })
    }

    #[test]
    fn only_a_detached_stage_without_a_retained_active_definition_can_retire() {
        let active = parts();
        let mut unattached = active.clone();
        let index = unattached.def.indexes.pop().unwrap();
        let mut held = unattached.clone();
        held.staged.push(rtdb_typed::model::StagedIndex {
            index, added_columns: Vec::new(), target_expires: false, owner: b"first".to_vec(),
            expires_at_micros: 10,
        });
        let history = std::slice::from_ref(&held);
        let (_, _, key) = section_keys(&active.def, 0).next().unwrap();
        assert!(detached_stage_identities(Some(&unattached), history, Timestamp(9)).is_empty());
        assert!(detached_stage_identities(Some(&held), history, Timestamp(10)).is_empty());
        assert_eq!(detached_stage_identities(Some(&unattached), history, Timestamp(10)), [key.identity].into());
        let mut renewed = held.clone();
        renewed.staged[0].expires_at_micros = 20;
        assert!(detached_stage_identities(Some(&renewed), history, Timestamp(10)).is_empty());
        assert!(detached_stage_identities(Some(&unattached), &[held, active], Timestamp(10)).is_empty());
    }

    fn row(id: &[u8], part: &[u8]) -> Row {
        Row {
            id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: [("part".to_owned(), Value::Binary(part.to_vec()))].into(),
        }
    }

    fn event(iid: u8, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), origin: None, key_check: None, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(at * 10), commit_position: 0, valid_time: Interval::ALL, operation,
            recency: None,
        }
    }

    fn put(iid: u8, at: i64, version: &Row) -> StoredEvent {
        let mut stored = cells::cells(version).unwrap();
        stored.insert(ID.to_owned(), Stored::Binary(version.key()));
        event(iid, at, StoredOperation::Put(stored))
    }

    fn hits(sections: &[Section], cut: u64, part: &[u8]) -> Vec<Vec<u8>> {
        let mask = EraseMask::default();
        let range = ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap();
        IndexRead::new(sections, cut, &mask).scan(&range).into_iter()
            .map(|entry| entry_row(&entry.key, 1).unwrap()).collect()
    }

    #[test]
    fn retained_occupancy_materializes_the_filtered_fork_including_deleted_places() {
        let defined = parts();
        let key = occupancy::key(defined.def.table.table_ref());
        let mut ancestor = row(b"prior", b"p");
        ancestor.place = b"inherited".to_vec();
        let inherited = derive_fork_rows(&defined, 0, Timestamp(20), vec![
            put(1, 1, &ancestor), event(1, 2, StoredOperation::Delete),
        ]).unwrap().remove(&key).unwrap();
        let mut child = row(b"next", b"p");
        child.place = b"own".to_vec();
        let sections = [Section::new(inherited), occupancy_section(&[put(2, 4, &child)]).unwrap()];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 4, &mask);
        let places = occupancy::extents(&read, &occupancy::after(None), 0).map(|extent| extent.unwrap().place).collect::<Vec<_>>();
        assert_eq!(places, [b"inherited".to_vec(), b"own".to_vec()]);
    }

    #[test]
    fn a_row_s_versions_assert_their_entries_and_each_retracts_the_one_it_ends() {
        let defined = parts();
        let (first, second) = (row(b"r", b"a"), row(b"r", b"b"));
        let events = vec![put(1, 2, &second), put(1, 1, &first), put(2, 3, &row(b"s", b"a")), event(2, 4, StoredOperation::Delete)];
        let derived = derive_rows(&defined, 0, Timestamp(10), events).unwrap();
        let (key, entries) = derived.into_iter().next().unwrap();
        assert_eq!(key, section_key(&defined.def, "by_part", 0).unwrap());
        let sections = [Section::new(entries)];
        assert_eq!(hits(&sections, 1, b"a"), [first.key()]);
        assert!(hits(&sections, 2, b"a").is_empty(), "the second version retracts the first's entry");
        assert_eq!(hits(&sections, 2, b"b"), [second.key()]);
        assert_eq!(hits(&sections, 3, b"a"), [row(b"s", b"a").key()]);
        assert!(hits(&sections, 4, b"a").is_empty(), "a delete retracts the entry of the version it ends");
    }

    #[test]
    fn a_file_s_section_derived_again_from_its_rows_and_their_histories_equals_the_one_written_at_apply() {
        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let (first, second, other) = (row(b"r", b"a"), row(b"r", b"b"), row(b"s", b"a"));
        let older = vec![put(1, 1, &first), put(2, 3, &other)];
        let newer = vec![put(1, 2, &second), event(2, 4, StoredOperation::Delete)];
        let written = derive_rows(&defined, 0, Timestamp(10), [older.clone(), newer.clone()].concat()).unwrap().remove(&key).unwrap();
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
        for event in [older.clone(), newer.clone()].concat() { histories.entry(event.iid).or_default().insert(0, event); }
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) };
        let parts = [derivation.derive(&key, &older, &histories).unwrap(), derivation.derive(&key, &newer, &histories).unwrap()];
        assert_eq!(Section::new(parts.iter().flat_map(|part| part.entries().to_vec()).collect()), Section::new(written.clone()));
        assert!(parts[1].entries().iter().any(|entry| entry.sign == rtdb_index::section::Sign::Minus),
            "the newer file retracts the versions its events end, though they lie in the older file");
        for cut in 1..=4 {
            assert_eq!(hits(&parts, cut, b"a"), hits(&[Section::new(written.clone())], cut, b"a"));
        }
        let unknown = SectionKey { identity: [9; 32], ..key };
        assert!(derivation.derive(&unknown, &older, &histories).is_err(), "a key naming no index of the table derives nothing");
    }

    #[test]
    fn file_repair_preserves_slices_retracted_from_a_version_in_another_file() {
        use rtdb_index::section::ScanDirection;
        use rtdb_value::time::TemporalBounds;

        let mut defined = parts();
        defined.def.valid_time = true;
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let mut older = put(1, 1, &row(b"r", b"a"));
        older.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut newer = put(1, 2, &row(b"r", b"b"));
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let histories = BTreeMap::from([(older.iid, vec![newer.clone(), older.clone()])]);
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) };
        let sections = [
            derivation.derive(&key, std::slice::from_ref(&older), &histories).unwrap(),
            derivation.derive(&key, std::slice::from_ref(&newer), &histories).unwrap(),
        ];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 2, &mask);
        let range = rtdb_value::index_key::prefix_range(rtdb_value::index_key::ordered_place(b"home"));
        let versions = |system_from, valid_from| {
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system_from, system_from + 1).unwrap(),
                valid_time: Interval::from_micros(valid_from, valid_from + 1).unwrap(),
            };
            read.entries_bitemporal(&range, ScanDirection::Forward, bounds, 20)
                .map(|entry| entry.version).collect::<Vec<_>>()
        };
        assert_eq!(versions(10, 15), [version_of(&older)]);
        assert_eq!(versions(20, 15), [version_of(&newer)]);
        assert_eq!(versions(20, 5), [version_of(&older)]);
        assert_eq!(versions(20, 25), [version_of(&older)]);
    }

    #[test]
    fn the_ordered_and_text_projections_are_maintained_with_distinct_keys() {
        let mut defined = parts();
        defined.def.indexes.push(IndexDef {
            name: "by_text".to_owned(),
            kind: IndexKind::Text { column: "part".to_owned(), analyzer: Default::default(), filter_fields: Vec::new() },
        });
        assert_eq!(section_keys(&defined.def, 7).map(|(name, ..)| name).collect::<Vec<_>>(), ["by_part", "by_text"]);
        assert_ne!(section_key(&defined.def, "by_text", 7), section_key(&defined.def, "by_part", 7));
        assert_eq!(section_key(&defined.def, "by_part", 7).unwrap().generation, 7);
    }

    #[test]
    fn total_retractions_preserve_the_valid_fragments_and_respect_expiry_and_erase() {
        use rtdb_typed::filter::ValidSelect;
        use rtdb_index::total;

        let mut defined = parts();
        defined.def.valid_time = true;
        defined.def.expires = true;
        defined.def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Total { group_by: vec!["part".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, };
        let mut original = row(b"a", b"one");
        original.columns.insert("amount".into(), Value::Int64(7));
        let mut overwrite = original.clone();
        overwrite.columns.insert("amount".into(), Value::Int64(11));
        overwrite.expires = Some(25);
        let mut before = put(1, 1, &original);
        before.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut after = put(1, 2, &overwrite);
        after.valid_time = Interval::from_micros(10, 20).unwrap();
        let erased = EraseMask::new([version_of(&before)]);
        let mask = EraseMask::default();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![before, after]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let ranges = [ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()];
        let total = |cut, valid: ValidSelect, now, mask| {
            total::answer(&IndexRead::new(&sections, cut, mask), &ranges, valid.section_window(), now, 1, total::Overflow::Refuse).unwrap()
        };
        assert_eq!(total(1, ValidSelect::All, 10, &mask), total::Total { count: 1, sums: vec![7] });
        assert_eq!(total(2, ValidSelect::All, 20, &mask), total::Total { count: 3, sums: vec![25] });
        assert_eq!(total(2, ValidSelect::At(15), 20, &mask), total::Total { count: 1, sums: vec![11] });
        assert_eq!(total(2, ValidSelect::All, 25, &mask), total::Total { count: 2, sums: vec![14] });
        assert_eq!(total(2, ValidSelect::All, 20, &erased), total::Total { count: 1, sums: vec![11] });
    }

    #[test]
    fn typed_text_replays_the_ordered_source_transition_under_an_ahead_erase_mask() -> Result<()> {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_value::{coord::{Cut, Version}, schema::Framed};

        struct Histories { definition: StoredEvent, previous: Option<StoredEvent> }

        impl RowHistories for Histories {
            fn history(&self, _: &TableRef, _: Iid) -> Result<Vec<StoredEvent>> {
                Ok(self.previous.iter().cloned().collect())
            }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<Vec<StoredEvent>>> {
                panic!("an already seeded place has no bootstrap read")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<Vec<StoredEvent>>> {
                Ok(vec![vec![self.definition.clone()]])
            }

            fn clearance_seed(&self, key: &SectionKey) -> Result<rtdb_index::total::clearance::ClearanceSection> {
                Err(rtdb_fold_persisted::index::section_missing(&key.table))
            }
        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let base = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let image = |text| {
            let mut row = row(b"a", b"");
            row.columns.insert("part".into(), Value::Utf8(text));
            row
        };
        let mut buf = TransactionBuffer::new(base.snapshot().clone(), crate::transact::db_writer::tx_key(now)?, memory)?;
        let StoredOperation::Put(stored) = put(1, 3, &image("one two three four".into())).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let event_now = write.tables()[&table].batch().unwrap().view().read_event(0)?;
        let mut previous = put(1, 1, &image("zero".into()));
        previous.iid = event_now.iid;
        let checkpoint = place_corpus(
            &defined, &target, b"home", before, [vec![previous.clone()]], base.snapshot().lineage_erasures(), base.snapshot(), None,
        )?;
        let mut base_meta = (*base.meta).clone();
        base_meta.install_text_epochs(key.clone(), b"home".to_vec(), checkpoint);
        let base = base.with_meta(Arc::new(base_meta));
        let definition = event(2, 1, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let histories = Histories { definition: definition.clone(), previous: Some(previous.clone()) };
        let mut captured = TextWriteProjections::new();
        let mut sql = SqlTextWriteProjections::new();
        let mut retiring = TextEraseSources::new();
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &histories, &base, &mut decided, None, TextPublication::Author {
            writes: &mut captured, sql: &mut sql, erases: &mut retiring,
        }, None)?;
        let encoded = Framed::encode(&TextWriteUpdates::new(now, captured, sql)?)?.into_untyped();
        let evidence = encoded.decode()?;

        let mut masks = LineageErasures::default();
        masks.erase_version(&table, previous.iid, EraseMark { time: previous.system_from, version: previous.header().version().transaction_version().0, ordinal: previous.header().ordinal() }, (Timestamp(40), 0));
        let masked = base.with_lineage_erasures(Arc::new(masks));
        let mut replayed = masked.meta.advance(now)?;
        let missing = Histories { definition, previous: None };
        derive_write(&write, 3, &missing, &masked, &mut replayed, None, TextPublication::Replay(&evidence), None)?;
        let stats = |head: &rtdb_fold_persisted::history::DbHead| {
            head.text_epochs(&key, b"home").unwrap().statistics(Version(3), &[]).unwrap()
        };
        assert_eq!(stats(&decided), stats(&replayed));
        let (_, updated) = stats(&replayed);
        assert_eq!((updated.documents, updated.length), (1, 4));
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, the double count (#2): an owner that holds a partial of a place, and no set, folds a write's deltas
    /// into its partial and never seeds a set from its own rows: `place_rows` is never read. GUESSED fixtures (unrun): the
    /// partial is installed directly, as a receiver of moved rows holds one after a delete of a moved row.
    #[test]
    fn a_shared_place_s_write_folds_into_the_owner_s_partial_and_recounts_nothing() -> Result<()> {
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_value::coord::{Cut, Version};

        struct Histories { definition: StoredEvent }

        impl RowHistories for Histories {
            fn history(&self, _: &TableRef, _: Iid) -> Result<Vec<StoredEvent>> { Ok(Vec::new()) }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<Vec<StoredEvent>>> {
                panic!("an owner of a shared place never recounts its rows")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<Vec<StoredEvent>>> {
                Ok(vec![vec![self.definition.clone()]])
            }

            fn clearance_seed(&self, key: &SectionKey) -> Result<rtdb_index::total::clearance::ClearanceSection> {
                Err(rtdb_fold_persisted::index::section_missing(&key.table))
            }
        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut genesis = rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?;
        // The receiver's partial after a delete of a moved row the giver still counts: one document below zero.
        let moved = rtdb_index::projection::VersionId { iid: [9; 16], system_from: 1, version: 0, ordinal: 1 };
        let retracted = (None, PartitionDelta {
            corpus: CorpusDelta { documents: -1, length: -2, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        genesis.fold_text_partial(&key, b"home", Version(2), &BTreeMap::from([(moved, retracted)]))?;
        let base = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), genesis, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let mut image = row(b"a", b"");
        image.columns.insert("part".into(), Value::Utf8("one two".into()));
        let mut buf = TransactionBuffer::new(base.snapshot().clone(), crate::transact::db_writer::tx_key(now)?, memory)?;
        let StoredOperation::Put(stored) = put(1, 3, &image).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let definition = event(2, 1, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &Histories { definition }, &base, &mut decided, None, TextPublication::Derived, None)?;
        // Guessed fixture (unrun): the owner's share is read only as the sum of its partials, never one partial on its own.
        assert!(decided.holds_text_partials(&key, b"home"), "the owner keeps the place as partials");
        let sum = decided.text_partial_sum(&key, b"home")?;
        assert_eq!(sum.values().map(|delta| delta.corpus.documents).sum::<i128>(), 0, "the new row's +1 folds into the partial beside the moved row's -1");
        assert!(decided.text_epochs(&key, b"home").is_none(), "no set is seeded from the owner's rows");
        Ok(())
    }

    #[test]
    fn text_epoch_rebuild_excludes_the_erased_version_and_its_terms() {
        use rtdb_value::{coord::{Cut, Version}, timestamp::Timestamp};

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let row_with = |id: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let erased = put(1, 1, &row_with(b"first", "private"));
        let kept = put(2, 2, &row_with(b"second", "public"));
        let target = index_targets(&defined, 0, 10).next().unwrap();
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(budget), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let snapshot = head.snapshot();
        let terms = [b"private".as_slice(), b"public".as_slice()].map(|term| {
            snapshot.lineage_keys().text_statistics_term(&target.key.identity, b"home", term)
        });
        let mut masks = LineageErasures::default();
        masks.erase_version(&target.key.table, erased.iid, rtdb_fold_core::erasure::EraseMark {
            time: erased.system_from, version: erased.header().version().transaction_version().0, ordinal: erased.header().ordinal(),
        }, (Timestamp(30), 3));
        let histories = [vec![erased], vec![kept]];
        let rebuilt = place_corpus(&defined, &target, b"home", TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(30),
        }, histories, &masks, snapshot, None).unwrap();
        assert!(rebuilt.select(Version(2), 0, Some([None]), &terms, 1).unwrap().is_none());
        let selection = rebuilt.select(Version(3), 0, Some([None]), &terms, 1).unwrap().unwrap();
        assert_eq!(selection.statistics.documents, 1);
        assert_eq!(selection.rare, vec![rtdb_index::text::epochs::RareTerm::Exact; 2]);
    }

    #[test]
    fn text_retractions_respect_valid_slices_expiry_and_erase_masks() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::try_from("english_stop".to_owned()).unwrap();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() };
        defined.def.valid_time = true;
        defined.def.expires = true;
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("The foxes run".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("Owls wait".to_owned()));
        update.expires = Some(25);
        let older = put(1, 1, &original);
        let mut newer = put(1, 2, &update);
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![newer, older.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let places = [b"home".to_vec()].into();
        let staged = Staged::default();
        let hits = |cut, valid, now, query, mask: &EraseMask| {
            let text = TextRead::new(analyzer, query, &ValidSelect::At(valid), now).unwrap();
            rank_text(&text, &[(&places, IndexRead::new(&sections, cut, mask))], &staged, staged.additions(now)).hits
        };
        let unmasked = EraseMask::default();
        assert!(matches!(hits(1, 15, 20, "FOX", &unmasked)[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&older)));
        assert!(hits(2, 15, 20, "fox", &unmasked).is_empty());
        assert_eq!(hits(2, 5, 20, "fox", &unmasked).len(), 1);
        assert_eq!(hits(2, 15, 24, "owl", &unmasked).len(), 1);
        assert!(hits(2, 15, 25, "owl", &unmasked).is_empty());
        assert!(hits(2, 5, 25, "fox", &EraseMask::new([version_of(&older)])).is_empty());
    }

    #[test]
    fn text_partial_retractions_cancel_by_key_and_version_in_compaction() {
        use rtdb_index::section::Sign;
        use rtdb_typed::model::TextAnalyzer;

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer: TextAnalyzer::default(), filter_fields: Vec::new() };
        defined.def.valid_time = true;
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("foxes run".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("owls wait".to_owned()));
        let older = put(1, 1, &original);
        let mut newer = put(1, 2, &update);
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![newer, older.clone()]).unwrap().into_values().next().unwrap();
        let merged = Section::merge([Section::new(entries)], i64::MAX).unwrap();
        assert!(merged.entries().iter().all(|entry| entry.sign == Sign::Plus));
        assert!(merged.entries().iter().any(|entry| entry.version == version_of(&older)));
    }

    #[test]
    fn text_combines_partition_statistics_before_ranking_any_postings() {
        use rtdb_typed::{filter::{Column, Compare, Filter, ValidSelect}, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        let fields = vec!["part".to_owned()];
        let uncovered = IndexDef {
            name: "by_part".to_owned(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() },
        };
        let covered = IndexDef {
            name: uncovered.name.clone(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: fields.clone() },
        };
        assert_ne!(projection(&defined.def, &uncovered, &[]).unwrap().identity(), projection(&defined.def, &covered, &[]).unwrap().identity());
        defined.def.indexes[0] = covered;
        let doc = |iid, id: &[u8], place: &[u8], text: &str| {
            let mut document = row(id, b"");
            document.place = place.to_vec();
            document.columns.insert("part".to_owned(), Value::Utf8(text.to_owned()));
            put(iid, 1, &document)
        };
        let left = doc(1, b"a", b"left", "fox");
        let right = doc(2, b"b", b"right", "fox owl");
        let corpus = doc(3, b"c", b"right", "owl owl owl");
        let derive = |events| {
            let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
            Section::new(entries)
        };
        let left_sections = [derive(vec![left.clone()])];
        let right_sections = [derive(vec![right.clone(), corpus.clone(), event(3, 2, StoredOperation::Delete)])];
        let joined = [left_sections[0].clone(), right_sections[0].clone()];
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let left_places = [b"left".to_vec()].into();
        let right_places = [b"right".to_vec()].into();
        let both_places = [b"left".to_vec(), b"right".to_vec()].into();
        let staged = Staged::default();
        let mask = EraseMask::default();
        for cut in [1, 2] {
            use rtdb_index::ranked_sections::RankedSectionsAtPlace;

            let left_source = RankedSectionsAtPlace { place: b"left", sections: IndexRead::new(&left_sections, cut, &mask) };
            let right_source = RankedSectionsAtPlace { place: b"right", sections: IndexRead::new(&right_sections, cut, &mask) };
            let left_statistics = text.statistics(&left_source, &staged);
            let right_statistics = text.statistics(&right_source, &staged);
            assert_eq!(left_statistics.documents, 1);
            assert_eq!(right_statistics.documents, if cut == 1 { 2 } else { 1 });
            assert_eq!(right_statistics.frequencies, [1]);
            let statistics = text.combine_statistics([left_statistics, right_statistics], staged.additions(10), "part");
            let mut scored = text.score(&left_source, &statistics, &staged, 0).unwrap();
            scored.extend(text.score(&right_source, &statistics, &staged, 1).unwrap());
            let hits = text.finish(statistics, scored).hits;
            let single = rank_text(&text, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).hits;
            assert!(matches!(hits[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&left)));
            assert!(matches!(hits[1].document, Document::Stored { version, partition: 1, .. } if version == version_of(&right)));
            assert_eq!(hits.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>(),
                single.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>());
            let (n, avg) = if cut == 1 { (3.0_f64, 2.0) } else { (2.0, 1.5) };
            let expected = (1.0 + (n - 2.0 + 0.5) / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / avg));
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
            let filter = Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Utf8("fox".into()) };
            let filtered = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap().with_filter(&fields, Some(&filter));
            let filtered = rank_text(&filtered, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).hits;
            assert_eq!(filtered.len(), 1);
            assert!(matches!(filtered[0].document, Document::Stored { version, .. } if version == version_of(&left)));
            assert_eq!(filtered[0].score, hits[0].score);
        }
        let admitted = [version_of(&right)].into();
        for valid in [ValidSelect::All, ValidSelect::At(0)] {
            let text = TextRead::new(analyzer, "fox", &valid, 10).unwrap();
            let hits = rank_text(&text, &[
                (&left_places, IndexRead::new(&left_sections, 1, &mask)),
                (&right_places, IndexRead::new(&right_sections, 1, &mask).with_admitted_versions(Some(&admitted))),
            ], &staged, staged.additions(10)).hits;
            let expected = (1.0_f64 + 0.5 / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 1.5));
            assert_eq!(hits.len(), 2);
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn learned_router_sections_share_signed_replay_and_repair_at_one_place() {
        use rtdb_index::{generation::{RouterGeneration, RouterScope, router_section_identity}, router::RouterModel};
        use rtdb_value::coord::Version;
        use rtdb_typed::model::F32;

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace };
        let projection = section_key(&defined.def, "by_part", 0).unwrap();
        let scope = RouterScope {
            table: projection.table.clone(), projection: projection.identity, table_generation: 0, place: b"home".to_vec(),
        };
        let training: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let model = RouterModel::train(2, &training.iter().map(|point| point.as_slice()).collect::<Vec<_>>()).unwrap().unwrap();
        let key = SectionKey { identity: router_section_identity(Iid([4; 16])), ..projection };
        let router = CommittedRouter { generation: RouterGeneration::staged(scope, Version(8)), model, calibration: None, calibrated_in: None, lifecycle_time: Timestamp(8), key: key.clone() };
        let vector = |id, place: &[u8], side| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(side)]));
            row
        };
        let old = put(1, 1, &vector(b"a", b"home", -40.0));
        let new = put(1, 2, &vector(b"a", b"home", 40.0));
        let elsewhere = put(2, 1, &vector(b"b", b"annex", 50.0));
        let target = router_target(&defined, &router, 10).unwrap().unwrap();
        let events = vec![new.clone(), old.clone(), elsewhere.clone()];
        let signed = derive_events(&[target], &events, |_| true, |event| retained_image(&defined, 0, event)).unwrap();
        assert_eq!(signed[&key].len(), 3);
        assert!(signed[&key].iter().any(|entry| entry.version == version_of(&old) && entry.sign == Sign::Minus));
        assert!(signed[&key].iter().all(|entry| entry.key.starts_with(&rtdb_index::projection::vector_generation_prefix(b"home", 8))));
        let histories = BTreeMap::from([(old.iid, vec![new, old]), (elsewhere.iid, vec![elsewhere])]);
        let derivation = RoutedDerivation { base: TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) }, routers: vec![router] };
        assert_eq!(derivation.derive(&key, &events, &histories).unwrap(), Section::new(signed[&key].clone()));
    }

    #[test]
    fn vector_entries_apply_the_covered_filter_at_each_cut_before_hydration() {
        use rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::F32, query::{Projection, Query, Shape, Staged}};

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: vec!["part".into()], recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace };
        let row_with_vector = |id, part| {
            let mut row = row(id, part);
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(0.0)]));
            row
        };
        let first = put(1, 1, &row_with_vector(b"first", b"match"));
        let moved = put(1, 2, &row_with_vector(b"first", b"other"));
        let second = put(2, 1, &row_with_vector(b"second", b"match"));
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![first.clone(), moved, second.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let query = Query {
            predicate: Predicate {
                table: defined.def.table.clone(), places: [b"home".to_vec()].into(),
                families: Default::default(), valid: ValidSelect::All,
                filter: Some(Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(b"match".to_vec()) }),
            },
            shape: Shape::Vector { index: "by_part".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 0, after: None },
            staged: Staged::default(),
            section_after: None,
        };
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let (plan, _) = query.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
        let versions = |at, mask: &EraseMask| {
            let source = rtdb_index::ranked_sections::RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&sections, at, mask) };
            let statistics = plan.statistics(&source).unwrap();
            let versions = plan.score(&source).map(|entry| entry.unwrap().version).collect::<Vec<_>>();
            assert_eq!(statistics.covered_candidates, versions.len());
            versions
        };
        let mut mask = EraseMask::default();
        assert_eq!(versions(1, &mask), [version_of(&first), version_of(&second)]);
        assert_eq!(versions(2, &mask), [version_of(&second)]);
        mask.extend([version_of(&second)]);
        assert!(versions(2, &mask).is_empty());
    }

    #[test]
    fn a_staged_ordered_section_backfills_the_version_from_the_written_basis() {
        use rtdb_format::SystemColumn;
        use rtdb_typed::model::{StagedIndex, WRITTEN_COLUMN};
        use rtdb_value::coord::Cut as Basis;

        let mut staged = parts();
        let index = IndexDef { name: "by_written".into(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.into()] } };
        staged.staged.push(StagedIndex {
            index: index.clone(), added_columns: vec![], target_expires: false,
            owner: b"builder".to_vec(), expires_at_micros: 50,
        });
        let identity = projection(&staged.def, &index, &[]).unwrap().identity();
        let key = SectionKey { table: staged.def.table.table_ref(), identity, generation: 0 };
        let mut retained = put(1, 4, &row(b"old", b"part"));
        let StoredOperation::Put(stored) = &mut retained.operation else { unreachable!() };
        stored.insert(SystemColumn::WrittenBasis.name().into(), Stored::Binary(Basis::new([1; 16], 3).to_bytes().to_vec()));

        let repaired = TypedDerivation { cut_time: Timestamp(45), definitions: [(staged.def.table.clone(), staged)].into() };
        let history = BTreeMap::from([(retained.iid, vec![retained.clone()])]);
        let sections = [repaired.derive(&key, std::slice::from_ref(&retained), &history).unwrap()];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 4, &mask);
        let written = ordered_prefix(b"home", &[Value::Int64(3)]).unwrap();
        let versions: Vec<_> = read.scan(&written).into_iter().map(|entry| entry.version).collect();
        assert_eq!(versions, [version_of(&retained)]);
        assert!(read.scan(&ordered_prefix(b"home", &[Value::Int64(4)]).unwrap()).is_empty());
    }

    #[test]
    fn a_staged_vector_keeps_its_identity_and_backfilled_entries_at_activation() {
        use rtdb_typed::model::{F32, StagedIndex};

        let mut staged = parts();
        staged.def.indexes.clear();
        let index = IndexDef {
            name: "by_embedding".into(),
            kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace },
        };
        let column = ColumnDef {
            name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false,
            backfill: Some(Value::Vector(vec![F32(1.0), F32(0.0)])),
        };
        staged.staged.push(StagedIndex { index: index.clone(), added_columns: vec![column.clone()], target_expires: false, owner: vec![1], expires_at_micros: 11 });
        let mut active = staged.clone();
        active.staged.clear();
        active.added.insert(column.name.clone(), 2);
        active.def.columns.push(column);
        active.def.indexes.push(index.clone());
        let before = put(1, 1, &row(b"old", b"part"));
        let staged_entries = derive_rows(&staged, 0, Timestamp(10), vec![before.clone()]).unwrap();
        assert_eq!(staged_entries.values().flatten().count(), 1);
        assert_eq!(staged_entries, derive_rows(&active, 0, Timestamp(10), vec![before]).unwrap());
        let identity = projection(&active.def, &index, &[]).unwrap().identity();

        let mut recall_changed = index.clone();
        if let IndexKind::Vector { recall, .. } = &mut recall_changed.kind { *recall = Some(F64(0.8)); }
        assert_eq!(projection(&active.def, &recall_changed, &[]).unwrap().identity(), identity);
        let mut model_changed = index.clone();
        if let IndexKind::Vector { model, .. } = &mut model_changed.kind { *model = Some("embedding/v2".into()); }
        assert_ne!(projection(&active.def, &model_changed, &[]).unwrap().identity(), identity);
        let embedding = active.def.columns.last_mut().unwrap();
        embedding.ty = ColumnType::Vector { dims: 3 };
        assert_ne!(projection(&active.def, &index, &[]).unwrap().identity(), identity);
    }

    #[test]
    fn text_statistics_include_staged_nonhits_and_exclude_retractions_and_other_places() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let document = |id: &[u8], place: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let events = vec![
            put(1, 1, &document(b"a", b"home", "fox")),
            put(2, 1, &document(b"b", b"home", "fox fox")),
            put(3, 1, &document(b"c", b"outside", "fox")),
        ];
        let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let mask = EraseMask::default();
        let added = document(b"d", b"annex", "owl owl owl");
        let staged = Staged::new(vec![added.clone()], vec![(b"home".to_vec(), b"b".to_vec())]).unwrap();
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let home = [b"home".to_vec()].into();
        let annex = [b"annex".to_vec()].into();
        let hits = rank_text(&text, &[
            (&home, IndexRead::new(&sections, 1, &mask)),
            (&annex, IndexRead::new(&sections, 1, &mask)),
        ], &staged, staged.additions(10)).hits;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id.as_slice(), b"a");
        let score = 2.0_f64.ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0));
        assert!((hits[0].score.0 - score).abs() < 1e-12);

        let committed = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 1, &document(b"a", b"home", "fox")), put(4, 1, &added)])
            .unwrap().into_values().next().unwrap();
        let committed = [Section::new(committed)];
        let no_edits = Staged::default();
        let materialized = rank_text(&text, &[
            (&home, IndexRead::new(&committed, 1, &mask)),
            (&annex, IndexRead::new(&committed, 1, &mask)),
        ], &no_edits, no_edits.additions(10)).hits;
        assert_eq!(hits.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>(),
            materialized.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>());
    }

    #[test]
    fn an_empty_text_result_witnesses_later_exact_and_previously_unseen_pattern_terms() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};
        use rtdb_index::footprint::{Effect, Use};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let places = [b"home".to_vec()].into();
        let edits = Staged::default();
        let mask = EraseMask::default();
        for (query, token) in [("fox", "fox"), ("fo*", "foxes"), ("boar~1", "boat"), ("NOT blocked", "")] {
            let probe = TextRead::new(analyzer, query, &ValidSelect::All, 10).unwrap();
            let ranges = probe.ranges(&places);
            let ranked = rank_text(&probe, &[(&places, IndexRead::new(&[], 1, &mask))], &edits, edits.additions(10));
            assert!(ranked.hits.is_empty());
            let footprint = ranked.footprint(std::iter::once((&key, ranges)), 0, None);

            let mut added = row(b"a", b"");
            added.columns.insert("part".into(), Value::Utf8(token.into()));
            let writes = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 2, &added)]).unwrap();
            for use_as in [Use::Live, Use::Unchanged] {
                assert_eq!(
                    footprint.matcher(use_as).commit(&writes, false, |_, _| true, |_| true),
                    Effect::Recheck,
                    "{query} should depend on {token:?}",
                );
            }
        }
    }

    #[test]
    fn ordered_witnesses_match_committed_valid_slices_at_the_selected_instant() {
        use rtdb_typed::filter::ValidSelect;
        use rtdb_index::witness::DerivedFootprint;
        use rtdb_index::footprint::{Effect, Use};

        let mut defined = parts();
        defined.def.valid_time = true;
        let row = row(b"a", b"one");
        let mut outside = put(1, 2, &row);
        outside.valid_time = Interval::from_micros(20, 30).unwrap();
        let mut inside = put(1, 3, &row);
        inside.valid_time = Interval::from_micros(0, 10).unwrap();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let prefixes = witness_commits(
            &defined, 0, vec![outside.clone(), inside.clone()], at, None, RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(prefixes.keys().copied().collect::<Vec<_>>(), [2, 3]);
        let writes = witness_commits(
            &defined, 0, vec![outside, inside], at, Some(ValidSelect::At(5)), RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [3]);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit(&writes[&3], false, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_typed_witness_includes_the_next_commit_at_its_system_time() {
        use rtdb_index::witness::DerivedFootprint;

        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let mut next = put(2, 2, &row(b"b", b"one"));
        let earlier = put(1, 1, &row(b"a", b"one"));
        next.system_from = earlier.system_from;
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: earlier.system_from };

        let writes = witness_commits(&defined, 0, vec![earlier, next], at, None, RowAccess::All, None, &footprint).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn a_tied_registry_delete_supersedes_the_put_by_version() {
        let defined = parts();
        let mut row = rtdb_value::ordered::StructFields::new();
        row.insert(cells::DEFINITION_CELL.to_owned(), cells::encode_definition(&defined).unwrap());
        let mut earlier = event(1, 1, StoredOperation::Put(row));
        earlier.position.as_mut().unwrap().ordinal = 2;
        let mut later = event(1, 2, StoredOperation::Delete);
        later.system_from = earlier.system_from;

        assert!(registry_definitions(vec![earlier, later]).unwrap().is_empty());
    }

    #[test]
    fn the_registry_s_newest_put_of_each_row_is_its_definition() {
        let defined = parts();
        let stored = cells::encode_definition(&defined).unwrap();
        let mut registry_row = rtdb_value::ordered::StructFields::new();
        registry_row.insert(cells::DEFINITION_CELL.to_owned(), stored);
        let events = vec![event(9, 1, StoredOperation::Put(registry_row)), event(8, 1, StoredOperation::Delete)];
        let definitions = registry_definitions(events).unwrap();
        assert_eq!(definitions.get(&defined.def.table), Some(&defined));
        assert_eq!(definitions.len(), 1);
    }
}
