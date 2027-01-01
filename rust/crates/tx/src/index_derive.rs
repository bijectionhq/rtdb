//! Apply of SQL indexes over prefetched changed-row histories.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_derive_w50_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epoch_step;
use epoch_step::{ErasedEpochs, Immediate};

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}};

use rtdb_fold_persisted::{
    index::sql,
    history::DbHead,
    live::{IndexBatch, StagedWrite},
    meta::BranchTable,
    sections::{SqlTextWriteEdit, SqlTextWriteProjections, TextEraseCorrections, TextWriteUpdates},
    snapshot::Snapshot,
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{derive::IndexTarget, projection::{Kind, TEXT_DOCUMENT, VersionId}, router::CommittedRouter, section::{IndexDelta, SectionKey, Sign, SignedEntry, ValidSlice}};
use crate::record_codec::RecordRoom;
use rtdb_text_epochs::epochs::{PartitionDelta, PlaceEpochs, SourceDeltas, TextLabel, source_label_deltas};
use {
    rtdb_storage_encoding::{coord::Version, id::{Iid, PlacementClass}, index_key::split_ordered_component},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::scope::ScopeTagColumn,
};

use crate::derive_step;
use crate::typed::derive::{LabelDeltas, PlaceSourceDeltas, RowHistories, TextPublication, add_uncounted, author_forgot, counts_held, forget_name_left_behind, join_erase, keep_only_name, key_terms, labelled_corpus_deltas, name_left_behind, recorded_name, statistics_label, unread_statistics};
pub(crate) use crate::typed::derive::{DueRoom, UncountedRows};
use crate::record_effect::Effect;
use crate::text_place_step::{Asked, Edit, Held, PlaceStep, Rows, Written, fits, needs_every_row, rows_to_read, step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_derive_w41_step;
pub(crate) use crate::derive_step::{ROW_BYTES, TERM_BYTES};

const HOME: &[u8] = b"";

/// How many waiting rows a decision reads first. Each further round reads twice as many.
const DUE_ROWS: usize = 64;

/// The stored rows from which a record counts one place of a table for its SQL text indexes, beside the rows that it writes.
pub(crate) enum EpochRows {
    /// The rows whose held counts passed a valid-time boundary. Usually there are none.
    Due(BTreeSet<Iid>),
    /// Every row, where no counts are held or they do not say which row they come from.
    Table,
}

pub(crate) fn needs_epoch_rows(
    meta: &DbHead, definition: &BranchTable, table: &TableRef, place: &[u8], time: i64,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_writes: Option<&TextWriteUpdates>,
) -> Result<EpochRows> {
    let mut rows = BTreeSet::new();
    let begun = sql::begun_text_sections(meta.table(table), definition, time);
    for declaration in search_indexes(definition, time) {
        for target in sql::targets(declaration, definition.generation)? {
            if !add_epoch_rows(&mut rows, meta, definition, &target, place, time, &begun, text_erase, text_writes) {
                return Ok(EpochRows::Table);
            }
        }
    }
    Ok(EpochRows::Due(rows))
}

/// The indexes of a table that hold text counts at `time`.
pub(crate) fn search_indexes(definition: &BranchTable, time: i64) -> impl Iterator<Item = &rtdb_schema_vocab::index_declaration::IndexDeclaration> {
    definition.maintained_sql_indexes(time)
        .filter(|declaration| declaration.kind == rtdb_schema_vocab::index_declaration::SEARCH_KIND)
}

/// Adds the due rows that one text index needs, or answers false where it needs every row of the table.
fn add_epoch_rows(
    rows: &mut BTreeSet<Iid>, meta: &DbHead, definition: &BranchTable, target: &IndexTarget<'_>, place: &[u8], time: i64,
    begun: &BTreeSet<SectionKey>, text_erase: Option<&TextEraseCorrections>, text_writes: Option<&TextWriteUpdates>,
) -> bool {
    let visibility = definition.visibility.as_ref().map(|label| label.column.as_str());
    let held = meta.current_text_checkpoint(&target.key, place, visibility);
    let needed = rows_to_read(Asked {
        held: sql_held(held), due: is_due(held, time),
        forgets: begun.contains(&target.key) || name_left_behind(meta, &target.key, &target.projection),
        told: told_in_record(target, place, text_erase, text_writes),
        retiring: is_retiring(&target.key.table, place, text_erase),
    });
    match needed {
        Rows::Written => {}
        Rows::Due => rows.extend(held.into_iter().flat_map(|held| due_rows(held, time))),
        Rows::All => return false,
    }
    true
}

/// Whether the erase that the record carries corrects the place under some index of the table.
fn is_retiring(table: &TableRef, place: &[u8], text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>) -> bool {
    text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, place))
}

/// Whether the record carries what it does to the counts of `place` under `target`. A record of another build carries the index
/// under that build's name, and nothing is counted for this build's.
fn told_in_record(
    target: &IndexTarget<'_>, place: &[u8], text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_writes: Option<&TextWriteUpdates>,
) -> bool {
    text_erase.is_some_and(|evidence| evidence.covers(&target.key, place))
        || text_writes.is_some_and(|updates| recorded_name(&target.key, &target.projection, updates.sql_projections())
            .is_some_and(|name| derive_step::is_told(name == target.key, updates.covers_sql(&name, place))))
}

/// Whether the counts `held` of a place are made again from every row of the table at `time`.
fn counts_whole_table(held: Option<&PlaceEpochs>, time: i64) -> bool {
    needs_every_row(sql_held(held), is_due(held, time))
}

fn is_due(held: Option<&PlaceEpochs>, time: i64) -> bool { held.is_some_and(|held| !held.due_partitions(time).is_empty()) }

fn sql_held(held: Option<&PlaceEpochs>) -> Held {
    match held {
        None => Held::Nothing,
        Some(held) if held.has_live_source_history() => Held::Rows,
        Some(_) => Held::Sums,
    }
}

fn due_rows(held: &PlaceEpochs, time: i64) -> BTreeSet<Iid> {
    if held.due_partitions(time).is_empty() { return BTreeSet::new(); }
    held.due_rows(time).into_iter().map(Iid).collect()
}

type SqlEdits = BTreeMap<Vec<u8>, SqlTextWriteEdit>;
type SqlRows<'a> = BTreeMap<Iid, SqlHistory<'a>>;
type PlaceWork = (Vec<u8>, SourceDeltas, Option<PlaceEpochs>, BTreeSet<TextLabel>, PlaceStep);

/// A row as read, followed by its events in this write. A complete recount can have a longer prefix
/// than the versions needed to derive the signed changes.
struct SqlHistory<'a> {
    rows: Cow<'a, [StoredEvent]>,
    before: usize,
}

impl<'a> SqlHistory<'a> {
    fn held(rows: &'a [StoredEvent]) -> Self { Self { rows: Cow::Borrowed(rows), before: rows.len() } }

    fn written(&self) -> &[StoredEvent] { self.rows.split_at(self.before).1 }
}

impl AsRef<[StoredEvent]> for SqlHistory<'_> {
    fn as_ref(&self) -> &[StoredEvent] { &self.rows }
}

struct TextRecord<'a> {
    recorded: Option<&'a SqlTextWriteProjections>,
    text_erase: Option<&'a TextEraseCorrections>,
    retiring_places: BTreeSet<(TableRef, Vec<u8>)>,
    consumed: BTreeSet<SectionKey>,
    unnamed: BTreeSet<(TableRef, u64)>,
}

struct TextTable<'a> {
    table: &'a TableRef,
    class: &'a PlacementClass,
    histories: &'a dyn RowHistories,
    snapshot: &'a Snapshot,
    visibility: Option<ScopeTagColumn>,
    at: u64,
    time: i64,
    cut: rtdb_storage_encoding::coord::TimedCut,
    floor: Version,
    written_rows: SqlRows<'a>,
    iids: BTreeSet<Iid>,
    labels: BTreeMap<VersionId, TextLabel>,
    corpus: Option<SqlRows<'a>>,
}

/// Derives SQL entries at apply over the same row history used by file repair.
pub(crate) fn derive_write<'a>(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead, routers: &'a [CommittedRouter],
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    publication: &mut TextPublication<'_>,
) -> Result<IndexDelta> {
    let mut delta = IndexDelta::new();
    let recorded = recorded_projections(publication);
    let retiring_places = retiring_places(publication);
    let mut record = TextRecord { recorded, text_erase, retiring_places, consumed: BTreeSet::new(), unnamed: BTreeSet::new() };
    for (table, written) in write.tables() {
        derive_table(table, written, write.tx_key().system_time, at, histories, snapshot, meta, routers,
            &mut record, publication, &mut delta)?;
    }
    record.require_consumed()?;
    Ok(delta)
}

fn recorded_projections<'p>(publication: &TextPublication<'p>) -> Option<&'p SqlTextWriteProjections> {
    match publication {
        TextPublication::Replay(updates) => Some((*updates).sql_projections()),
        TextPublication::Author { .. } | TextPublication::Derived => None,
    }
}

fn retiring_places(publication: &TextPublication<'_>) -> BTreeSet<(TableRef, Vec<u8>)> {
    match publication {
        TextPublication::Author { erases, .. } => erases.keys().map(|(key, place)| (key.table.clone(), place.clone())).collect(),
        TextPublication::Replay(_) | TextPublication::Derived => BTreeSet::new(),
    }
}

/// The class that places the rows of a write. A write under the home class takes the class that the table has.
fn written_class<'c>(table: &TableRef, written: &'c rtdb_fold_persisted::live::TableWrite, snapshot: &'c Snapshot) -> &'c PlacementClass {
    if written.placement().is_home() { snapshot.placement(table) } else { written.placement() }
}

fn live_definition<'m>(meta: &'m DbHead, table: &TableRef) -> Option<&'m BranchTable> {
    meta.table(table).filter(|definition| !definition.dropped)
}

/// The indexes that a write of the table changes, or none where the table is dropped, has no index or has no written rows.
fn changed_targets<'r>(
    table: &TableRef, written: &rtdb_fold_persisted::live::TableWrite, meta: &DbHead, time: i64, routers: &'r [CommittedRouter],
) -> Result<Option<Vec<IndexTarget<'r>>>> {
    let Some(definition) = live_definition(meta, table) else { return Ok(None); };
    let targets = sql::maintained_targets(table, definition, time)?;
    if targets.is_empty() || written.batch().is_none() { return Ok(None); }
    routed_targets(table, definition, targets, routers).map(Some)
}

fn derive_table(
    table: &TableRef, written: &rtdb_fold_persisted::live::TableWrite, system_time: Timestamp, at: u64,
    histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead, routers: &[CommittedRouter],
    record: &mut TextRecord<'_>, publication: &mut TextPublication<'_>, delta: &mut IndexDelta,
) -> Result<()> {
    let class = written_class(table, written, snapshot);
    let Some(targets) = changed_targets(table, written, meta, system_time.0, routers)? else { return Ok(()); };
    let Some(batch) = written.batch() else { return Ok(()); };
    let events = sql_write_events(batch)?;
    let rows = sql::WrittenRows::read(events, system_time, |iid, from, erased| {
        let held = if erased { histories.standing(table, iid, from) } else { histories.believed(table, iid, from) };
        held.map(<[_]>::to_vec)
    })?;
    let table_delta = sql::write_entries(&targets, &rows, class)?;
    derive_text(table, class, histories, snapshot, meta, at, system_time.0, rows, &targets, &table_delta, record, publication)?;
    delta.extend(table_delta);
    Ok(())
}

fn sql_write_events(batch: &IndexBatch) -> Result<Vec<StoredEvent>> {
    let mut events = Vec::with_capacity(batch.len());
    for row in 0..batch.len() { events.push(batch.read_event(row)?); }
    Ok(events)
}

fn derive_text(
    table: &TableRef, class: &PlacementClass, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead,
    at: u64, time: i64, rows: sql::WrittenRows, targets: &[IndexTarget<'_>], table_delta: &IndexDelta,
    record: &mut TextRecord<'_>, publication: &mut TextPublication<'_>,
) -> Result<()> {
    let mut text = targets.iter().filter(|target| matches!(target.projection.kind, Kind::SqlText { .. })).peekable();
    if text.peek().is_some() {
        let mut source = TextTable::read(table, class, histories, snapshot, meta, at, time, rows);
        for target in text {
            source.derive_target(target, table_delta, meta, record, publication)?;
        }
    }
    Ok(())
}

fn routed_targets<'a>(
    table: &TableRef, definition: &BranchTable, mut targets: Vec<IndexTarget<'a>>, routers: &'a [CommittedRouter],
) -> Result<Vec<IndexTarget<'a>>> {
    // Two declarations can describe one section. Keep the last in declaration order.
    targets.sort_by(|left, right| left.key.cmp(&right.key));
    targets.dedup_by(|later, earlier| {
        if later.key != earlier.key { return false; }
        std::mem::swap(later, earlier);
        true
    });
    let declared = targets.len();
    for router in routers {
        let scope = &router.generation.id().scope;
        if !index_derive_w41_step::serves(scope.table == *table, scope.table_generation, definition.generation) {
            continue;
        }
        let (bases, _) = targets.split_at(declared);
        if let Some(target) = flat_target(bases, table, &scope.projection, definition.generation) {
            let routed = target.with_router(router)?;
            targets.push(routed);
        }
    }
    Ok(targets)
}

/// Search only the declared sections, in SectionKey order, without copying a table name per router.
fn flat_target<'t, 'a>(
    targets: &'t [IndexTarget<'a>], table: &TableRef, identity: &[u8; 32], generation: u64,
) -> Option<&'t IndexTarget<'a>> {
    let index = targets.binary_search_by(|target| {
        let key = &target.key;
        (&key.table, &key.identity, key.generation).cmp(&(table, identity, generation))
    }).ok()?;
    targets.get(index)
}

impl<'a> TextTable<'a> {
    fn read(
        table: &'a TableRef, class: &'a PlacementClass, histories: &'a dyn RowHistories, snapshot: &'a Snapshot,
        meta: &DbHead, at: u64, time: i64, rows: sql::WrittenRows,
    ) -> Self {
        let visibility = meta.visibility(table).cloned();
        let (events, written_rows) = rows.into_parts();
        let iids: BTreeSet<_> = written_rows.keys().copied().collect();
        let labels = written_rows.values().flatten().chain(&events)
            .filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
        let written_rows = written_histories(written_rows, events);
        Self {
            table, class, histories, snapshot, visibility, at, time, cut: meta.head(), floor: meta.floor_version(),
            written_rows, iids, labels, corpus: None,
        }
    }

    fn derive_target(
        &mut self, target: &IndexTarget<'_>, table_delta: &IndexDelta, meta: &mut DbHead,
        record: &mut TextRecord<'_>, publication: &mut TextPublication<'_>,
    ) -> Result<()> {
        let visibility_column = self.visibility.as_ref().map(|label| label.column.as_str());
        let carried = record.carried(target);
        if !record.install_carried(meta, target, visibility_column, carried.as_ref())? { return Ok(()); }
        let table_entries = table_delta.get(&target.key).ok_or_else(crate::errors::invalid_record)?;
        let mut places = sql_source_deltas(self.at, self.time, table_entries, &self.labels, self.snapshot, &target.key)?;
        if self.class.is_home() { places.entry(HOME.to_vec()).or_default(); }
        let work = self.plan_places(target, places, carried.map(|(_, edits)| edits), meta, record, publication)?;
        self.settle_places(meta, target, publication, work)?;
        publish_name(meta, target, publication);
        Ok(())
    }

    fn settle_places(
        &mut self, meta: &mut DbHead, target: &IndexTarget<'_>, publication: &mut TextPublication<'_>, work: Vec<PlaceWork>,
    ) -> Result<()> {
        let mut rebuilt = self.rebuild_due(target, &work)?;
        let (counted, mut written) = self.count_changed(target, &work, publication)?;
        for work in work {
            let observed = take_place(&mut rebuilt, &work.0);
            self.settle_place(meta, target, publication, work, observed, &counted, &mut written)?;
        }
        Ok(())
    }

    fn plan_places(
        &self, target: &IndexTarget<'_>, places: PlaceSourceDeltas, carried: Option<&SqlEdits>,
        meta: &mut DbHead, record: &TextRecord<'_>, publication: &mut TextPublication<'_>,
    ) -> Result<Vec<PlaceWork>> {
        let mut work = Vec::new();
        for (place, changes) in places {
            if record.settles(&target.key, &place, carried) { continue; }
            let shared = meta.holds_text_partials(&target.key, &place);
            let visibility_column = self.visibility.as_ref().map(|label| label.column.as_str());
            let previous = meta.current_text_checkpoint(&target.key, &place, visibility_column).cloned();
            let next = record.place_step(target, &place, shared, sql_held(previous.as_ref()), publication);
            if let Some(changes) = self.apply_immediate(next, target, &place, changes, shared, meta, publication)? {
                let due = due_partitions(previous.as_ref(), self.time);
                work.push((place, changes, previous, due, next));
            }
        }
        Ok(work)
    }

    fn apply_immediate(
        &self, next: PlaceStep, target: &IndexTarget<'_>, place: &[u8], changes: SourceDeltas, shared: bool,
        meta: &mut DbHead, publication: &mut TextPublication<'_>,
    ) -> Result<Option<SourceDeltas>> {
        match epoch_step::immediate(next, shared) {
            Immediate::Drop => Ok(None),
            Immediate::Fold => {
                meta.fold_text_partial(&target.key, place, Version(self.at), &changes)?;
                Ok(None)
            }
            Immediate::Correct => {
                join_erase(publication, &target.key, place, changes);
                Ok(None)
            }
            Immediate::Settle => Ok(Some(changes)),
        }
    }

    fn rebuild_due(&mut self, target: &IndexTarget<'_>, work: &[PlaceWork]) -> Result<PlaceSourceDeltas> {
        let Self { table, snapshot, histories, class, visibility, written_rows, corpus: rows, .. } = self;
        let (time, at) = (self.time, self.at);
        let due_places: BTreeSet<_> = work.iter().filter(|(_, _, previous, ..)| counts_whole_table(previous.as_ref(), time))
            .map(|(place, ..)| place.as_slice()).collect();
        if due_places.is_empty() { return Ok(PlaceSourceDeltas::new()); }
        let corpus = match rows {
            Some(corpus) => &*corpus,
            None => &*rows.insert(rows_after_write(stored_rows(table, snapshot, *histories)?, written_rows)),
        };
        rebuild_partitions(target, class, corpus.values(), snapshot, visibility.as_ref(), at, time, &due_places)
    }

    fn count_changed(
        &self, target: &IndexTarget<'_>, work: &[PlaceWork], publication: &mut TextPublication<'_>,
    ) -> Result<(BTreeSet<Iid>, PlaceSourceDeltas)> {
        let Self { written_rows, iids, visibility, .. } = self;
        let (time, at, class, snapshot) = (self.time, self.at, self.class, self.snapshot);
        let written_places = places_with_rows(work);
        let (due_iids, due_histories) = self.read_due(target, work, self.due_iids(work), &written_places, publication)?;
        let counted: BTreeSet<_> = iids.union(&due_iids).copied().collect();
        let written = if written_places.is_empty() { PlaceSourceDeltas::new() } else {
            rebuild_partitions(target, class, written_rows.values().chain(&due_histories), snapshot, visibility.as_ref(), at, time, &written_places)?
        };
        Ok((counted, written))
    }

    /// The rows that the write leaves alone and that are due. Time changes the counts of the due rows alone, so these are counted
    /// again beside the written ones.
    fn due_iids(&self, work: &[PlaceWork]) -> BTreeSet<Iid> {
        work.iter().filter_map(|(_, _, previous, ..)| previous.as_ref())
            .filter(|previous| previous.has_live_source_history())
            .flat_map(|previous| due_rows(previous, self.time)).filter(|iid| !self.iids.contains(iid)).collect()
    }

    fn read_due(
        &self, target: &IndexTarget<'_>, work: &[PlaceWork], due_iids: BTreeSet<Iid>,
        written_places: &BTreeSet<&[u8]>, publication: &mut TextPublication<'_>,
    ) -> Result<(BTreeSet<Iid>, Vec<SqlHistory<'a>>)> {
        if due_iids.is_empty() { return Ok((due_iids, Vec::new())); }
        let (table, histories, time) = (self.table, self.histories, self.time);
        // A row that is left keeps the boundary that passed. So a read still counts from the rows, and the next write finds it.
        let held = work.iter().filter_map(|(place, _, previous, ..)| Some((place.as_slice(), previous.as_ref()?)))
            .filter(|(_, previous)| previous.has_live_source_history()).collect();
        let mut unbounded = DueRoom::unbounded();
        due_rows_with_room(due_iids, &held, due_room(publication, &mut unbounded),
            |iid| {
                let history = histories.standing(table, iid, Timestamp(time))?;
                Ok(histories.aside_of(table, history).is_empty().then_some(history))
            },
            |history| rebuild_partitions(target, self.class, [history], self.snapshot, self.visibility.as_ref(), self.at, time, written_places),
        )
    }

    fn settle_place(
        &self, meta: &mut DbHead, target: &IndexTarget<'_>, publication: &mut TextPublication<'_>,
        (place, changes, previous, due, next): PlaceWork, observed: SourceDeltas, counted: &BTreeSet<Iid>,
        written: &mut PlaceSourceDeltas,
    ) -> Result<()> {
        let Some(previous) = previous else {
            return self.publish_place(meta, target, publication, &place, SqlTextWriteEdit::Initialize(observed));
        };
        if !previous.has_live_source_history() {
            return self.reconcile_sums(meta, target, place, previous, changes, observed, due);
        }
        // Signed postings retract only the overwritten slice. The held corpus counts the
        // source's whole coverage, so replace that source's numeric image at this cut.
        let changes = previous.replace_written_sources(counted, take_place(written, &place))?;
        if next == PlaceStep::Join {
            join_erase(publication, &target.key, &place, changes);
            return Ok(());
        }
        self.publish_place(meta, target, publication, &place, SqlTextWriteEdit::Advance(changes))
    }

    /// Records the edit of a place where an author publishes, and applies it.
    fn publish_place(
        &self, meta: &mut DbHead, target: &IndexTarget<'_>, publication: &mut TextPublication<'_>, place: &[u8], edit: SqlTextWriteEdit,
    ) -> Result<()> {
        let visibility_column = self.visibility.as_ref().map(|label| label.column.as_str());
        if let TextPublication::Author { sql, .. } = &mut *publication {
            sql.entry(target.key.clone()).or_default().insert(place.to_vec(), edit.clone());
        }
        publish_sql_edit(meta, &target.key, place, visibility_column, edit)
    }

    fn reconcile_sums(
        &self, meta: &mut DbHead, target: &IndexTarget<'_>, place: Vec<u8>, previous: PlaceEpochs,
        changes: SourceDeltas, observed: SourceDeltas, due: BTreeSet<TextLabel>,
    ) -> Result<()> {
        let (at, time, cut, floor) = (self.at, self.time, self.cut, self.floor);
        let mut changes = source_label_deltas(&changes);
        let mut partitions = source_label_deltas(&observed);
        partitions.retain(|label, _| due.contains(label));
        for label in due {
            changes.remove(&label);
            partitions.entry(label).or_default();
        }
        let mut next = previous.apply(Version(at), time, changes, floor)?;
        next.reconcile_partitions(cut, floor, partitions)?;
        meta.install_text_epochs(target.key.clone(), place, next);
        Ok(())
    }
}

impl<'a> TextRecord<'a> {
    fn carried(&mut self, target: &IndexTarget<'_>) -> Option<(SectionKey, &'a SqlEdits)> {
        let recorded = self.recorded;
        let name = recorded.and_then(|updates| recorded_name(&target.key, &target.projection, updates));
        if recorded.is_some() && name.is_none() { self.unnamed.insert((target.key.table.clone(), target.key.generation)); }
        recorded.zip(name).and_then(|(updates, name)| updates.get(&name).map(|places| (name, places)))
    }

    fn install_carried(
        &mut self, meta: &mut DbHead, target: &IndexTarget<'_>, visibility_column: Option<&str>,
        carried: Option<&(SectionKey, &SqlEdits)>,
    ) -> Result<bool> {
        if author_forgot(&target.key, only_seeds(&target.key, carried), self.text_erase) {
            forget_name_left_behind(meta, &target.key, &target.projection);
        }
        let Some((name, places)) = carried else { return Ok(true) };
        keep_only_name(meta, &target.key, &target.projection, name);
        self.consumed.insert(name.clone());
        self.replay_edits(meta, name, places, visibility_column)?;
        Ok(*name == target.key)
    }

    /// Refuses a record with statistics that no index of the written tables took.
    fn require_consumed(self) -> Result<()> {
        let Self { recorded, consumed, unnamed, .. } = self;
        match recorded {
            Some(recorded) if recorded.len() != consumed.len() => Err(unread_statistics(recorded, &consumed, &unnamed)),
            _ => Ok(()),
        }
    }

    /// Whether the record itself tells the counts of a place, in its erase or in the edits it carries.
    fn settles(&self, key: &SectionKey, place: &[u8], carried: Option<&SqlEdits>) -> bool {
        self.text_erase.is_some_and(|evidence| evidence.covers(key, place))
            || carried.is_some_and(|places| places.contains_key(place))
    }

    fn replay_edits(&self, meta: &mut DbHead, name: &SectionKey, places: &SqlEdits, visibility_column: Option<&str>) -> Result<()> {
        for (place, edit) in places {
            if self.text_erase.is_some_and(|evidence| evidence.covers(name, place)) {
                return Err(crate::errors::invalid_record());
            }
            publish_sql_edit(meta, name, place, visibility_column, edit.clone())?;
        }
        Ok(())
    }

    fn place_step(
        &self, target: &IndexTarget<'_>, place: &[u8], shared: bool, held: Held, publication: &TextPublication<'_>,
    ) -> PlaceStep {
        let table = &target.key.table;
        let erasing = matches!(publication, TextPublication::Author { erases, .. }
            if !erases.is_empty() && erases.contains_key(&(target.key.clone(), place.to_vec())));
        let joins = index_derive_w50_step::joins_correction(shared, held == Held::Rows, erasing);
        let retiring = (!self.retiring_places.is_empty() && self.retiring_places.contains(&(table.clone(), place.to_vec())))
            || is_retiring(table, place, self.text_erase);
        step(Written { held, shared, joins, retiring })
    }
}

/// Whether the record, where it carries this index under its own name, only seeds places.
fn only_seeds(key: &SectionKey, carried: Option<&(SectionKey, &SqlEdits)>) -> bool {
    carried.is_none_or(|(name, places)| name != key
        || places.values().all(|edit| matches!(edit, SqlTextWriteEdit::Initialize(_))))
}

/// Makes the name of this build the only one of an index whose edits the author publishes.
fn publish_name(meta: &mut DbHead, target: &IndexTarget<'_>, publication: &TextPublication<'_>) {
    if let TextPublication::Author { sql, .. } = publication && sql.contains_key(&target.key) {
        keep_only_name(meta, &target.key, &target.projection, &target.key);
    }
}

/// The changes of a place. A place without any has an empty image.
fn take_place(places: &mut PlaceSourceDeltas, place: &[u8]) -> SourceDeltas { places.remove(place).unwrap_or_default() }

fn due_partitions(held: Option<&PlaceEpochs>, time: i64) -> BTreeSet<TextLabel> {
    held.map_or_else(BTreeSet::new, |held| held.due_partitions(time))
}

/// The written places whose held counts take changes of single rows.
fn places_with_rows(work: &[PlaceWork]) -> BTreeSet<&[u8]> {
    work.iter().filter(|(_, _, previous, ..)| previous.as_ref().is_some_and(PlaceEpochs::has_live_source_history))
        .map(|(place, ..)| place.as_slice()).collect()
}

/// The room that an author's record has for waiting rows. A replay takes the rows that the author took.
fn due_room<'r>(publication: &'r mut TextPublication<'_>, unbounded: &'r mut DueRoom) -> &'r mut DueRoom {
    match publication {
        TextPublication::Author { due, .. } => &mut **due,
        TextPublication::Replay(_) | TextPublication::Derived => unbounded,
    }
}

/// The rows of `due` for which `room` has room, in order, and the histories of those that have one. `held` are the counts that
/// the new counts of a row, from `count`, replace. A row that `read` gives no history of lacks a cell that no reader decodes. It
/// is left, so it holds up no write of another row, and waits until it is erased.
fn due_rows_with_room<'a>(
    due: BTreeSet<Iid>, held: &BTreeMap<&[u8], &PlaceEpochs>, room: &mut DueRoom,
    read: impl Fn(Iid) -> Result<Option<&'a [StoredEvent]>>, count: impl Fn(&[StoredEvent]) -> Result<PlaceSourceDeltas>,
) -> Result<(BTreeSet<Iid>, Vec<SqlHistory<'a>>)> {
    let (mut taken, mut histories) = (BTreeSet::new(), Vec::new());
    let mut due = due.into_iter();
    let mut wanted = DUE_ROWS;
    let mut page = Vec::new();
    while room.is_open() && due.len() != 0 {
        read_page(due.by_ref().take(wanted), &read, &mut page)?;
        for (iid, history) in page.drain(..) {
            if !room.take(replaced_bytes(iid, held, count(history)?)?) { return Ok((taken, histories)); }
            taken.insert(iid);
            if !history.is_empty() { histories.push(SqlHistory::held(history)); }
        }
        wanted = derive_step::next_round(wanted);
    }
    Ok((taken, histories))
}

/// Ask for the complete page before reporting its first refusal.
fn read_page<'a>(
    wanted: impl ExactSizeIterator<Item = Iid>, read: impl Fn(Iid) -> Result<Option<&'a [StoredEvent]>>,
    page: &mut Vec<(Iid, &'a [StoredEvent])>,
) -> Result<()> {
    page.reserve_exact(wanted.len());
    let mut status = Ok(());
    for iid in wanted {
        let found = read(iid);
        if status.is_ok() {
            status = found.map(|history| {
                if let Some(history) = history { page.push((iid, history)); }
            });
        }
    }
    status
}

/// What the new counts `counted` of one row take in a record, over each place whose `held` counts they replace.
fn replaced_bytes(iid: Iid, held: &BTreeMap<&[u8], &PlaceEpochs>, mut counted: PlaceSourceDeltas) -> Result<usize> {
    let mut bytes = 0_usize;
    if held.is_empty() { return Ok(bytes); }
    let replaced = BTreeSet::from([iid]);
    for (place, previous) in held {
        let changes = previous.replace_written_sources(&replaced, counted.remove(*place).unwrap_or_default())?;
        bytes = changes.values().map(count_bytes).fold(bytes, derive_step::add_bytes);
    }
    Ok(bytes)
}

/// The least that the counts of one row version take in a record.
fn count_bytes((_, delta): &(TextLabel, PartitionDelta)) -> usize {
    derive_step::row_bytes(delta.corpus.frequencies.len())
}

/// The SQL text indexes of a table that are maintained at `time`.
fn sql_text_targets(table: &TableRef, definition: &BranchTable, time: i64) -> Result<Vec<IndexTarget<'static>>> {
    Ok(sql::maintained_targets(table, definition, time)?.into_iter()
        .filter(|target| matches!(target.projection.kind, Kind::SqlText { .. })).collect())
}

/// The row of `write` that begins at a later valid time and whose counts under one text index are the largest then, with their
/// bytes. A later write counts it.
pub(crate) fn largest_later_counts(
    write: &StagedWrite, snapshot: &Snapshot, meta: &DbHead, at: u64,
) -> Result<Option<(SectionKey, usize)>> {
    let time = write.tx_key().system_time.0;
    let mut largest: Option<(SectionKey, usize)> = None;
    for (table, written) in write.tables() {
        keep_table_largest(&mut largest, table, written, snapshot, meta, at, time)?;
    }
    Ok(largest)
}

fn keep_table_largest(
    largest: &mut Option<(SectionKey, usize)>, table: &TableRef, written: &rtdb_fold_persisted::live::TableWrite,
    snapshot: &Snapshot, meta: &DbHead, at: u64, time: i64,
) -> Result<()> {
    let (Some(definition), Some(batch)) = (live_definition(meta, table), written.batch()) else { return Ok(()) };
    let targets = sql_text_targets(table, definition, time)?;
    if targets.is_empty() { return Ok(()); }
    let class = written_class(table, written, snapshot);
    for row in 0..batch.len() {
        let Some(event) = later_put(batch, row, time)? else { continue };
        keep_largest(largest, &event, &targets, class, meta.visibility(table), snapshot, at)?;
    }
    Ok(())
}

/// The put in a row of the batch, if it begins at a later valid time.
fn later_put(batch: &IndexBatch, row: usize, time: i64) -> Result<Option<StoredEvent>> {
    if !derive_step::begins_later(batch.header(row)?.valid_time.lower().0, time) { return Ok(None); }
    let event = batch.read_event(row)?;
    Ok(if matches!(event.operation, StoredOperation::Put(_)) { Some(event) } else { None })
}

/// Puts the counts of `event`, as they are when it begins, in the place of `largest` where they are larger.
fn keep_largest(
    largest: &mut Option<(SectionKey, usize)>, event: &StoredEvent, targets: &[IndexTarget<'_>], class: &PlacementClass,
    visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot, at: u64,
) -> Result<()> {
    let begins = event.valid_time.lower().0;
    let labels = statistics_label(event, visibility, snapshot).into_iter().collect();
    for target in targets {
        let entries = sql::current_text_entries(target, class, std::slice::from_ref(event), at, begins)?;
        let bytes = sql_source_deltas(at, begins, &entries, &labels, snapshot, &target.key)?.values()
            .flat_map(BTreeMap::values).map(count_bytes).fold(0, derive_step::add_bytes);
        if derive_step::is_larger(largest.as_ref().map(|(_, most)| *most), bytes) { *largest = Some((target.key.clone(), bytes)); }
    }
    Ok(())
}

fn publish_sql_edit(
    meta: &mut DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>, edit: SqlTextWriteEdit,
) -> Result<()> {
    let held = sql_held(meta.current_text_checkpoint(key, place, visibility));
    match edit {
        SqlTextWriteEdit::Advance(changes) => {
            require_fit(Edit::Advance, held)?;
            meta.advance_text_epochs(key, place, changes)?;
        }
        SqlTextWriteEdit::Initialize(observed) => {
            require_fit(Edit::Count, held)?;
            initialize_epochs(meta, key, place, visibility, observed)?;
        }
    }
    Ok(())
}

fn require_fit(edit: Edit, held: Held) -> Result<()> {
    if fits(edit, held) { Ok(()) } else { Err(crate::errors::invalid_record()) }
}

fn initialize_epochs(
    meta: &mut DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>, observed: SourceDeltas,
) -> Result<()> {
    let next = PlaceEpochs::from_sources(meta.head(), visibility, observed)?;
    let next = match meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) {
        Some(previous) => previous.with_restored_successor(next),
        None => next,
    };
    meta.install_text_epochs(key.clone(), place.to_vec(), next);
    Ok(())
}

fn written_histories(
    previous: BTreeMap<Iid, Vec<StoredEvent>>, events: Vec<StoredEvent>,
) -> SqlRows<'static> {
    let mut rows: SqlRows<'static> = previous.into_iter().map(|(iid, held)| {
        (iid, SqlHistory { before: held.len(), rows: Cow::Owned(held) })
    }).collect();
    for event in events {
        rows.entry(event.iid).or_insert_with(|| SqlHistory::held(&[])).rows.to_mut().push(event);
    }
    rows
}

/// Only a whole-table recount needs a second image of a written row.
fn rows_after_write<'a>(mut rows: SqlRows<'a>, written: &SqlRows<'_>) -> SqlRows<'a> {
    for (&iid, history) in written {
        let updates = history.written();
        if updates.is_empty() { continue; }
        let row = rows.entry(iid).or_insert_with(|| SqlHistory::held(&[]));
        let mut joined = Vec::with_capacity(row.rows.len() + updates.len());
        joined.extend_from_slice(&row.rows);
        joined.extend_from_slice(updates);
        row.rows = Cow::Owned(joined);
    }
    rows
}

/// The rows of a stored table. A table that no snapshot holds has none.
fn stored_rows<'a>(table: &TableRef, snapshot: &Snapshot, histories: &'a dyn RowHistories) -> Result<SqlRows<'a>> {
    if !snapshot.contains_table(table) { return Ok(BTreeMap::new()); }
    Ok(histories.catalog_rows(table)?.into_iter()
        .filter_map(|history| Some((history.first()?.iid, SqlHistory::held(history)))).collect())
}

/// The counts that later writes record of the rows that `table` has now, for each place and SQL text index without counts,
/// and for every place of an index in `begun`. The record that begins an index can count the rows itself, but a row that begins
/// later is not in these counts.
///
/// A row that begins at a later valid time is counted as it is then, because the write can come then. `room` ends the count
/// early where it is too large for any record.
pub(crate) fn uncounted_rows(
    table: &TableRef, begun: &BTreeSet<SectionKey>, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &DbHead, at: u64, time: i64,
    room: &mut RecordRoom,
) -> Result<UncountedRows> {
    let mut uncounted = UncountedRows::new();
    let Some(definition) = meta.table(table).filter(|definition| derive_step::has_rows(definition.dropped, snapshot.contains_table(table))) else {
        return Ok(uncounted);
    };
    let targets = sql_text_targets(table, definition, time)?;
    for history in histories.catalog_rows(table)? {
        add_uncounted_history(&mut uncounted, table, &targets, begun, history, snapshot, meta, at, time, room)?;
    }
    Ok(uncounted)
}

/// Adds the counts of one row under each text index that no later write counts whole.
fn add_uncounted_history(
    uncounted: &mut UncountedRows, table: &TableRef, targets: &[IndexTarget<'_>], begun: &BTreeSet<SectionKey>, history: &[StoredEvent],
    snapshot: &Snapshot, meta: &DbHead, at: u64, time: i64, room: &mut RecordRoom,
) -> Result<()> {
    let visibility = meta.visibility(table);
    let column = visibility.map(|label| label.column.as_str());
    let labels = history_labels(history, visibility, snapshot);
    let times = counted_times(history, time);
    for (target, &time) in targets.iter().flat_map(|target| times.iter().map(move |time| (target, time))) {
        let entries = sql::current_text_entries(target, snapshot.placement(table), history, at, time)?;
        for (place, sources) in sql_source_deltas(at, time, &entries, &labels, snapshot, &target.key)? {
            if derive_step::is_counted(begun.contains(&target.key), counts_held(meta, &target.key, &place, column)) { continue; }
            add_uncounted(uncounted, &target.key, place, sources, room)?;
        }
    }
    Ok(())
}

/// The label of each version of a row.
fn history_labels(history: &[StoredEvent], visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot) -> BTreeMap<VersionId, TextLabel> {
    history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect()
}

/// The times that a row is counted at: `time`, and each later one that a version of it begins at.
fn counted_times(history: &[StoredEvent], time: i64) -> BTreeSet<i64> {
    history.iter().map(|event| event.valid_time.lower().0).filter(|from| derive_step::begins_later(*from, time)).chain([time]).collect()
}

fn rebuild_partitions(
    target: &IndexTarget<'_>, class: &PlacementClass, rows: impl IntoIterator<Item = impl AsRef<[StoredEvent]>>,
    snapshot: &Snapshot, visibility: Option<&ScopeTagColumn>, at: u64, time: i64, due_places: &BTreeSet<&[u8]>,
) -> Result<PlaceSourceDeltas> {
    let mut rebuilt = PlaceSourceDeltas::new();
    for history in rows {
        let history = history.as_ref();
        let entries = sql::current_text_entries(target, class, history, at, time)?;
        let labels = history_labels(history, visibility, snapshot);
        for (place, partitions) in sql_source_deltas(at, time, &entries, &labels, snapshot, &target.key)? {
            if !due_places.contains(place.as_slice()) { continue; }
            rebuilt.entry(place).or_default().extend(partitions);
        }
    }
    Ok(rebuilt)
}

/// Discards the epoch history of erased SQL rows using the same place as their signed entries.
pub(crate) fn clear_erased_epochs(
    table: &TableRef, effect: &Effect, snapshot: &Snapshot, histories: &dyn RowHistories, meta: &mut DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    let class = snapshot.placement(table);
    match erased_epochs(table, class, meta, corrected) {
        ErasedEpochs::Kept => {}
        ErasedEpochs::Home => meta.clear_text_place_epochs(table, HOME),
        ErasedEpochs::Places => clear_placed_epochs(table, effect, class, histories, meta, corrected)?,
    }
    Ok(())
}

fn erased_epochs(table: &TableRef, class: &PlacementClass, meta: &DbHead, corrected: Option<&TextEraseCorrections>) -> ErasedEpochs {
    epoch_step::erased_epochs(
        corrected.is_some_and(TextEraseCorrections::has_sources), meta.has_unbacked_text_checkpoints(table), class.is_home(),
        corrected.is_some_and(|evidence| evidence.covers_place(table, HOME)), maintains_search(meta, table),
    )
}

fn maintains_search(meta: &DbHead, table: &TableRef) -> bool {
    meta.table(table).is_some_and(|definition| search_indexes(definition, i64::MIN).next().is_some())
}

fn clear_placed_epochs(
    table: &TableRef, effect: &Effect, class: &PlacementClass, histories: &dyn RowHistories, meta: &mut DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    let Some((id, iid, erased)) = erased_entity(effect) else { return Ok(()) };
    if class.column() == Some("_id") {
        let place = rtdb_fold_persisted::live::sql_place_key(table, class, id, None)?;
        clear_local_epochs(meta, table, &place, corrected);
    } else if let Some(iid) = iid {
        clear_history_epochs(table, class, histories.history(table, iid)?, erased, meta, corrected)?;
    }
    Ok(())
}

type ErasedEntity<'e> = (&'e rtdb_storage_encoding::id::EntityId, Option<Iid>, Option<&'e [rtdb_fold_core::erasure::EraseMark]>);

/// The entity that an effect erases, with the row and the versions where the effect names them.
fn erased_entity(effect: &Effect) -> Option<ErasedEntity<'_>> {
    match effect {
        Effect::Erase { id, .. } => Some((id, None, None)),
        Effect::EraseIid { id, iid, .. } => Some((id, Some(*iid), None)),
        Effect::EraseVersions { id, iid, versions, .. } => Some((id, Some(*iid), Some(versions.as_slice()))),
        _ => None,
    }
}

/// Whether an erase reaches the stored version. An erase without marks reaches every version of its row.
fn reaches_version(erased: Option<&[rtdb_fold_core::erasure::EraseMark]>, event: &StoredEvent) -> bool {
    erased.is_none_or(|versions| versions.iter().any(|version| index_derive_w41_step::is_named(
        (version.time.0, version.ordinal), (event.system_from.0, event.header().ordinal()),
    )))
}

fn clear_history_epochs(
    table: &TableRef, class: &PlacementClass, history: &[StoredEvent], erased: Option<&[rtdb_fold_core::erasure::EraseMark]>,
    meta: &mut DbHead, corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    for event in history {
        if !reaches_version(erased, event) { continue; }
        if let StoredOperation::Put(cells) = &event.operation {
            let place = sql::put_place(table, class, cells)?;
            clear_local_epochs(meta, table, &place, corrected);
        }
    }
    Ok(())
}

/// A shared place retains its partials and published history (SHARD-v2 R57 §3.1, R51).
fn clear_local_epochs(
    meta: &mut DbHead, table: &TableRef, place: &[u8], corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) {
    let covered = corrected.is_some_and(|evidence| evidence.covers_place(table, place));
    let shared = !covered && meta.holds_text_place_partials(table, place);
    if index_derive_w41_step::clear_local(covered, shared) {
        meta.clear_text_place_epochs(table, place);
    }
}

fn sql_source_deltas(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<PlaceSourceDeltas> {
    if entries.is_sorted_by(|left, right| left.version <= right.version) {
        return count_sql_versions(at, time, entries, labels, snapshot, key);
    }
    let mut ordered: Vec<_> = entries.iter().collect();
    ordered.sort_by(|left, right| left.version.cmp(&right.version));
    count_sql_versions(at, time, &ordered, labels, snapshot, key)
}

/// Keep the posting order within each source version, including mixed assertions and retractions.
fn count_sql_versions(
    at: u64, time: i64, entries: &[impl std::borrow::Borrow<SignedEntry>], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<PlaceSourceDeltas> {
    let mut places = PlaceSourceDeltas::new();
    for group in entries.chunk_by(|left, right| left.borrow().version == right.borrow().version) {
        let Some(first) = group.first() else { continue };
        let version = first.borrow().version;
        let entries = group.iter().map(std::borrow::Borrow::<SignedEntry>::borrow);
        for (place, partitions) in sql_partitions(at, time, entries, labels)? {
            let held = places.entry(place.clone()).or_default();
            for (label, mut delta) in partitions {
                key_terms(&mut delta.corpus, snapshot, key, &place);
                held.insert(version, (label, delta));
            }
        }
    }
    Ok(places)
}

fn sql_partitions<'a>(
    at: u64, time: i64, entries: impl Iterator<Item = &'a SignedEntry> + Clone, labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<LabelDeltas> {
    let mut partitions = labelled_corpus_deltas(at, time, entries.clone(), labels)?;
    for entry in entries {
        add_expiries(&mut partitions, entry, labels, time)?;
    }
    for delta in partitions.values_mut().flat_map(BTreeMap::values_mut) {
        delta.expiries.retain(|_, count| *count != 0);
    }
    Ok(partitions)
}

fn corrupt_statistics_entry() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL text statistics entry")
}

/// Adds the valid-time boundaries of one document entry that are still ahead. Other entries have none.
fn add_expiries(
    partitions: &mut LabelDeltas, entry: &SignedEntry, labels: &BTreeMap<VersionId, TextLabel>, time: i64,
) -> Result<()> {
    let (key, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_statistics_entry)?;
    let (place, rest) = split_ordered_component(key).ok_or_else(corrupt_statistics_entry)?;
    if rest.first() != Some(&TEXT_DOCUMENT) { return Ok(()); }
    let label = labels.get(&entry.version).ok_or_else(corrupt_statistics_entry)?;
    let labels = partitions.entry(place).or_default();
    for boundary in [slice.from, slice.to].into_iter().filter_map(|at| derive_step::boundary_ahead(time, at)) {
        *labels.entry(*label).or_default().expiries.entry(boundary).or_default() += epoch_step::signed_unit(matches!(entry.sign, Sign::Plus));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::index::derive::version_of;
    use rtdb_schema_vocab::index_declaration::IndexDeclaration;
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    use {rtdb_storage_encoding::{id::EntityId, ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};

    #[test]
    fn sql_text_write_evidence_replays_the_numeric_seed_and_signed_boundary_transition() -> Result<()> {
        use rtdb_fold_persisted::sections::{SqlTextWriteProjections, TextWriteProjections};
        use rtdb_text_epochs::epochs::{CorpusDelta, PartitionDelta};
        use rtdb_storage_encoding::{coord::{Cut, TimedCut}, schema::Framed};

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("public", "docs"), generation: 1, identity: [2; 32] };
        let version = VersionId { iid: [3; 16], system_from: 90, version: 0, ordinal: 1 };
        let delta = |sign| BTreeMap::from([(version, (None, PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 3 * sign, frequencies: BTreeMap::new() },
            expiries: BTreeMap::from([(200, sign)]),
        }))]);
        let record = |at, edit| -> Result<TextWriteUpdates> {
            let sql: SqlTextWriteProjections = BTreeMap::from([(key.clone(), BTreeMap::from([(HOME.to_vec(), edit)]))]);
            let framed = Framed::encode(&TextWriteUpdates::new(at, TextWriteProjections::new(), sql)?)?;
            framed.decode()
        };
        let mut meta = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        let seed = record(cut(10, 100), SqlTextWriteEdit::Initialize(delta(1)))?;
        publish_sql_edit(&mut meta, &key, HOME, None, seed.sql_projections()[&key][HOME].clone())?;
        let mut meta = meta.advance(cut(20, 200))?;
        let advance = record(cut(20, 200), SqlTextWriteEdit::Advance(delta(-1)))?;
        publish_sql_edit(&mut meta, &key, HOME, None, advance.sql_projections()[&key][HOME].clone())?;
        let updated = meta.text_epochs(&key, HOME).unwrap();
        assert_eq!(meta.text_locations_of(&key.table, Iid(version.iid)).collect::<Vec<_>>(), [(&key, HOME)]);
        assert!(updated.due_partitions(200).is_empty());
        assert_eq!(updated.statistics(Version(10), &[]).unwrap().1.documents, 1);
        assert_eq!(updated.statistics(Version(20), &[]).unwrap().1.documents, 0);
        Ok(())
    }

    #[test]
    fn a_waiting_row_with_a_cell_that_no_reader_decodes_is_left_and_the_others_are_counted() -> Result<()> {
        let (damaged, sound) = (Iid([1; 16]), Iid([2; 16]));
        let (taken, histories) = due_rows_with_room(
            BTreeSet::from([damaged, sound]), &BTreeMap::new(), &mut DueRoom::unbounded(),
            |iid| Ok((iid != damaged).then_some(&[])), |_| Ok(PlaceSourceDeltas::new()),
        )?;
        assert_eq!((taken, histories.len()), (BTreeSet::from([sound]), 0));
        Ok(())
    }

    fn put(id: u8, region: &str, body: &str, valid_time: Interval) -> StoredEvent {
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) }),
            origin: None, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("region".into(), Value::Utf8(region.into())),
                ("body".into(), Value::Utf8(body.into())),
                (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(),
                    Value::Binary(rtdb_storage_encoding::coord::Cut::new([1; 16], 1).to_bytes().to_vec())),
            ])),
        }
    }

    #[test]
    fn a_recount_joins_the_written_suffix_once_and_borrows_untouched_rows() {
        let event = |id, body: &str| put(id, "east", body, Interval::ALL);
        let first = event(1, "first");
        let bytes = |event: &StoredEvent| {
            let StoredOperation::Put(fields) = &event.operation else { unreachable!() };
            let Value::Utf8(body) = &fields["body"] else { unreachable!() };
            body.as_ptr()
        };
        let owner = bytes(&first);
        let (a, b, c) = (first.iid, Iid([2; 16]), Iid([3; 16]));
        let before = BTreeMap::from([(a, vec![event(1, "prior")]), (c, Vec::new())]);
        let written = written_histories(before, vec![first, event(3, "new"), event(1, "last")]);
        assert_eq!(bytes(&written[&a].written()[0]), owner);
        assert_eq!(written[&a].written(), [event(1, "first"), event(1, "last")]);
        let older = [event(1, "prior"), event(1, "oldest")];
        let untouched = [event(2, "kept")];
        let catalog = BTreeMap::from([(a, SqlHistory::held(&older)), (b, SqlHistory::held(&untouched))]);
        let all = rows_after_write(catalog, &written);
        assert_eq!(all[&a].as_ref(), [event(1, "prior"), event(1, "oldest"), event(1, "first"), event(1, "last")]);
        assert_eq!(all[&b].as_ref().as_ptr(), untouched.as_ptr());
        assert_eq!(all[&c].as_ref(), [event(3, "new")]);
    }

    #[test]
    fn due_histories_borrow_their_events_and_a_refusal_still_reads_the_complete_page() -> Result<()> {
        use std::cell::Cell;

        let history = [put(1, "", "kept", Interval::ALL)];
        let (_, found) = due_rows_with_room(
            BTreeSet::from([history[0].iid]), &BTreeMap::new(), &mut DueRoom::unbounded(),
            |_| Ok(Some(history.as_slice())), |_| Ok(PlaceSourceDeltas::new()),
        )?;
        assert_eq!(found[0].as_ref().as_ptr(), history.as_ptr());

        let visits = Cell::new(0);
        let due = (0..=DUE_ROWS).map(|id| Iid([id as u8; 16])).collect();
        let outcome = due_rows_with_room(
            due, &BTreeMap::new(), &mut DueRoom::unbounded(),
            |iid| {
                visits.set(visits.get() + 1);
                if iid == Iid([0; 16]) { return Err(corrupt_statistics_entry()); }
                Err(crate::errors::invalid_record())
            },
            |_| unreachable!(),
        );
        assert!(matches!(outcome, Err(cause) if cause.code == rtdb_index::errors::CORRUPT_SECTION));
        assert_eq!(visits.get(), DUE_ROWS);
        Ok(())
    }

    #[test]
    fn declared_targets_keep_the_last_owner_in_section_order_and_reuse_the_input_buffer() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let definition = BranchTable { generation: 1, ..BranchTable::default() };
        let declaration = IndexDeclaration {
            table: table.clone(), name: "by_text".into(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND,
            columns: vec!["region".into(), "body".into()], partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple".to_vec(),
        };
        let mut bases = sql::targets(&declaration, 1)?;
        bases.extend(sql::targets(&declaration, 2)?);
        bases.reverse();
        let last = sql::targets(&declaration, 1)?.pop().unwrap();
        let owner = last.key.table.table.as_ptr();
        let identity = last.key.identity;
        bases.push(last);
        let original = bases.as_ptr();
        let targets = routed_targets(&table, &definition, bases, &[])?;
        assert_eq!(targets.as_ptr(), original);
        assert_eq!(targets.len(), 4);
        assert!(targets.is_sorted_by(|left, right| left.key < right.key));
        assert_eq!(flat_target(&targets, &table, &identity, 1).unwrap().key.table.table.as_ptr(), owner);
        assert!(flat_target(&targets, &table, &identity, 2).is_some());
        assert!(flat_target(&targets, &table, &identity, 3).is_none());
        assert!(flat_target(&targets, &TableRef::new("other", "docs"), &identity, 1).is_none());
        Ok(())
    }

    #[test]
    fn sql_events_and_later_puts_leave_compact_writes_unexpanded() -> Result<()> {
        use rtdb_fold_persisted::{head::HeadState, live::TransactionBuffer};
        use rtdb_storage_encoding::{coord::SpaceId, position::TransactionKey};
        use std::sync::Arc;

        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let head = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis([1; 16]), &rtdb_unit_store::memory::writer(),
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut snapshot = head.snapshot().clone();
        let table = TableRef::new("public", "docs");
        let valid = Interval::from_micros(20, 90)?;
        for at in [1, 2] {
            let key = TransactionKey { tx_id: TxId(at), system_time: Timestamp(at) };
            let mut tx = TransactionBuffer::new(snapshot.clone(), key, Arc::clone(&budget))?;
            let StoredOperation::Put(fields) = put(1, "east", "fox", valid).operation else { unreachable!() };
            tx.put_ref(&table, fields, valid)?;
            let write = tx.stage()?;
            let batch = write.tables().get(&table).unwrap().batch().unwrap();
            assert_eq!(batch.is_compact(), at == 2);
            assert!(later_put(batch, 0, 20)?.is_none());
            let later = later_put(batch, 0, 19)?.unwrap();
            let events = sql_write_events(batch)?;
            assert_eq!(batch.resident_view().is_none(), batch.is_compact());
            assert_eq!(events.as_slice(), std::slice::from_ref(&later));
            assert_eq!(later, batch.view().read_event(0)?);
            snapshot = snapshot.with_applied_group(&[&write])?;
        }
        Ok(())
    }

    #[test]
    fn a_boundary_that_passes_reads_only_the_rows_that_it_starts_or_ends() -> Result<()> {
        use rtdb_storage_encoding::coord::{Cut, SpaceId, TimedCut};

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let table = TableRef::new("public", "docs");
        let declaration = IndexDeclaration {
            table: table.clone(), name: "by_body".into(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, columns: vec!["body".into()],
            partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple".to_vec(),
        };
        let definition = BranchTable {
            side_indexes: BTreeMap::from([(declaration.name.clone(), declaration.clone())]), generation: 1, ..BranchTable::default()
        };
        let mut meta = DbHead::genesis([1; 16]).advance(cut(10, 10))?.define(table.clone(), definition.clone(), Timestamp::MIN)?;
        let store: std::sync::Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let head = rtdb_fold_persisted::head::HeadState::empty(
            SpaceId([3; 32]), meta.clone(), &store,
            rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let targets = sql::targets(&declaration, definition.generation)?;
        let target = &targets[0];
        let (home, places) = (PlacementClass::Home, BTreeSet::from([HOME]));
        let rows = [
            put(1, "", "ends", Interval::from_micros(0, 20)?),
            put(2, "", "begins", Interval::from_micros(20, 90)?),
            put(3, "", "stays", Interval::ALL),
            put(4, "", "ends later", Interval::from_micros(0, 90)?),
        ].map(|event| vec![event]);
        let counted = |rows: &[&Vec<StoredEvent>], at, time| -> Result<SourceDeltas> {
            let mut counts = rebuild_partitions(target, &home, rows.iter().copied(), head.snapshot(), None, at, time, &places)?;
            Ok(counts.remove(HOME).unwrap_or_default())
        };
        let all: Vec<_> = rows.iter().collect();
        meta.install_text_epochs(target.key.clone(), HOME.to_vec(), PlaceEpochs::from_sources(cut(10, 10), None, counted(&all, 10, 10)?)?);

        let read = |meta: &DbHead, time| Ok::<_, Anomaly>(match needs_epoch_rows(meta, &definition, &table, HOME, time, None, None)? {
            EpochRows::Due(rows) => Some(rows),
            EpochRows::Table => None,
        });
        assert_eq!(read(&meta, 19)?, Some(BTreeSet::new()));
        let due = BTreeSet::from([Iid([1; 16]), Iid([2; 16])]);
        assert_eq!(read(&meta, 20)?, Some(due.clone()));

        let held = meta.text_epochs(&target.key, HOME).unwrap();
        let changes = held.replace_written_sources(&due, counted(&[&rows[0], &rows[1]], 20, 20)?)?;
        let every = rows.iter().map(|history| history[0].iid).collect();
        assert_eq!(changes, held.replace_written_sources(&every, counted(&all, 20, 20)?)?, "no other row's counts change");
        assert_eq!(changes.len(), 2);
        assert!(held.apply_sources(cut(20, 20), changes, Version(0))?.due_partitions(20).is_empty());

        meta.begin_text_statistics(&target.key);
        assert_eq!(read(&meta, 20)?, None, "without counts every row is read");
        Ok(())
    }

    #[test]
    fn placed_sql_text_deltas_keep_corpora_and_deadlines_under_the_signed_locality() {
        let table = TableRef::new("public", "docs");
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let declaration = IndexDeclaration {
            table, name: "by_body".into(), kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, columns: vec!["body".into()],
            partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple".to_vec(),
        };
        let targets = sql::targets(&declaration, 0).unwrap();
        let events = [
            put(1, "east", "fox fox", Interval::from_micros(0, 20).unwrap()),
            put(2, "west", "dog", Interval::from_micros(15, 30).unwrap()),
            put(3, "east", "fox", Interval::ALL),
        ];
        let labels = events.iter().map(|event| (version_of(event), None)).collect();
        let delta = sql::write_entries(&targets, &sql::WrittenRows::read(events.to_vec(), Timestamp(10), |_, _, _| Ok(Vec::new())).unwrap(), &class).unwrap();
        let partitions = sql_partitions(1, 10, delta[&targets[0].key].iter(), &labels).unwrap();
        let east = &partitions[&EntityId::String("east".into()).handle_bytes()][&None];
        let west = &partitions[&EntityId::String("west".into()).handle_bytes()][&None];
        assert_eq!(east.corpus.documents, 2);
        assert_eq!(east.corpus.length, 3);
        assert_eq!(east.corpus.frequencies[b"fox".as_slice()], 2);
        assert_eq!(east.expiries, BTreeMap::from([(20, 1)]));
        assert_eq!(west.corpus.documents, 0);
        assert_eq!(west.expiries, BTreeMap::from([(15, 1), (30, 1)]));
        assert!(!partitions.contains_key(HOME));

        let store: std::sync::Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let head = rtdb_fold_persisted::head::HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        let key = &targets[0].key;
        let mut entries = delta[key].to_vec();
        entries.sort_by_key(|entry| entry.version);
        let sorted = sql_source_deltas(1, 10, &entries, &labels, head.snapshot(), key).unwrap();
        let east = &sorted[&EntityId::String("east".into()).handle_bytes()];
        assert_eq!(east.len(), 2);
        assert_eq!(east[&version_of(&events[0])].1.expiries, BTreeMap::from([(20, 1)]));
        assert_eq!(east[&version_of(&events[2])].1.corpus.length, 1);
        entries.rotate_left(1);
        assert!(!entries.is_sorted_by_key(|entry| entry.version));
        assert_eq!(sql_source_deltas(1, 10, &entries, &labels, head.snapshot(), key).unwrap(), sorted);
        assert!(sql_source_deltas(1, 10, &entries, &BTreeMap::new(), head.snapshot(), key).is_err());
    }
}
