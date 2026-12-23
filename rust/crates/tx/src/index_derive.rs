//! Apply of SQL indexes over prefetched changed-row histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    index::sql,
    history::DbHead,
    live::StagedWrite,
    meta::BranchTable,
    sections::{SqlTextWriteEdit, TextWriteUpdates},
    snapshot::Snapshot,
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{derive::IndexTarget, projection::{Kind, TEXT_DOCUMENT, VersionId}, router::CommittedRouter, section::{IndexDelta, SectionKey, Sign, SignedEntry, ValidSlice}};
use rtdb_log::segment_log::RecordRoom;
use rtdb_text_epochs::epochs::{PartitionDelta, PlaceEpochs, SourceDeltas, TextLabel, source_label_deltas};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Iid, PlacementClass, TableRef}, index_key::split_ordered_place, labels::Visibility, timestamp::Timestamp};

use crate::typed::derive::{LabelDeltas, RowHistories, TextPublication, author_forgot, forget_name_left_behind, keep_only_name, key_terms, labelled_corpus_deltas, name_left_behind, recorded_name, statistics_label, unread_statistics};
use crate::record_effect::Effect;
use crate::text_place_step::{Asked, Edit, Held, PlaceStep, Rows, Written, fits, needs_every_row, rows_to_read, step};

const HOME: &[u8] = b"";
type PlaceSourceDeltas = BTreeMap<Vec<u8>, SourceDeltas>;

/// The counts of rows that no record has counted yet, by index and place.
pub(crate) type UncountedRows = BTreeMap<SectionKey, PlaceSourceDeltas>;

/// The least that one term of one row takes in a record: its digest.
pub(crate) const TERM_BYTES: usize = 32;

/// The least that the identity of one row takes in a record.
pub(crate) const ROW_BYTES: usize = 16;

/// The bytes of a record that an author gives to waiting rows: those that a passed valid-time boundary left to count.
const DUE_BYTES: usize = 1024 * 1024;

/// How many waiting rows a decision reads first. Each further round reads twice as many.
const DUE_ROWS: usize = 64;

/// The bytes that one record still gives to waiting rows.
pub(crate) struct DueRoom {
    /// Without a bound every waiting row is counted: a replay follows its record, and a record without counts says nothing of it.
    left: Option<usize>,
    /// Whether the next row is counted however large it is, so that a large row does not wait for ever.
    any: bool,
    counted: bool,
}

impl DueRoom {
    pub(crate) fn unbounded() -> Self { Self { left: None, any: false, counted: false } }

    pub(crate) fn none() -> Self { Self { left: Some(0), any: false, counted: false } }

    /// An erase leaves every waiting row to later writes. Nothing but its own rows can make it too large.
    pub(crate) fn beside(effects: &[Effect]) -> Self {
        if effects.iter().any(Effect::is_erase) { Self::none() } else { Self { left: Some(DUE_BYTES), any: true, counted: false } }
    }

    /// Whether a waiting row was counted.
    pub(crate) fn counted(&self) -> bool { self.counted }

    fn is_open(&self) -> bool { self.any || self.left.is_none_or(|left| left > 0) }

    fn take(&mut self, bytes: usize) -> bool {
        if let Some(left) = &mut self.left {
            if bytes > *left && !self.any { return false; }
            *left = left.saturating_sub(bytes);
        }
        self.any = false;
        self.counted = true;
        true
    }
}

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
    let visibility = Visibility::builtin(table).or(definition.visibility.as_ref()).map(|label| label.column.as_str());
    let begun = sql::begun_text_sections(meta.table(table), definition, time);
    for declaration in definition.maintained_sql_indexes(time).filter(|declaration| declaration.kind == sql::SEARCH_KIND) {
        for target in sql::targets(declaration, definition.generation)? {
            let held = meta.current_text_checkpoint(&target.key, place, visibility);
            match rows_to_read(Asked {
                held: sql_held(held),
                due: is_due(held, time),
                forgets: begun.contains(&target.key) || name_left_behind(meta, &target.key, &target.projection),
                // A record of another build carries the index under that build's name, and nothing is counted for this build's.
                told: text_erase.is_some_and(|evidence| evidence.covers(&target.key, place))
                    || text_writes.is_some_and(|updates| recorded_name(&target.key, &target.projection, updates.sql_projections())
                        .is_some_and(|name| name != target.key || updates.covers_sql(&name, place))),
                retiring: text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, place)),
            }) {
                Rows::Written => {}
                Rows::Due => rows.extend(held.into_iter().flat_map(|held| due_rows(held, time))),
                Rows::All => return Ok(EpochRows::Table),
            }
        }
    }
    Ok(EpochRows::Due(rows))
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

/// Derives SQL entries at apply over the same row history used by file repair.
pub(crate) fn derive_write<'a>(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead, routers: &'a [CommittedRouter],
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    publication: &mut TextPublication<'_>,
) -> Result<IndexDelta> {
    let mut delta = IndexDelta::new();
    let recorded = match &*publication {
        TextPublication::Replay(updates) => Some((*updates).sql_projections()),
        _ => None,
    };
    let retiring_places: BTreeSet<_> = match &*publication {
        TextPublication::Author { erases, .. } => erases.keys().map(|(key, place)| {
            (key.table.clone(), place.clone())
        }).collect(),
        TextPublication::Replay(_) | TextPublication::Derived => BTreeSet::new(),
    };
    let (mut consumed, mut unnamed) = (BTreeSet::new(), BTreeSet::new());
    for (table, written) in write.tables() {
        let class = if written.placement().is_home() { snapshot.placement(table) } else { written.placement() };
        let Some(definition) = meta.table(table).filter(|definition| !definition.dropped) else { continue; };
        let targets: BTreeMap<_, _> = sql::maintained_targets(table, definition, write.tx_key().system_time.0)?
            .into_iter().map(|target| (target.key.clone(), target)).collect();
        let Some(batch) = written.batch().filter(|_| !targets.is_empty()) else { continue; };
        let mut routed = Vec::new();
        for router in routers {
            let scope = &router.generation.id().scope;
            if scope.table != *table || scope.table_generation != definition.generation {
                continue;
            }
            let base = SectionKey { table: table.clone(), identity: scope.projection, generation: definition.generation };
            if let Some(target) = targets.get(&base) {
                routed.push(target.with_router(router)?);
            }
        }
        let targets: Vec<_> = targets.into_values().map(|target| -> IndexTarget<'a> { target }).chain(routed).collect();
        let events = (0..batch.len()).map(|row| batch.view().read_event(row)).collect::<Result<Vec<_>>>()?;
        // A write changes what stood from its least valid time on, and the counts take in what stands at its commit.
        let mut read_from = BTreeMap::new();
        for event in &events {
            let lower = if matches!(event.operation, StoredOperation::Erase) { Timestamp::MIN } else { event.valid_time.lower() };
            let from = read_from.entry(event.iid).or_insert(write.tx_key().system_time);
            *from = lower.min(*from);
        }
        let iids: BTreeSet<_> = read_from.keys().copied().collect();
        let before = read_from.iter().map(|(&iid, &from)| histories.believed(table, iid, from).map(<[_]>::to_vec)).collect::<Result<Vec<_>>>()?;
        let table_delta = sql::write_entries(&targets, &events, &before, class)?;
        let mut text = targets.iter().filter(|target| matches!(target.projection.kind, Kind::SqlText { .. })).peekable();
        if text.peek().is_none() {
            delta.extend(table_delta);
            continue;
        }
        let visibility = meta.visibility(table).cloned();
        let labels = before.iter().flatten().chain(&events)
            .filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
        let mut written_rows: BTreeMap<_, _> = before.into_iter()
            .filter_map(|history| Some((history.first()?.iid, history))).collect();
        for event in &events {
            written_rows.entry(event.iid).or_default().push(event.clone());
        }
        let mut rows = None;
        let time = write.tx_key().system_time.0;
        let cut = meta.head();
        let floor = meta.floor_version();
        let visibility_column = visibility.as_ref().map(|label| label.column.as_str());
        for target in text {
            let name = recorded.and_then(|updates| recorded_name(&target.key, &target.projection, updates));
            if recorded.is_some() && name.is_none() { unnamed.insert((target.key.table.clone(), target.key.generation)); }
            let carried = recorded.zip(name).and_then(|(updates, name)| updates.get(&name).map(|places| (name, places)));
            let only_seeds = carried.as_ref().is_none_or(|(name, places)| *name != target.key
                || places.values().all(|edit| matches!(edit, SqlTextWriteEdit::Initialize(_))));
            if author_forgot(&target.key, only_seeds, text_erase) {
                forget_name_left_behind(meta, &target.key, &target.projection);
            }
            if let Some((name, places)) = &carried {
                keep_only_name(meta, &target.key, &target.projection, name);
                consumed.insert(name.clone());
                for (place, edit) in *places {
                    if text_erase.is_some_and(|evidence| evidence.covers(name, place)) {
                        return Err(crate::errors::invalid_record());
                    }
                    publish_sql_edit(meta, name, place, visibility_column, edit.clone())?;
                }
                // The numbers count for the name they were recorded under. This build's next writer counts the rows for its own.
                if *name != target.key { continue; }
            }
            let table_entries = table_delta.get(&target.key).ok_or_else(crate::errors::invalid_record)?;
            let mut places = sql_source_deltas(at, time, table_entries, &labels, snapshot, &target.key)?;
            if class.is_home() { places.entry(HOME.to_vec()).or_default(); }
            let mut work = Vec::new();
            for (place, changes) in places {
                if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }
                if carried.as_ref().is_some_and(|(_, places)| places.contains_key(&place)) { continue; }
                let shared = meta.holds_text_partials(&target.key, &place);
                let previous = meta.current_text_checkpoint(&target.key, &place, visibility_column).cloned();
                let held = sql_held(previous.as_ref());
                // An erase corrects a place that this visibility does not count, but takes no changes there: the next write
                // counts the rows. A typed erase takes them.
                let joins = (shared || held == Held::Rows)
                    && matches!(&*publication, TextPublication::Author { erases, .. } if erases.contains_key(&(target.key.clone(), place.clone())));
                let retiring = retiring_places.contains(&(table.clone(), place.clone()))
                    || text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, &place));
                let next = step(Written { held, shared, joins, retiring });
                match next {
                    PlaceStep::Leave => continue,
                    PlaceStep::Partial => {
                        meta.fold_text_partial(&target.key, &place, Version(at), &changes)?;
                        continue;
                    }
                    // The same-cut changes of a shared place this decision erases at join its correction (R51).
                    PlaceStep::Join if shared => {
                        join_erase(publication, &target.key, &place, changes);
                        continue;
                    }
                    PlaceStep::Join | PlaceStep::Advance | PlaceStep::Reconcile | PlaceStep::Count => {}
                }
                let due = previous.as_ref().map_or_else(BTreeSet::new, |checkpoint| checkpoint.due_partitions(time));
                work.push((place, changes, previous, due, next));
            }
            let mut rebuilt = PlaceSourceDeltas::new();
            if work.iter().any(|(_, _, previous, ..)| counts_whole_table(previous.as_ref(), time)) {
                let corpus = match &rows {
                    Some(corpus) => corpus,
                    None => &*rows.insert(rows_after_write(table, snapshot, histories, &events)?),
                };
                let due_places = work.iter().filter(|(_, _, previous, ..)| counts_whole_table(previous.as_ref(), time))
                    .map(|(place, ..)| place.as_slice()).collect();
                rebuilt = rebuild_partitions(
                    target, class, corpus.values(),
                    snapshot, visibility.as_ref(), at, time, &due_places,
                )?;
            }
            let written_places: BTreeSet<_> = work.iter()
                .filter(|(_, _, previous, ..)| previous.as_ref().is_some_and(PlaceEpochs::has_live_source_history))
                .map(|(place, ..)| place.as_slice()).collect();
            // Time changes the counts of the due rows alone, so these are counted again beside the written ones.
            let due_iids: BTreeSet<_> = work.iter().filter_map(|(_, _, previous, ..)| previous.as_ref())
                .filter(|previous| previous.has_live_source_history())
                .flat_map(|previous| due_rows(previous, time)).filter(|iid| !iids.contains(iid)).collect();
            // A row that is left keeps the boundary that passed. So a read still counts from the rows, and the next write finds it.
            let (due_iids, due_histories) = {
                let held = work.iter().filter_map(|(place, _, previous, ..)| Some((place.as_slice(), previous.as_ref()?)))
                    .filter(|(_, previous)| previous.has_live_source_history()).collect();
                let mut unbounded = DueRoom::unbounded();
                let room = match &mut *publication { TextPublication::Author { due, .. } => &mut **due, _ => &mut unbounded };
                due_rows_with_room(due_iids, &held, room,
                    |iid| histories.believed(table, iid, Timestamp(time)).map(<[_]>::to_vec),
                    |history| rebuild_partitions(target, class, [history], snapshot, visibility.as_ref(), at, time, &written_places),
                )?
            };
            let counted: BTreeSet<_> = iids.union(&due_iids).copied().collect();
            let mut written = if written_places.is_empty() { PlaceSourceDeltas::new() } else {
                rebuild_partitions(target, class, written_rows.values().chain(&due_histories), snapshot, visibility.as_ref(), at, time, &written_places)?
            };
            for (place, changes, previous, due, next) in work {
                let observed = rebuilt.remove(&place).unwrap_or_default();
                match previous {
                    Some(previous) if previous.has_live_source_history() => {
                        // Signed postings retract only the overwritten slice. The held corpus counts the
                        // source's whole coverage, so replace that source's numeric image at this cut.
                        let changes = previous.replace_written_sources(&counted, written.remove(&place).unwrap_or_default())?;
                        if next == PlaceStep::Join {
                            join_erase(publication, &target.key, &place, changes);
                            continue;
                        }
                        let edit = SqlTextWriteEdit::Advance(changes);
                        if let TextPublication::Author { sql, .. } = &mut *publication {
                            sql.entry(target.key.clone()).or_default().insert(place.clone(), edit.clone());
                        }
                        publish_sql_edit(meta, &target.key, &place, visibility_column, edit)?;
                    }
                    Some(previous) => {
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
                    }
                    None => {
                        let edit = SqlTextWriteEdit::Initialize(observed);
                        if let TextPublication::Author { sql, .. } = &mut *publication {
                            sql.entry(target.key.clone()).or_default().insert(place.clone(), edit.clone());
                        }
                        publish_sql_edit(meta, &target.key, &place, visibility_column, edit)?;
                    }
                }
            }
            if let TextPublication::Author { sql, .. } = &*publication && sql.contains_key(&target.key) {
                keep_only_name(meta, &target.key, &target.projection, &target.key);
            }
        }
        delta.extend(table_delta);
    }
    if let Some(recorded) = recorded && recorded.len() != consumed.len() {
        return Err(unread_statistics(recorded, &consumed, &unnamed));
    }
    Ok(delta)
}

/// The rows of `due` for which `room` has room, in order, and the histories of those that have one. `held` are the counts that
/// the new counts of a row, from `count`, replace.
fn due_rows_with_room(
    due: BTreeSet<Iid>, held: &BTreeMap<&[u8], &PlaceEpochs>, room: &mut DueRoom,
    read: impl Fn(Iid) -> Result<Vec<StoredEvent>>, count: impl Fn(&Vec<StoredEvent>) -> Result<PlaceSourceDeltas>,
) -> Result<(BTreeSet<Iid>, Vec<Vec<StoredEvent>>)> {
    let (mut taken, mut histories) = (BTreeSet::new(), Vec::new());
    let mut due = due.into_iter();
    let mut wanted = DUE_ROWS;
    while room.is_open() {
        let page: Vec<_> = due.by_ref().take(wanted).collect();
        if page.is_empty() { break; }
        // Each one is asked for before the first refusal, so that one more round of reads brings the whole page.
        let read: Vec<_> = page.iter().map(|&iid| read(iid)).collect();
        for (iid, history) in page.into_iter().zip(read.into_iter().collect::<Result<Vec<_>>>()?) {
            let mut counted = count(&history)?;
            let mut bytes = 0_usize;
            for (place, previous) in held {
                let changes = previous.replace_written_sources(&BTreeSet::from([iid]), counted.remove(*place).unwrap_or_default())?;
                bytes = changes.values().map(count_bytes).fold(bytes, usize::saturating_add);
            }
            if !room.take(bytes) { return Ok((taken, histories)); }
            taken.insert(iid);
            if !history.is_empty() { histories.push(history); }
        }
        wanted = wanted.saturating_mul(2);
    }
    Ok((taken, histories))
}

/// The least that the counts of one row version take in a record.
fn count_bytes((_, delta): &(TextLabel, PartitionDelta)) -> usize {
    ROW_BYTES.saturating_add(delta.corpus.frequencies.len().saturating_mul(TERM_BYTES))
}

/// The row of `write` that begins at a later valid time and whose counts under one text index are the largest then, with their
/// bytes. A later write counts it.
pub(crate) fn largest_later_counts(
    write: &StagedWrite, snapshot: &Snapshot, meta: &DbHead, at: u64,
) -> Result<Option<(SectionKey, usize)>> {
    let time = write.tx_key().system_time.0;
    let mut largest: Option<(SectionKey, usize)> = None;
    for (table, written) in write.tables() {
        let (Some(definition), Some(batch)) = (meta.table(table).filter(|definition| !definition.dropped), written.batch()) else { continue };
        let targets: Vec<_> = sql::maintained_targets(table, definition, time)?.into_iter()
            .filter(|target| matches!(target.projection.kind, Kind::SqlText { .. })).collect();
        if targets.is_empty() { continue; }
        let class = if written.placement().is_home() { snapshot.placement(table) } else { written.placement() };
        let visibility = meta.visibility(table).cloned();
        for row in 0..batch.len() {
            let begins = batch.view().header(row)?.valid_time.lower().0;
            if begins <= time { continue; }
            let event = batch.view().read_event(row)?;
            if !matches!(event.operation, StoredOperation::Put(_)) { continue; }
            let labels = statistics_label(&event, visibility.as_ref(), snapshot).into_iter().collect();
            for target in &targets {
                let entries = sql::current_text_entries(target, class, std::slice::from_ref(&event), at, begins)?;
                let bytes = sql_source_deltas(at, begins, &entries, &labels, snapshot, &target.key)?.values()
                    .flat_map(BTreeMap::values).map(count_bytes).fold(0, usize::saturating_add);
                if largest.as_ref().is_none_or(|(_, most)| bytes > *most) { largest = Some((target.key.clone(), bytes)); }
            }
        }
    }
    Ok(largest)
}

/// Gives the changes of a place to the erase of the same decision that corrects it.
pub(crate) fn join_erase(publication: &mut TextPublication<'_>, key: &SectionKey, place: &[u8], changes: SourceDeltas) {
    if let TextPublication::Author { erases, .. } = publication
        && let Some(edit) = erases.get_mut(&(key.clone(), place.to_vec()))
    {
        edit.changes = changes;
    }
}

fn publish_sql_edit(
    meta: &mut DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>, edit: SqlTextWriteEdit,
) -> Result<()> {
    let cut = meta.head();
    let current = meta.current_text_checkpoint(key, place, visibility);
    match edit {
        SqlTextWriteEdit::Advance(changes) => {
            let previous = current.filter(|epochs| fits(Edit::Advance, sql_held(Some(epochs)))).ok_or_else(crate::errors::invalid_record)?;
            let floor = meta.floor_version();
            let changed = changes.keys().map(|version| version.iid).collect::<BTreeSet<_>>();
            let next = previous.apply_sources(cut, changes, floor)?;
            meta.install_text_epoch_update(key.clone(), place.to_vec(), next, changed);
        }
        SqlTextWriteEdit::Initialize(observed) => {
            if !fits(Edit::Count, sql_held(current)) { return Err(crate::errors::invalid_record()); }
            let next = PlaceEpochs::from_sources(cut, visibility, observed)?;
            let next = match meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) {
                Some(previous) => previous.with_restored_successor(next),
                None => next,
            };
            meta.install_text_epochs(key.clone(), place.to_vec(), next);
        }
    }
    Ok(())
}

fn rows_after_write(
    table: &TableRef, snapshot: &Snapshot, histories: &dyn RowHistories, events: &[StoredEvent],
) -> Result<BTreeMap<Iid, Vec<StoredEvent>>> {
    let mut rows = BTreeMap::new();
    if snapshot.contains_table(table) {
        for history in histories.catalog_rows(table)? {
            if let Some(first) = history.first() { rows.insert(first.iid, history.to_vec()); }
        }
    }
    for event in events {
        rows.entry(event.iid).or_default().push(event.clone());
    }
    Ok(rows)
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
    let Some(definition) = meta.table(table).filter(|definition| !definition.dropped && snapshot.contains_table(table)) else {
        return Ok(uncounted);
    };
    let targets: Vec<_> = sql::maintained_targets(table, definition, time)?.into_iter()
        .filter(|target| matches!(target.projection.kind, Kind::SqlText { .. })).collect();
    let class = snapshot.placement(table);
    let visibility = meta.visibility(table).cloned();
    let column = visibility.as_ref().map(|label| label.column.as_str());
    for history in histories.catalog_rows(table)? {
        let labels = history.iter().filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
        let times: BTreeSet<_> = history.iter().map(|event| event.valid_time.lower().0).filter(|from| *from > time).chain([time]).collect();
        for (target, &time) in targets.iter().flat_map(|target| times.iter().map(move |time| (target, time))) {
            let entries = sql::current_text_entries(target, class, history, at, time)?;
            for (place, sources) in sql_source_deltas(at, time, &entries, &labels, snapshot, &target.key)? {
                if !begun.contains(&target.key) && counts_held(meta, &target.key, &place, column) { continue; }
                add_uncounted(&mut uncounted, &target.key, place, sources, room)?;
            }
        }
    }
    Ok(uncounted)
}

/// Whether `meta` holds counts of `place`, so that no later write counts all its rows.
pub(crate) fn counts_held(meta: &DbHead, key: &SectionKey, place: &[u8], visibility: Option<&str>) -> bool {
    meta.current_text_checkpoint(key, place, visibility).is_some() || meta.holds_text_partials(key, place)
}

/// Adds the counts `sources` of one row. Of two counts of one version it keeps the larger.
pub(crate) fn add_uncounted(
    uncounted: &mut UncountedRows, key: &SectionKey, place: Vec<u8>, sources: SourceDeltas, room: &mut RecordRoom,
) -> Result<()> {
    let held = uncounted.entry(key.clone()).or_default().entry(place).or_default();
    for (version, counted) in sources {
        let terms = counted.1.corpus.frequencies.len();
        if held.get(&version).is_some_and(|(_, held)| held.corpus.frequencies.len() >= terms) { continue; }
        room.take(terms.saturating_mul(TERM_BYTES))?;
        held.insert(version, counted);
    }
    Ok(())
}

fn rebuild_partitions<'a>(
    target: &IndexTarget<'_>, class: &PlacementClass, rows: impl IntoIterator<Item = &'a Vec<StoredEvent>>,
    snapshot: &Snapshot, visibility: Option<&Visibility>, at: u64, time: i64, due_places: &BTreeSet<&[u8]>,
) -> Result<PlaceSourceDeltas> {
    let mut rebuilt = PlaceSourceDeltas::new();
    for history in rows {
        let entries = sql::current_text_entries(target, class, history, at, time)?;
        let labels = history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect();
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
    if corrected.is_some_and(|evidence| evidence.has_sources()) && !meta.has_unbacked_text_checkpoints(table) {
        return Ok(());
    }
    let class = snapshot.placement(table);
    // An erase never clears a shared place's partials or its published history, and nothing recounts it here: the erased
    // rows' contributions leave the partial of the owner of their cells (SHARD-v2 R57 §3.1, R51).
    let shared = |meta: &DbHead, place: &[u8]| meta.holds_text_place_partials(table, place);
    if class.is_home() {
        if !corrected.is_some_and(|evidence| evidence.covers_place(table, HOME)) {
            meta.clear_text_place_epochs(table, HOME);
        }
        return Ok(());
    }
    if !meta.table(table).is_some_and(|definition| {
        definition.maintained_sql_indexes(i64::MIN).any(|declaration| declaration.kind == sql::SEARCH_KIND)
    }) {
        return Ok(());
    }
    let (id, iid, erased) = match effect {
        Effect::Erase { id, .. } => (id, None, None),
        Effect::EraseIid { id, iid, .. } => (id, Some(*iid), None),
        Effect::EraseVersions { id, iid, versions, .. } => (id, Some(*iid), Some(versions)),
        _ => return Ok(()),
    };
    if class.column() == Some("_id") {
        let place = rtdb_fold_persisted::live::sql_place_key(table, class, id, None)?;
        if !corrected.is_some_and(|evidence| evidence.covers_place(table, &place)) && !shared(&*meta, &place) {
            meta.clear_text_place_epochs(table, &place);
        }
    } else if let Some(iid) = iid {
        for event in histories.history(table, iid)? {
            if erased.is_some_and(|versions| !versions.iter().any(|version| {
                version.time == event.system_from && version.ordinal == event.header().ordinal()
            })) {
                continue;
            }
            if let StoredOperation::Put(cells) = &event.operation {
                let place = sql::put_place(table, class, cells)?;
                if !corrected.is_some_and(|evidence| evidence.covers_place(table, &place)) && !shared(&*meta, &place) {
                    meta.clear_text_place_epochs(table, &place);
                }
            }
        }
    }
    Ok(())
}

fn sql_source_deltas(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<PlaceSourceDeltas> {
    let mut sources = BTreeMap::<VersionId, Vec<_>>::new();
    for entry in entries {
        sources.entry(entry.version).or_default().push(entry);
    }
    let mut places = PlaceSourceDeltas::new();
    for (version, entries) in sources {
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
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>, labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<LabelDeltas> {
    let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL text statistics entry");
    let entries: Vec<_> = entries.into_iter().collect();
    let mut partitions = labelled_corpus_deltas(at, time, entries.iter().copied(), labels)?;
    for entry in entries {
        let (key, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt)?;
        let (place, rest) = split_ordered_place(key).ok_or_else(corrupt)?;
        if rest.first() != Some(&TEXT_DOCUMENT) { continue; }
        let sign = match entry.sign { Sign::Plus => 1, Sign::Minus => -1 };
        let label = labels.get(&entry.version).ok_or_else(corrupt)?;
        let labels = partitions.entry(place).or_default();
        for boundary in [slice.from, slice.to].into_iter().filter(|at| time < *at && *at < i64::MAX) {
            *labels.entry(*label).or_default().expiries.entry(boundary).or_default() += sign;
        }
    }
    for delta in partitions.values_mut().flat_map(BTreeMap::values_mut) {
        delta.expiries.retain(|_, count| *count != 0);
    }
    Ok(partitions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::index::derive::version_of;
    use rtdb_format::derived::IndexDeclaration;
    use rtdb_value::{
        id::EntityId,
        ordered::StructFields,
        position::TxId,
        time::{EventPosition, Interval},
        timestamp::Timestamp,
        value::Value,
    };

    #[test]
    fn sql_text_write_evidence_replays_the_numeric_seed_and_signed_boundary_transition() -> Result<()> {
        use rtdb_fold_persisted::sections::{SqlTextWriteProjections, TextWriteProjections};
        use rtdb_text_epochs::epochs::{CorpusDelta, PartitionDelta};
        use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed};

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

    fn put(id: u8, region: &str, body: &str, valid_time: Interval) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) }),
            origin: None, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("region".into(), Value::Utf8(region.into())),
                ("body".into(), Value::Utf8(body.into())),
                (rtdb_format::SystemColumn::WrittenBasis.name().into(),
                    Value::Binary(rtdb_value::coord::Cut::new([1; 16], 1).to_bytes().to_vec())),
            ])),
        }
    }

    #[test]
    fn a_boundary_that_passes_reads_only_the_rows_that_it_starts_or_ends() -> Result<()> {
        use rtdb_value::coord::{Cut, SpaceId, TimedCut};

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let table = TableRef::new("public", "docs");
        let declaration = IndexDeclaration {
            table: table.clone(), name: "by_body".into(), kind: sql::SEARCH_KIND, columns: vec!["body".into()],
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
        let class = PlacementClass::PlaceBy { column: "region".into() };
        let declaration = IndexDeclaration {
            table, name: "by_body".into(), kind: sql::SEARCH_KIND, columns: vec!["body".into()],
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
        let delta = sql::write_entries(&targets, &events, &[], &class).unwrap();
        let partitions = sql_partitions(1, 10, &delta[&targets[0].key], &labels).unwrap();
        let east = &partitions[&EntityId::String("east".into()).handle_bytes()][&None];
        let west = &partitions[&EntityId::String("west".into()).handle_bytes()][&None];
        assert_eq!(east.corpus.documents, 2);
        assert_eq!(east.corpus.length, 3);
        assert_eq!(east.corpus.frequencies[b"fox".as_slice()], 2);
        assert_eq!(east.expiries, BTreeMap::from([(20, 1)]));
        assert_eq!(west.corpus.documents, 0);
        assert_eq!(west.expiries, BTreeMap::from([(15, 1), (30, 1)]));
        assert!(!partitions.contains_key(HOME));
    }
}
