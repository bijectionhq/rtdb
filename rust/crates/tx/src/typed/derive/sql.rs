//! Apply of SQL indexes over prefetched changed-row histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    index::sql,
    history::DbHead,
    live::StagedWrite,
    meta::BranchTable,
    snapshot::Snapshot,
};
use rtdb_format::event::StoredEvent;
use rtdb_typed::{
    derive::IndexTarget,
    index::{projection::{Kind, TEXT_DOCUMENT, VersionId}, router::CommittedRouter, section::{IndexDelta, SectionKey, Sign, SignedEntry, ValidSlice}},
    text::epochs::{PartitionDelta, PlaceEpochs, TextLabel},
};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Iid, TableRef}, index_key::split_ordered_place, labels::Visibility};

use super::{RowHistories, key_terms, labelled_corpus_deltas, statistics_label};

const HOME: &[u8] = b"";

pub(crate) fn needs_epoch_rows(
    meta: &DbHead, definition: &BranchTable, table: &TableRef, time: i64,
) -> Result<bool> {
    let visibility = Visibility::builtin(table).or(definition.visibility.as_ref()).map(|label| label.column.as_str());
    for declaration in definition.maintained_sql_indexes().filter(|declaration| declaration.kind == sql::SEARCH_KIND) {
        for target in sql::targets(declaration, definition.generation)? {
            if meta.current_text_checkpoint(&target.key, HOME, visibility)
                .is_none_or(|checkpoint| !checkpoint.due_partitions(time).is_empty())
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Derives SQL entries at apply over the same row history used by file repair.
pub(super) fn derive_write<'a>(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead, routers: &'a [CommittedRouter],
) -> Result<IndexDelta> {
    let mut delta = IndexDelta::new();
    for (table, written) in write.tables() {
        let class = if written.placement().is_home() { snapshot.placement(table) } else { written.placement() };
        let Some(definition) = meta.table(table).filter(|definition| !definition.dropped) else { continue; };
        let mut targets = BTreeMap::new();
        for declaration in definition.maintained_sql_indexes() {
            for target in sql::targets(declaration, definition.generation)? {
                targets.insert(target.key.clone(), target);
            }
        }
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
        let iids: BTreeSet<_> = events.iter().map(|event| event.iid).collect();
        let before = iids.into_iter().map(|iid| histories.history(table, iid)).collect::<Result<Vec<_>>>()?;
        let table_delta = sql::write_entries(&targets, &events, &before, class)?;
        let mut text = targets.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. })).peekable();
        if text.peek().is_some() && class.is_home() {
            let visibility = meta.visibility(table).cloned();
            let labels = before.iter().flatten().chain(&events)
                .filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
            let mut rows = None;
            let time = write.tx_key().system_time.0;
            let floor = Version(meta.raised_floor().map_or(0, |floor| floor.position));
            let visibility_column = visibility.as_ref().map(|label| label.column.as_str());
            for target in text {
                let previous = meta.current_text_checkpoint(&target.key, HOME, visibility_column).cloned();
                let due = previous.as_ref().map_or_else(BTreeSet::new, |checkpoint| checkpoint.due_partitions(time));
                let mut changes = sql_partitions(at, time, &table_delta[&target.key], &labels)?;
                for delta in changes.values_mut() { key_terms(&mut delta.corpus, snapshot, &target.key, HOME); }
                let mut rebuilt = BTreeMap::new();
                if previous.is_none() || !due.is_empty() {
                    if rows.is_none() {
                        rows = Some(rows_after_write(table, snapshot, histories, &events)?);
                    }
                    for history in rows.as_ref().expect("loaded the owner corpus").values() {
                        let entries = sql::current_text_entries(target, class, history, at, time)?;
                        let labels = history.iter().filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
                        for (label, delta) in sql_partitions(at, time, &entries, &labels)? {
                            if previous.is_none() || due.contains(&label) {
                                rebuilt.entry(label).or_insert_with(PartitionDelta::default).accumulate(delta);
                            }
                        }
                    }
                    for delta in rebuilt.values_mut() { key_terms(&mut delta.corpus, snapshot, &target.key, HOME); }
                }
                let next = if let Some(previous) = previous {
                    for label in due {
                        changes.remove(&label);
                        rebuilt.entry(label).or_default();
                    }
                    let mut next = previous.apply(Version(at), time, changes, floor)?;
                    next.replace_partitions(Version(at), floor, rebuilt)?;
                    next
                } else {
                    let next = PlaceEpochs::from_partitions(Version(at), visibility_column, rebuilt)?;
                    match meta.text_epochs(&target.key, HOME).filter(|epochs| epochs.matches_visibility(visibility_column)) {
                        Some(previous) => previous.with_restored_successor(next),
                        None => next,
                    }
                };
                meta.install_text_epochs(target.key.clone(), HOME.to_vec(), next);
            }
        }
        delta.extend(table_delta);
    }
    Ok(delta)
}

fn rows_after_write(
    table: &TableRef, snapshot: &Snapshot, histories: &dyn RowHistories, events: &[StoredEvent],
) -> Result<BTreeMap<Iid, Vec<StoredEvent>>> {
    let mut rows = BTreeMap::new();
    if snapshot.contains_table(table) {
        for history in histories.catalog_rows(table)? {
            if let Some(first) = history.first() { rows.insert(first.iid, history); }
        }
    }
    for event in events {
        rows.entry(event.iid).or_default().push(event.clone());
    }
    Ok(rows)
}

fn sql_partitions(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<BTreeMap<TextLabel, PartitionDelta>> {
    let corrupt = || Anomaly::from_code(rtdb_typed::errors::CORRUPT_SECTION, "Invalid SQL text statistics entry");
    let mut partitions = labelled_corpus_deltas(at, time, entries, labels)?.remove(HOME).unwrap_or_default();
    for entry in entries {
        let (key, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt)?;
        let (place, rest) = split_ordered_place(key).ok_or_else(corrupt)?;
        if rest.first() != Some(&TEXT_DOCUMENT) { continue; }
        if !place.is_empty() { return Err(corrupt()); }
        let sign = match entry.sign { Sign::Plus => 1, Sign::Minus => -1 };
        let label = labels.get(&entry.version).ok_or_else(corrupt)?;
        for boundary in [slice.from, slice.to].into_iter().filter(|at| time < *at && *at < i64::MAX) {
            *partitions.entry(*label).or_default().expiries.entry(boundary).or_default() += sign;
        }
    }
    for delta in partitions.values_mut() {
        delta.expiries.retain(|_, count| *count != 0);
    }
    Ok(partitions)
}
