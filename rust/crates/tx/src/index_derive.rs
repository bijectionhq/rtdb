//! Apply of SQL indexes over prefetched changed-row histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    index::sql,
    history::DbHead,
    live::StagedWrite,
    meta::BranchTable,
    snapshot::Snapshot,
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{derive::IndexTarget, projection::{Kind, TEXT_DOCUMENT, VersionId}, router::CommittedRouter, section::{IndexDelta, SectionKey, Sign, SignedEntry, ValidSlice}, text::epochs::{PlaceEpochs, SourceDeltas, TextLabel, source_label_deltas}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Iid, PlacementClass, TableRef}, index_key::split_ordered_place, labels::Visibility};

use crate::typed::derive::{LabelDeltas, RowHistories, key_terms, labelled_corpus_deltas, statistics_label};
use crate::transact::Effect;

const HOME: &[u8] = b"";
type PlaceSourceDeltas = BTreeMap<Vec<u8>, SourceDeltas>;

pub(crate) fn needs_epoch_rows(
    meta: &DbHead, definition: &BranchTable, table: &TableRef, place: &[u8], time: i64,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<bool> {
    let visibility = Visibility::builtin(table).or(definition.visibility.as_ref()).map(|label| label.column.as_str());
    for declaration in definition.maintained_sql_indexes().filter(|declaration| declaration.kind == sql::SEARCH_KIND) {
        for target in sql::targets(declaration, definition.generation)? {
            if text_erase.is_some_and(|evidence| evidence.covers(&target.key, place)) { continue; }
            if meta.current_text_checkpoint(&target.key, place, visibility)
                .is_none_or(|checkpoint| !checkpoint.due_partitions(time).is_empty())
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Derives SQL entries at apply over the same row history used by file repair.
pub(crate) fn derive_write<'a>(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &mut DbHead, routers: &'a [CommittedRouter],
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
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
        if text.peek().is_none() {
            delta.extend(table_delta);
            continue;
        }
        let visibility = meta.visibility(table).cloned();
        let labels = before.iter().flatten().chain(&events)
            .filter_map(|event| statistics_label(event, visibility.as_ref(), snapshot)).collect();
        let mut rows = None;
        let time = write.tx_key().system_time.0;
        let cut = meta.head();
        let floor = Version(meta.raised_floor().map_or(0, |floor| floor.position));
        let visibility_column = visibility.as_ref().map(|label| label.column.as_str());
        for target in text {
            let mut places = sql_source_deltas(at, time, &table_delta[&target.key], &labels, snapshot, &target.key)?;
            if class.is_home() { places.entry(HOME.to_vec()).or_default(); }
            let mut work = Vec::new();
            for (place, changes) in places {
                if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }
                let previous = meta.current_text_checkpoint(&target.key, &place, visibility_column).cloned();
                let due = previous.as_ref().map_or_else(BTreeSet::new, |checkpoint| checkpoint.due_partitions(time));
                work.push((place, changes, previous, due));
            }
            let mut rebuilt = PlaceSourceDeltas::new();
            if work.iter().any(|(_, _, previous, due)| previous.is_none() || !due.is_empty()) {
                if rows.is_none() { rows = Some(rows_after_write(table, snapshot, histories, &events)?); }
                let due_places = work.iter().filter(|(_, _, previous, due)| previous.is_none() || !due.is_empty())
                    .map(|(place, ..)| place.as_slice()).collect();
                rebuilt = rebuild_partitions(
                    target, class, rows.as_ref().expect("loaded the owner corpus").values(),
                    snapshot, visibility.as_ref(), at, time, &due_places,
                )?;
            }
            for (place, changes, previous, due) in work {
                let observed = rebuilt.remove(&place).unwrap_or_default();
                let next = match previous {
                    Some(previous) if previous.has_live_source_history() => {
                        let changes = previous.reconcile_sources(&due, changes, observed)?;
                        previous.apply_sources(cut, changes, floor)?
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
                        next
                    }
                    None => {
                        let next = PlaceEpochs::from_sources(cut, visibility_column, observed)?;
                        match meta.text_epochs(&target.key, &place).filter(|epochs| epochs.matches_visibility(visibility_column)) {
                            Some(previous) => previous.with_restored_successor(next),
                            None => next,
                        }
                    }
                };
                meta.install_text_epochs(target.key.clone(), place, next);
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
) -> Result<()> {
    let class = snapshot.placement(table);
    if class.is_home() {
        meta.clear_text_epochs(table);
        return Ok(());
    }
    if !meta.table(table).is_some_and(|definition| {
        definition.maintained_sql_indexes().any(|declaration| declaration.kind == sql::SEARCH_KIND)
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
        meta.clear_text_place_epochs(table, &place);
    } else if let Some(iid) = iid {
        for event in histories.history(table, iid)? {
            if erased.is_some_and(|versions| !versions.iter().any(|version| {
                version.time == event.system_from && version.ordinal == event.header().ordinal()
            })) {
                continue;
            }
            if let StoredOperation::Put(cells) = &event.operation {
                let place = sql::put_place(table, class, cells)?;
                meta.clear_text_place_epochs(table, &place);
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
    fn placed_sql_text_deltas_keep_corpora_and_deadlines_under_the_signed_locality() {
        let table = TableRef::new("public", "docs");
        let class = PlacementClass::PlaceBy { column: "region".into() };
        let declaration = IndexDeclaration {
            table, name: "by_body".into(), kind: sql::SEARCH_KIND, columns: vec!["body".into()],
            partition_columns: vec![], generation: 1,
            spec: b"\x01\x01\x06simple".to_vec(),
        };
        let targets = sql::targets(&declaration, 0).unwrap();
        let put = |id, region: &str, body: &str, valid_time| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) }),
            origin: None, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("region".into(), Value::Utf8(region.into())),
                ("body".into(), Value::Utf8(body.into())),
            ])),
        };
        let events = [
            put(1, "east", "fox fox", Interval::from_micros(0, 20).unwrap()),
            put(2, "west", "dog", Interval::from_micros(15, 30).unwrap()),
            put(3, "east", "fox", Interval::ALL),
        ];
        let labels = events.iter().map(|event| (super::super::version_of(event), None)).collect();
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
