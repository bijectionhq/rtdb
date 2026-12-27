//! Admission for the resident series index, retained feed and paged directory.
//! Prices depend on logical length, so installing a checkpoint cannot buy room.
use super::{InstantSeriesKey, PersistedTimeSeriesStore, Edit, InstantSeriesManifest, Op, Sample, TableRef, Version, values};
use super::store_step::{RootPart, root_add, root_charge, root_excess};
use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod budget_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod budget_w43_step;
use budget_step::{directory_bytes, is_projected, total};
use budget_w43_step::{ROUTE, revised_total, route_bytes};

fn named(lengths: &[usize]) -> usize {
    total(root_charge(RootPart::NamedEntry), lengths)
}

// Reserve one directory entry per occurrence, even when two values deduplicate.
// Include the inverse allocation index as well as the ordered extent list.
pub(super) fn sample_bytes(row: &Sample, length: u64) -> usize {
    let width = crate::catalog::SeriesPages::WIDTH as u64;
    let directory = directory_bytes(length / width, length % width != 0);
    let directory = usize::try_from(directory).unwrap_or(usize::MAX);
    let bytes = root_add(128 + ROUTE, directory.saturating_mul(5));
    std::iter::once(&row.label).chain(&row.units)
        .map(|field| root_charge(RootPart::SampleField { bytes: field.len() })).fold(bytes, root_add)
}

fn edit_bytes(edit: &Edit, projected: bool) -> usize {
    let fields = [edit.table.schema.len(), edit.table.name.len(), edit.place.len(),
        edit.series_id.len(), edit.key_payload.len(), edit.label.len()];
    let bytes = total(root_add(ROUTE, root_charge(RootPart::Edit)), &fields);
    let Op::Put(row) = &edit.op else { return bytes };
    let length = if projected {
        let Ok((_, length)) = values::reference(&row.value) else { return usize::MAX };
        length
    } else { row.value.len() as u64 };
    root_add(bytes, sample_bytes(row, length))
}

fn table_bytes(table: &TableRef) -> usize {
    root_add(ROUTE, named(&[table.schema.len(), table.table.len()]))
}

fn series_bytes(key: &InstantSeriesKey, store: &PersistedTimeSeriesStore) -> usize {
    let name = named(&[key.table.schema.len(), key.table.table.len(), key.place.len(), key.series_id.len()]);
    store.reserved_bytes(name, route_bytes(store.blocks().len(), false))
}

impl InstantSeriesManifest {
    pub(super) fn recount_feed(&mut self) {
        self.feed_bytes = self.events.iter().fold(0, |held, (at, edits)| {
            edits.iter().map(|(_, edit)| edit_bytes(edit, is_projected(at.0, self.value_through))).fold(held, root_add)
        });
    }

    pub(super) fn retire_before(&mut self, floor: Version) {
        for (&at, edits) in self.events.clone().range(..floor) {
            for edit in edits.values() {
                self.feed_bytes -= edit_bytes(edit, is_projected(at.0, self.value_through));
            }
            self.events.remove(&at);
        }
    }

    pub(super) fn charge_edits(&mut self, version: Version, edits: &[Edit]) {
        self.feed_bytes = edits.iter().map(|edit| edit_bytes(edit, is_projected(version.0, self.value_through)))
            .fold(self.feed_bytes, root_add);
    }

    /// The filtered fork keeps only the slots and events in its address domain.
    pub fn retain_addresses(&mut self, admits: impl Fn(&TableRef, &[u8], &[u8]) -> bool) {
        self.series.retain(|key, _| admits(&key.table, &key.place, &key.series_id));
        for (&version, old) in self.events.clone().iter() {
            let mut edits = old.clone();
            edits.retain(|_, edit| admits(&edit.table.table_ref(), &edit.place, &edit.series_id));
            if edits.is_empty() { self.events.remove(&version); }
            else if edits != *old { self.events.insert(version, edits); }
        }
        self.recount_feed();
    }

    fn fixed_bytes(&self) -> usize {
        let header = root_charge(RootPart::Manifest { times: self.edit_times.len() });
        let routes = route_bytes(self.edit_times.len(), !self.is_empty());
        root_add(routes, root_add(header, self.feed_bytes))
    }

    fn mark_bytes(&self, table: &TableRef) -> usize {
        self.erased.get(table).map_or(0, |marks| root_add(table_bytes(table),
            root_charge(RootPart::EraseSpans { count: marks.spans().len() })))
    }

    /// The deterministic charge for a write, independent of deduplication
    /// and of whether this replica has installed the most recent checkpoint.
    pub fn catalog_bytes(&self) -> usize {
        let tables = self.registered_tables.keys().map(table_bytes);
        let series = self.series.iter().map(|(key, store)| series_bytes(key, store));
        let marks = self.erased.keys().map(|table| self.mark_bytes(table));
        tables.chain(series).chain(marks).fold(self.fixed_bytes(), root_add)
    }

    fn manifest_and_table_changes(&self, old: &Self) -> (usize, usize) {
        let mut removed = if old.is_empty() { 0 } else { old.fixed_bytes() };
        let mut added = self.fixed_bytes();
        for table in super::records::changed(&old.registered_tables, &self.registered_tables) {
            if old.registered_tables.contains_key(table) { removed = root_add(removed, table_bytes(table)); }
            if self.registered_tables.contains_key(table) { added = root_add(added, table_bytes(table)); }
        }
        for table in self.erased.by_table.changed(&old.erased.by_table) {
            removed = root_add(removed, old.mark_bytes(table));
            added = root_add(added, self.mark_bytes(table));
        }
        (removed, added)
    }

    /// Same price as a full recount. An absent catalog has no resident header.
    pub(crate) fn revised_bytes(&self, old: &Self, held: usize) -> Result<usize> {
        if self.is_empty() { return Ok(0); }
        let (mut removed, mut added) = self.manifest_and_table_changes(old);
        for key in self.series.changed(&old.series) {
            if let Some(store) = old.series.get(key) { removed = root_add(removed, series_bytes(key, store)); }
            if let Some(store) = self.series.get(key) { added = root_add(added, series_bytes(key, store)); }
        }
        revised_total(held, removed, added).ok_or_else(|| super::invalid("Inconsistent series byte delta"))
    }

    /// The candidate already includes the entire atomic decision and any erasures.
    pub fn require_room(&self, edits: &[Edit], limit: usize) -> Result<()> {
        let puts = edits.iter().any(|edit| matches!(edit.op, Op::Put(_)));
        if root_excess(puts.then(|| self.catalog_bytes()), limit).is_none() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::INSTANT_SERIES_FULL,
            "The write exceeds the database's instant series metadata budget")
            .with_context("limit", (limit as u64).into()))
    }
}

#[test]
fn value_pages_cost_references_and_replay_preserves_the_charge() -> Result<()> {
    let row = Sample { at_micros: 1, accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
        label: vec![1], units: Default::default(), value: vec![3; crate::catalog::SeriesPages::WIDTH + 1] };
    let size = row.value.len() as u64;
    assert_eq!(sample_bytes(&row, size) - sample_bytes(&row, size - 1), 5 * 96);
    let table = rtdb_typed_model::model::TableName::new("app", "samples").unwrap();
    let mut manifest = InstantSeriesManifest::new();
    let edit = Edit { table: table.clone(), place: vec![1], series_id: vec![2], key_payload: vec![],
        label: row.label.clone(), op: Op::Put(row) };
    manifest.apply_delta(&super::InstantSeriesDelta {
        version: Version(1), registrations: vec![table.table_ref()], edits: vec![edit.clone()],
    })?;
    let size = manifest.catalog_bytes();
    assert!(size < 16 << 10);
    manifest.require_room(std::slice::from_ref(&edit), size)?;
    assert!(manifest.require_room(&[edit], size - 1).is_err());
    let (projected, _) = manifest.checkpoint_values(Version(1), &Default::default())?;
    let reopened = InstantSeriesManifest::decode_standalone(&projected.encode_standalone()?)?;
    assert_eq!(reopened.catalog_bytes(), size);
    Ok(())
}
