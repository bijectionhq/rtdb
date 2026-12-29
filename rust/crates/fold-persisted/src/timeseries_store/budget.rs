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
use budget_step::{is_projected, sample_storage, total};
use budget_w43_step::{ROUTE, catalog_delta, exact_charge, orphaned_time, route_bytes};

fn named(lengths: &[usize]) -> usize {
    total(root_charge(RootPart::NamedEntry), lengths)
}

// Reserve one directory entry per occurrence, even when two values deduplicate.
// Include the inverse allocation index as well as the ordered extent list.
pub(super) fn sample_bytes(row: &Sample, length: u64) -> usize {
    let bytes = sample_storage(length, crate::series_pages::SeriesPages::WIDTH as u64, ROUTE);
    std::iter::once(&row.label).chain(&row.units)
        .map(|field| root_charge(RootPart::SampleField { bytes: field.len() })).fold(bytes, root_add)
}

fn edit_bytes(edit: &Edit, projected: bool) -> usize {
    let fields = [edit.table.schema.len(), edit.table.name.len(), edit.place.len(),
        edit.series_id.len(), edit.key_payload.len(), edit.label.len()];
    let bytes = total(budget_w43_step::routed(root_charge(RootPart::Edit)), &fields);
    let Op::Put(row) = &edit.op else { return bytes };
    let length = budget_w43_step::logical_length(projected, row.value.len() as u64, || {
        values::reference(&row.value).ok().map(|(_, length)| length)
    });
    budget_w43_step::put_charge(bytes, length.map(|len| sample_bytes(row, len)))
}

fn table_bytes(table: &TableRef) -> usize {
    budget_w43_step::routed(named(&[table.schema.len(), table.table.len()]))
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
        // A capped sum has lost the excess. Subtract only from an exact
        // total, otherwise price the survivors once after removing the prefix.
        let mut remaining = exact_charge(self.feed_bytes);
        for (&at, edits) in self.events.clone().range(..floor) {
            for edit in edits.values() {
                remaining = remaining.and_then(|held| {
                    let retired = edit_bytes(edit, is_projected(at.0, self.value_through));
                    budget_w43_step::feed_debit(held, retired)
                });
            }
            self.events.remove(&at);
        }
        if let Some(bytes) = remaining { self.feed_bytes = bytes; }
        else { self.recount_feed(); }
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
        self.prune_edit_times();
        self.recount_feed();
        self.recount_catalog();
    }

    pub(super) fn prune_edit_times(&mut self) {
        for &key in self.edit_times.clone().keys() {
            if orphaned_time(self.events.contains_key(&key.1)) { self.edit_times.remove(&key); }
        }
    }

    fn fixed_bytes(&self) -> usize {
        let header = root_charge(RootPart::Manifest { times: self.edit_times.len() });
        budget_w43_step::fixed_charge(header, self.feed_bytes, self.edit_times.len(), !self.is_empty())
    }

    fn mark_bytes(&self, table: &TableRef) -> usize {
        self.erased.get(table).map_or(0, |marks| root_add(table_bytes(table),
            root_charge(RootPart::EraseSpans { count: marks.spans().len() })))
    }

    /// The deterministic charge for a write, independent of deduplication
    /// and of whether this replica has installed the most recent checkpoint.
    pub fn catalog_bytes(&self) -> usize {
        root_add(self.fixed_bytes(), self.catalog_bytes)
    }

    pub(super) fn recount_catalog(&mut self) {
        let tables = self.registered_tables.keys().map(table_bytes);
        let series = self.series.iter().map(|(key, store)| series_bytes(key, store));
        let marks = self.erased.keys().map(|table| self.mark_bytes(table));
        self.catalog_bytes = tables.chain(series).chain(marks).fold(0, root_add);
    }

    fn table_changes(&self, old: &Self) -> (usize, usize) {
        let mut removed = 0;
        let mut added = 0;
        for table in super::records::changed(&old.registered_tables, &self.registered_tables) {
            (removed, added) = budget_w43_step::registration_delta(
                (removed, added), table_bytes(table),
                old.registered_tables.contains_key(table), self.registered_tables.contains_key(table),
            );
        }
        for table in self.erased.by_table.changed(&old.erased.by_table) {
            (removed, added) = budget_w43_step::accumulate((removed, added), old.mark_bytes(table), self.mark_bytes(table));
        }
        (removed, added)
    }

    /// Only changed paths contribute. A saturated predecessor has no
    /// reversible delta, so recover the exact price from the new image.
    pub(super) fn update_catalog(&mut self, old: &Self) {
        let (mut removed, mut added) = self.table_changes(old);
        for key in self.series.changed(&old.series) {
            let before = old.series.get(key).map_or(0, |store| series_bytes(key, store));
            let after = self.series.get(key).map_or(0, |store| series_bytes(key, store));
            (removed, added) = budget_w43_step::accumulate((removed, added), before, after);
        }
        if let Some(bytes) = catalog_delta(old.catalog_bytes, removed, added) {
            self.catalog_bytes = bytes;
        } else {
            self.recount_catalog();
        }
    }

    /// The candidate already includes the entire atomic decision and any erasures.
    pub fn require_room(&self, edits: &[Edit], limit: usize) -> Result<()> {
        let puts = edits.iter().any(|edit| matches!(edit.op, Op::Put(_)));
        if root_excess(budget_w43_step::write_charge(puts, || self.catalog_bytes()), limit).is_none() { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::INSTANT_SERIES_FULL,
            "The write exceeds the database's instant series metadata budget")
            .with_context("limit", (limit as u64).into()))
    }
}

#[test]
fn sample_storage_rounds_only_the_last_page_and_caps_the_whole_charge() {
    let header = 128 + ROUTE + 5 * 128;
    assert_eq!(sample_storage(0, 4, ROUTE), header);
    for length in 1..=4 {
        assert_eq!(sample_storage(length, 4, ROUTE), header + 5 * 96);
    }
    assert_eq!(sample_storage(5, 4, ROUTE), header + 10 * 96);
    assert_eq!(sample_storage(u64::MAX, 1, ROUTE), usize::MAX);
    assert_eq!(sample_storage(1, 1, usize::MAX - 128), usize::MAX);
}

#[test]
fn value_pages_cost_references_and_replay_preserves_the_charge() -> Result<()> {
    let row = Sample { at_micros: 1, accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
        label: vec![1], units: Default::default(), value: vec![3; crate::series_pages::SeriesPages::WIDTH + 1] };
    let size = row.value.len() as u64;
    assert_eq!(sample_bytes(&row, size) - sample_bytes(&row, size - 1), 5 * 96);
    let table = rtdb_schema::model::TableName::new("app", "samples").unwrap();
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

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::InstantSeriesDelta;
    use rtdb_storage_encoding::{coord::{Cut, TimedCut}, key_id::KeyId};
    use rtdb_value::timestamp::Timestamp;

    fn put(id: u8) -> Edit {
        Edit {
            table: rtdb_schema::model::TableName::new("app", "samples").unwrap(),
            place: vec![1], series_id: vec![id], key_payload: vec![], label: vec![1],
            op: Op::Put(Sample {
                at_micros: i64::from(id), accepted_micros: Some(i64::from(id)), expires_micros: None,
                expires_after_micros: None, label: vec![1], units: [vec![id; 8]].into(), value: vec![id],
            }),
        }
    }

    fn assert_price(manifest: &InstantSeriesManifest) {
        let mut counted = manifest.clone();
        counted.recount_feed();
        counted.recount_catalog();
        assert_eq!(manifest.catalog_bytes(), counted.catalog_bytes());
    }

    #[test]
    fn retirement_recovers_from_a_saturated_projected_feed() {
        let mut manifest = InstantSeriesManifest { value_through: 2, ..Default::default() };
        manifest.record_edits(Version(1), &[put(1)]);
        manifest.record_edits(Version(2), &[put(2)]);
        manifest.record_edits(Version(3), &[put(3)]);
        assert_eq!(manifest.feed_bytes, usize::MAX);
        manifest.retire_before(Version(2));
        assert_eq!(manifest.feed_bytes, usize::MAX);
        manifest.retire_before(Version(3));
        assert_eq!(manifest.feed_bytes, edit_bytes(&put(3), false));
        let saturated = InstantSeriesManifest { catalog_bytes: usize::MAX, ..Default::default() };
        manifest.update_catalog(&saturated);
        assert_price(&manifest);
    }

    #[test]
    fn retained_times_and_running_price_follow_surviving_addresses() -> Result<()> {
        let mut manifest = InstantSeriesManifest::new();
        for v in 1..=4 {
            let edit = put(v as u8);
            let cut = TimedCut { basis: Cut::new([1; 16], v), system_time: Timestamp(v as i64) };
            manifest.fold_commit(&InstantSeriesDelta {
                version: Version(v), registrations: vec![edit.table.table_ref()], edits: vec![edit],
            }, cut)?;
            assert_price(&manifest);
        }
        let mut fork = manifest.through(Version(3))?;
        assert_price(&fork);
        fork.retain_addresses(|_, _, id| id != [2]);
        assert_eq!(fork.edit_times.keys().copied().collect::<Vec<_>>(), [(Timestamp(1), Version(1)), (Timestamp(3), Version(3))]);
        assert_eq!(fork.compact_below(Timestamp(3))?.unwrap().retained_floor(), Version(1));
        assert_price(&fork);
        let (mut erased, _) = manifest.close_at(Version(5), &[KeyId::of(&[1; 8])].into())?;
        assert_price(&erased);
        erased.compact_through(Version(6))?;
        assert_price(&erased);
        let restored = InstantSeriesManifest::decode_standalone(&erased.encode_standalone()?)?;
        assert_eq!(restored.catalog_bytes(), erased.catalog_bytes());
        Ok(())
    }

    #[test]
    fn a_floor_without_tables_keeps_its_header_across_cuts() -> Result<()> {
        let mut manifest = InstantSeriesManifest::new();
        manifest.compact_through(Version(3))?;
        let (first, _) = manifest.checkpoint_values(Version(3), &Default::default())?;
        let (later, _) = manifest.checkpoint_values(Version(8), &first)?;
        assert!(later.records_since(&first)?.is_empty());
        later.check_value_cut(Version(8))?;
        Ok(())
    }
}
