//! Admission for the resident series index, retained feed and paged directory.
//! Prices depend on logical length, so installing a checkpoint cannot buy room.
use super::{Edit, InstantSeriesManifest, Op, Sample, TableRef, Version, values};
use super::store_step::{RootPart, root_add, root_charge, root_excess};
use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod budget_step;
use budget_step::{directory_bytes, is_projected, total};

fn named(lengths: &[usize]) -> usize {
    total(root_charge(RootPart::NamedEntry), lengths)
}

// Reserve one directory entry per occurrence, even when two values deduplicate.
// A page reference takes 72 bytes plus its tag and a share of the enclosing branches.
pub(super) fn sample_bytes(row: &Sample, length: u64) -> usize {
    let width = crate::catalog::SeriesPages::WIDTH as u64;
    let directory = directory_bytes(length / width, length % width != 0);
    let bytes = root_add(128, usize::try_from(directory).unwrap_or(usize::MAX));
    std::iter::once(&row.label).chain(&row.units)
        .map(|field| root_charge(RootPart::SampleField { bytes: field.len() })).fold(bytes, root_add)
}

fn edit_bytes(edit: &Edit, projected: bool) -> usize {
    let fields = [edit.table.schema.len(), edit.table.name.len(), edit.place.len(),
        edit.series_id.len(), edit.key_payload.len(), edit.label.len()];
    let bytes = total(root_charge(RootPart::Edit), &fields);
    let Op::Put(row) = &edit.op else { return bytes };
    let length = if projected {
        let Ok((_, length)) = values::reference(&row.value) else { return usize::MAX };
        length
    } else { row.value.len() as u64 };
    root_add(bytes, sample_bytes(row, length))
}

impl InstantSeriesManifest {
    pub(super) fn recount_feed(&mut self) {
        self.feed_bytes = self.events.iter().fold(0, |held, (at, edits)| {
            edits.iter().map(|(_, edit)| edit_bytes(edit, is_projected(at.0, self.value_through))).fold(held, root_add)
        });
    }

    pub(super) fn charge_edits(&mut self, version: Version, edits: &[Edit]) {
        self.feed_bytes = edits.iter().map(|edit| edit_bytes(edit, is_projected(version.0, self.value_through)))
            .fold(self.feed_bytes, root_add);
    }

    /// The filtered fork keeps only the slots and events in its address domain.
    pub fn retain_addresses(&mut self, admits: impl Fn(&TableRef, &[u8], &[u8]) -> bool) {
        self.series.retain(|key, _| admits(&key.table, &key.place, &key.series_id));
        self.events.retain(|_, edits| {
            edits.retain(|(_, edit)| admits(&edit.table.table_ref(), &edit.place, &edit.series_id));
            !edits.is_empty()
        });
        self.recount_feed();
    }

    /// Uses the totals built at block and edit admission, independent of history depth.
    pub fn catalog_bytes(&self) -> usize {
        let tables = self.registered_tables.keys().chain(self.erased.keys())
            .map(|table| named(&[table.schema.len(), table.table.len()]));
        let series = self.series.iter().map(|(key, store)| {
            let name = named(&[key.table.schema.len(), key.table.table.len(), key.place.len(), key.series_id.len()]);
            root_add(name, store.catalog_bytes)
        });
        let marks = self.erased.values().map(|marks| root_charge(RootPart::EraseSpans { count: marks.spans().len() }));
        let header = root_charge(RootPart::Manifest { times: self.edit_times.len() });
        tables.chain(series).chain(marks).fold(root_add(header, self.feed_bytes), root_add)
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
    assert_eq!(sample_bytes(&row, size) - sample_bytes(&row, size - 1), 96);
    let table = rtdb_typed::model::TableName::new("app", "samples").unwrap();
    let mut manifest = InstantSeriesManifest::new();
    let edit = Edit { table: table.clone(), place: vec![1], series_id: vec![2], key_payload: vec![],
        label: row.label.clone(), op: Op::Put(row) };
    manifest.apply_delta(&super::InstantSeriesDelta {
        version: Version(1), registrations: vec![table.table_ref()], edits: vec![edit.clone()],
    })?;
    let size = manifest.catalog_bytes();
    assert!(size < 4096);
    manifest.require_room(std::slice::from_ref(&edit), size)?;
    assert!(manifest.require_room(&[edit], size - 1).is_err());
    let (projected, _, _) = manifest.checkpoint_values(Version(1), &Default::default())?;
    let reopened = InstantSeriesManifest::decode_standalone(&projected.encode_standalone()?)?;
    assert_eq!(reopened.catalog_bytes(), size);
    Ok(())
}
