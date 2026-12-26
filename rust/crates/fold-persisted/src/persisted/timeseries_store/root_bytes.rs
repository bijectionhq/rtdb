//! What the instant series of a database take on the schema page of its root, and the refusal of samples beyond it.

use std::collections::BTreeSet;

use rtdb_typed::instant::{Edit, MAX_INSTANT_SERIES_BYTES, Op};
use rtdb_value::error::{Anomaly, Result};

use super::{InstantSeriesManifest, PersistedTimeSeriesBlock};
use super::store_step::{RootPart, root_add, root_charge, root_excess};
use crate::catalog::roots::ROOT_PAGE_BYTES;

// The series share their page with the other sections of the schema, and an erase over the limit still adds to them.
const _: () = assert!(MAX_INSTANT_SERIES_BYTES <= ROOT_PAGE_BYTES / 4);

fn block_bytes(block: &PersistedTimeSeriesBlock) -> usize {
    let masks = std::iter::once(block.retractions.base()).chain(block.retractions.deltas().iter().map(|(_, mask)| mask));
    let block = root_charge(RootPart::Block { payload: block.bytes.len() });
    masks.map(|mask| root_charge(RootPart::Mask { serialized: mask.serialized_size() })).fold(block, root_add)
}

fn edit_bytes(edit: &Edit) -> usize {
    let named = [edit.table.schema.len(), edit.table.name.len(), edit.place.len(), edit.series_id.len(), edit.key_payload.len(), edit.label.len()];
    let bytes = named.into_iter().fold(root_charge(RootPart::Edit), root_add);
    let Op::Put(sample) = &edit.op else { return bytes };
    [&sample.value, &sample.label].into_iter().chain(&sample.units)
        .map(|field| root_charge(RootPart::SampleField { bytes: field.len() })).fold(bytes, root_add)
}

impl InstantSeriesManifest {
    /// At least the bytes that [`InstantSeriesManifest::encode_standalone`] answers, without encoding anything.
    pub fn root_bytes(&self) -> usize {
        let names = |lengths: &[usize]| lengths.iter().copied().fold(root_charge(RootPart::NamedEntry), root_add);
        let tables = self.registered_tables.keys().chain(self.erased.keys()).map(|table| names(&[table.schema.len(), table.table.len()]));
        let series = self.series.iter().map(|(key, store)| {
            let entry = names(&[key.table.schema.len(), key.table.table.len(), key.place.len(), key.series_id.len()]);
            store.blocks().iter().map(block_bytes).fold(entry, root_add)
        });
        let edits = self.events.values().flatten().map(|(_, edit)| edit_bytes(edit));
        let header = root_charge(RootPart::Manifest { times: self.edit_times.len() });
        let marks = self.erased.values().map(|marks| root_charge(RootPart::EraseSpans { count: marks.spans().len() }));
        tables.chain(series).chain(edits).chain(marks).fold(header, root_add)
    }

    /// Refuses a decision that puts samples where these series, which hold its `edits` already, take more than `limit` bytes of
    /// a root. A decision that only removes passes, also above the limit.
    pub fn require_room(&self, edits: &[Edit], limit: usize) -> Result<()> {
        let tables = edits.iter().filter(|edit| matches!(edit.op, Op::Put(_)))
            .map(|edit| format!("{}.{}", edit.table.schema, edit.table.name)).collect::<BTreeSet<_>>();
        let measured = (!tables.is_empty()).then(|| self.root_bytes());
        let Some(bytes) = root_excess(measured, limit) else { return Ok(()) };
        let tables = tables.into_iter().collect::<Vec<_>>().join(", ");
        Err(Anomaly::from_code(crate::errors::INSTANT_SERIES_FULL, format!(
            "Nothing was written. With the samples for {tables} the instant series of the database take {bytes} bytes of its root, and \
            {limit} is the most. An erase of units frees the bytes of their samples at once. A removal frees them once the history \
            floor has passed it. Keep samples in this number in a table with rows",
        )).with_context("tables", tables.into()).with_context("limit", (limit as u64).into()))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::{instant::Sample, model::TableName};
    use rtdb_value::{coord::Version, id::TableRef};

    use super::*;
    use crate::persisted::timeseries_store::InstantSeriesDelta;

    fn edit(series: u8, op: Op) -> Edit {
        Edit { table: TableName::new("app", "samples").unwrap(), place: vec![1], series_id: vec![series], key_payload: vec![2], label: vec![3], op }
    }

    fn put(series: u8, at_micros: i64) -> Edit {
        edit(series, Op::Put(Sample {
            at_micros, value: vec![series; 20], label: vec![3], units: [vec![series; 8]].into(),
            accepted_micros: Some(at_micros), expires_micros: Some(at_micros + 1), expires_after_micros: None,
        }))
    }

    /// Commits of puts, repeated puts and removals over three series.
    fn history(commits: u64) -> Result<InstantSeriesManifest> {
        let mut manifest = InstantSeriesManifest::new();
        for version in 1..=commits {
            let at = version as i64;
            let series = (version % 3) as u8;
            let edits = match version % 7 {
                5 => vec![edit(series, Op::Point(at - 3))],
                6 => vec![edit(series, Op::Span { from: at - 20, to: Some(at - 10) })],
                many => (0..=many as i64).map(|n| put(series, at + n)).collect(),
            };
            let registrations = if version == 1 { vec![TableRef::new("app", "samples")] } else { Vec::new() };
            manifest.apply_delta(&InstantSeriesDelta { version: Version(version), registrations, edits })?;
        }
        Ok(manifest)
    }

    #[test]
    fn a_charge_saturates_without_changing_the_removal_exemption() {
        assert_eq!(root_charge(RootPart::Manifest { times: 0 }), 64);
        assert_eq!(root_charge(RootPart::Manifest { times: usize::MAX / 64 }), usize::MAX);
        assert_eq!(root_charge(RootPart::EraseSpans { count: usize::MAX }), usize::MAX);
        let block = root_charge(RootPart::Block { payload: usize::MAX - 257 });
        let mask = root_charge(RootPart::Mask { serialized: 1 });
        assert_eq!((block, mask), (usize::MAX - 1, 33));
        let total = root_add(block, mask);
        assert_eq!(root_excess(Some(total), usize::MAX - 1), Some(usize::MAX));
        assert_eq!(root_excess(Some(total), usize::MAX), None);
        assert_eq!(root_excess(None, 0), None);
    }

    /// (Unrun.)
    #[test]
    fn the_estimate_is_never_below_the_encoded_bytes() -> Result<()> {
        let bounded = |manifest: &InstantSeriesManifest| -> Result<usize> {
            let (encoded, estimate) = (manifest.encode_standalone()?.len(), manifest.root_bytes());
            assert!(encoded <= estimate, "{encoded} encoded and {estimate} estimated");
            assert!(estimate <= encoded * 6 + 256, "{encoded} encoded and {estimate} estimated");
            Ok(estimate)
        };
        bounded(&InstantSeriesManifest::new())?;
        for commits in [1, 7, 60, 200] { bounded(&history(commits)?)?; }
        let mut settled = history(200)?;
        let before = bounded(&settled)?;
        settled.compact_through(Version(150))?;
        assert!(bounded(&settled)? < before, "a raised floor takes the edits below it");
        Ok(())
    }

    /// (Unrun.)
    #[test]
    fn only_a_decision_that_puts_samples_is_refused() -> Result<()> {
        let manifest = history(20)?;
        let bytes = manifest.root_bytes();
        manifest.require_room(&[put(1, 9)], bytes)?;
        let refused = manifest.require_room(&[edit(1, Op::Point(4)), put(1, 9)], bytes - 1).unwrap_err();
        assert_eq!(refused.code, crate::errors::INSTANT_SERIES_FULL);
        assert!(refused.message.as_deref().is_some_and(|text| text.contains("app.samples")));
        manifest.require_room(&[edit(1, Op::Point(4)), edit(2, Op::Span { from: 0, to: None })], 0)?;
        manifest.require_room(&[], 0)
    }
}
