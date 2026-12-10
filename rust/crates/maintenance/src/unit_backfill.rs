//! The switch-over scan's read of one older file (SHARD-v2 §5.1 §6 step 2, R56).
//!
//! A database that switches to the scoped erase registers every unit its writes land from `ScopeSwitch{Registering}` on (K3),
//! and every flush and compaction after it writes the fingerprint set of the units its rows hold (K11). The files written before
//! that carry neither: this reads one of them and answers the (unit, cell) pairs its rows attach, which the scan registers at the
//! units' anchors with the owner's markers, and the set of units its rows hold, which the scan writes as the file's sidecar
//! ([`rtdb_fold_persisted::catalog::unit_set_sidecar`]).
//!
//! The read is idempotent and keeps no state: a scan that stopped is run again over the same files, and what it registered
//! already is marked at its owner and is left as it is.

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::{UnitSet, event_units}, io::{open_input, read_page}};
use rtdb_format::{batch::EventBatch, event::PageEvent};
use rtdb_store::{ExpectedObject, ObjectRead};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{cell::Cell, error::Result, time::EventOp};

/// What a file's rows attach: each unit and the cell of the row it is attached to, and the set of the units alone.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileAttachments {
    /// Each (digest of a unit, cell of a row attached to it), where the row's cell is `Cell::Home` for a row of a table no
    /// placement places and otherwise the cell its iid names.
    pub attaches: BTreeSet<([u8; 32], Cell)>,
    /// The fingerprints of the units the rows hold: the sidecar the file is written without.
    pub units: UnitSet,
}

impl FileAttachments {
    /// Observes `events`, the events of one page of a file of a table that is `placed` by its keys' place or is not.
    pub fn observe(&mut self, events: &[PageEvent], placed: bool, memory: &Arc<MemoryBudget>) -> Result<()> {
        let mut fingerprints: BTreeSet<u64> = self.units.iter().collect();
        for event in events.iter().filter(|event| event.op == EventOp::Put) {
            let cell = if placed { Cell::At(event.iid.cell()) } else { Cell::Home };
            for unit in event_units(event, memory)? {
                fingerprints.insert(rtdb_fold_persisted::catalog::unit_fingerprint(&unit.0));
                self.attaches.insert((unit.0, cell));
            }
        }
        self.units = UnitSet::of(fingerprints);
        Ok(())
    }

    /// Observes `page`, a page of a file of a table that is `placed` or is not.
    pub fn observe_page(&mut self, page: &RecordBatch, placed: bool, memory: &Arc<MemoryBudget>) -> Result<()> {
        let events = EventBatch::new(page.clone())?.page_events()?;
        self.observe(&events, placed, memory)
    }
}

/// Reads the data file stored at `key` (as the catalog's descriptor recorded it, `expected`) page by page and answers what its
/// rows attach. The file is charged to `memory` as it is held.
pub async fn scan_file(
    store: &UnitStore, key: &ObjectKey, expected: Option<&ExpectedObject>, placed: bool, memory: &Arc<MemoryBudget>,
) -> Result<FileAttachments> {
    let read = expected.map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let bytes = store.read_object(key, read).await?;
    let _held = memory.reserve(bytes.len())?;
    let (mut reader, _opening) = open_input(std::io::Cursor::new(bytes.to_vec()), memory)?;
    let mut found = FileAttachments::default();
    for page in 0..reader.page_count() {
        let batch = read_page(&mut reader, page, memory)?;
        found.observe_page(batch.as_record_batch(), placed, memory)?;
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
    use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp, unit_digest::UnitDigest, value::Value};

    /// The column a row's units lie in (`rtdb_typed::model::UNITS`).
    const UNITS: &str = "_units";

    fn event(iid: [u8; 16], time: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            iid: Iid(iid), system_from: Timestamp(time), operation, valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
        }
    }

    fn put(units: &[&[u8]]) -> StoredOperation {
        StoredOperation::Put(StructFields::from([
            (UNITS.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into())),
        ]))
    }

    fn page(rows: &[StoredEvent]) -> RecordBatch {
        let fields = StructFields::from([(UNITS.into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        build_event_batch(rows, Some(fields), None).unwrap()
    }

    /// SHARD-v2 §5.1 §6 step 2: the scan reads each put's units at the cell of its row, skips a delete, and the set holds each
    /// unit once, so a re-run over the same page changes nothing.
    #[test]
    fn a_page_s_puts_attach_their_units_at_their_rows_cells_and_a_rerun_changes_nothing() {
        let (first, second) = ([0x40, 0, 0, 1, 0, 0, 0, 2, 9, 9, 9, 9, 9, 9, 9, 9], [0x80, 0, 0, 1, 0, 0, 0, 3, 8, 8, 8, 8, 8, 8, 8, 8]);
        let rows = [
            event(first, 3, put(&[b"a", b"shared"])), event(first, 2, StoredOperation::Delete), event(second, 1, put(&[b"shared"])),
        ];
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&rows), true, &memory).unwrap();
        let digest = |unit: &[u8]| UnitDigest::of(unit).0;
        let (cell_a, cell_b) = (Cell::At(Iid(first).cell()), Cell::At(Iid(second).cell()));
        assert_eq!(found.attaches, BTreeSet::from([(digest(b"a"), cell_a), (digest(b"shared"), cell_a), (digest(b"shared"), cell_b)]));
        assert_eq!(found.units, UnitSet::of_units([UnitDigest::of(b"a"), UnitDigest::of(b"shared")]));
        let once = found.clone();
        found.observe_page(&page(&rows), true, &memory).unwrap();
        assert_eq!(found, once, "the same page observed twice");
    }

    /// A table no placement places registers at `Home`, whatever its rows' iids.
    #[test]
    fn a_row_of_an_unplaced_table_attaches_at_home() {
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&[event([7; 16], 1, put(&[b"u"]))]), false, &memory).unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitDigest::of(b"u").0, Cell::Home)]));
    }
}
