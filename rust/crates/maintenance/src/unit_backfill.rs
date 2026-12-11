//! The first split's registration scan's read of one of home's files (SHARD-v2 §5.1 K3, X12, R56).
//!
//! A database never placed registers no unit (N = 1). At its first split, between the first `Prepare`, which turns registration
//! on, and the first `Place`, home's scan reads each file its head lists and registers the (unit, cell) pairs its rows attach at
//! the units' anchors with home's markers. This reads one file and answers those pairs.
//!
//! The read is idempotent and keeps no state: a scan that stopped is run again over the same files, and what it registered
//! already is marked at home and is left as it is.

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::erasure_units_of, io::{open_input, read_page}};
use rtdb_format::{batch::EventBatch, event::PageEvent};
use rtdb_store::{ExpectedObject, ObjectRead};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{cell::Cell, error::Result, id::TableRef, time::EventOp};

/// What a file's rows attach: each unit and the cell of the row it is attached to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileAttachments {
    /// Each (digest of a unit, cell of a row attached to it), where the row's cell is `Cell::Home` for a row of a table no
    /// placement places and otherwise the cell its iid names.
    pub attaches: BTreeSet<([u8; 32], Cell)>,
}

impl FileAttachments {
    /// Observes `events`, the events of one page of a file of `table`, which is `placed` by its keys' place or is not. A put's units
    /// are its erasure attachments by the shared selector ([`erasure_units_of`], R75): a held copy's hold unit and its image's
    /// generation units, a legacy held file's included, never a `_units` cell it does not have; every other row's `_units`.
    pub fn observe(&mut self, events: &[PageEvent], table: &TableRef, placed: bool, memory: &Arc<MemoryBudget>) -> Result<()> {
        for event in events.iter().filter(|event| event.op == EventOp::Put) {
            let cell = if placed { Cell::At(event.iid.cell()) } else { Cell::Home };
            for unit in erasure_units_of(table, event, memory)? {
                self.attaches.insert((unit.0, cell));
            }
        }
        Ok(())
    }

    /// Observes `page`, a page of a file of `table`, which is `placed` or is not.
    pub fn observe_page(&mut self, page: &RecordBatch, table: &TableRef, placed: bool, memory: &Arc<MemoryBudget>) -> Result<()> {
        let events = EventBatch::new(page.clone())?.page_events()?;
        self.observe(&events, table, placed, memory)
    }
}

/// Reads the data file of `table` stored at `key` (as the catalog's descriptor recorded it, `expected`) page by page and answers
/// what its rows attach. The file is charged to `memory` as it is held.
pub async fn scan_file(
    store: &UnitStore, key: &ObjectKey, expected: Option<&ExpectedObject>, table: &TableRef, placed: bool, memory: &Arc<MemoryBudget>,
) -> Result<FileAttachments> {
    let read = expected.map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let bytes = store.read_object(key, read).await?;
    let _held = memory.reserve(bytes.len())?;
    let (mut reader, _opening) = open_input(std::io::Cursor::new(bytes.to_vec()), memory)?;
    let mut found = FileAttachments::default();
    for page in 0..reader.page_count() {
        let batch = read_page(&mut reader, page, memory)?;
        found.observe_page(batch.as_record_batch(), table, placed, memory)?;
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

    fn notes() -> TableRef { TableRef::new("app", "notes") }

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

    /// SHARD-v2 §5.1 X12: the first split's scan reads each put's units at the cell of its row, skips a delete, and holds each
    /// pair once, so a re-run over the same page changes nothing.
    #[test]
    fn a_page_s_puts_attach_their_units_at_their_rows_cells_and_a_rerun_changes_nothing() {
        let (first, second) = ([0x40, 0, 0, 1, 0, 0, 0, 2, 9, 9, 9, 9, 9, 9, 9, 9], [0x80, 0, 0, 1, 0, 0, 0, 3, 8, 8, 8, 8, 8, 8, 8, 8]);
        let rows = [
            event(first, 3, put(&[b"a", b"shared"])), event(first, 2, StoredOperation::Delete), event(second, 1, put(&[b"shared"])),
        ];
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&rows), &notes(), true, &memory).unwrap();
        let digest = |unit: &[u8]| UnitDigest::of(unit).0;
        let (cell_a, cell_b) = (Cell::At(Iid(first).cell()), Cell::At(Iid(second).cell()));
        assert_eq!(found.attaches, BTreeSet::from([(digest(b"a"), cell_a), (digest(b"shared"), cell_a), (digest(b"shared"), cell_b)]));
        let once = found.clone();
        found.observe_page(&page(&rows), &notes(), true, &memory).unwrap();
        assert_eq!(found, once, "the same page observed twice");
    }

    /// A table no placement places registers at `Home`, whatever its rows' iids.
    #[test]
    fn a_row_of_an_unplaced_table_attaches_at_home() {
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&[event([7; 16], 1, put(&[b"u"]))]), &notes(), false, &memory).unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitDigest::of(b"u").0, Cell::Home)]));
    }

    /// er-held over SHARD-v2 §5.1 K3, X12: the first split registers a held file's rows by the shared selector: each copy's hold
    /// unit and its image's generation units at the copy's cell, never the `_units` it does not have; a plain image unit, which an
    /// erase never selects a held copy by, is not registered. GUESSED: a held page encodes `hold` and `image` as binary columns.
    #[test]
    fn a_held_file_registers_each_copy_by_its_hold_and_generation_units() {
        let generation = rtdb_value::unit_digest::GenerationUnit { protection: [7; 32], generation: 2 }.to_unit();
        let image = serde_json::to_vec(&serde_json::json!({ "units": [b"plain".to_vec(), generation.clone()] })).unwrap();
        let copy = StoredOperation::Put(StructFields::from([
            ("hold".into(), Value::Binary(b"hold-1".to_vec())),
            ("image".into(), Value::Binary(image)),
        ]));
        let fields = StructFields::from([
            ("hold".into(), Value::Binary(vec![1]).logical_type()), ("image".into(), Value::Binary(vec![1]).logical_type()),
        ]);
        let iid = [0x40, 0, 0, 1, 0, 0, 0, 2, 9, 9, 9, 9, 9, 9, 9, 9];
        let page = build_event_batch(&[event(iid, 1, copy)], Some(fields), None).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page, &TableRef::new("sys", "held"), true, &memory).unwrap();
        let cell = Cell::At(Iid(iid).cell());
        assert_eq!(found.attaches.len(), 2, "the hold's unit and the one generation unit, at the copy's cell");
        assert!(found.attaches.contains(&(UnitDigest::of(&generation).0, cell)));
        assert!(!found.attaches.contains(&(UnitDigest::of(b"plain").0, cell)), "a plain image unit selects no held copy");
        assert!(found.attaches.iter().all(|(_, at)| *at == cell));
    }
}
