//! The adapter's read of byte-table ranges at one admitted cut (`dev/doc/ordered-bytes-store.adoc`).
//!
//! A range read through [`super::reads::read`] at the cut, each key resolved to the `v` or `n` cell of its version
//! visible there. The lineage's erase ledgers apply as they do to every read: an erased key reads as absent.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{head::{Cut, HeadState}, store::StoreReads};
use rtdb_query::{ReadKey, TableWork};
use rtdb_storage::cache::BufferPool;
use rtdb_tx::adapter::Value as AdapterValue;
use rtdb_tx::transact::{ADAPTER_COUNTER_CELL, ADAPTER_VALUE_CELL};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, Value, rtdb_v1::Basis};

/// One requested range of a byte table: `[start, end)`, unbounded above without an end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRange {
    pub table: TableRef,
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

/// Where a row's visible version was written: its position in this database's log, or with `database` the ancestor's
/// id and its position in that ancestor's log for a version a fork inherited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterOrigin {
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

pub type AdapterRow = (Vec<u8>, AdapterValue, AdapterOrigin);

/// The live rows of each requested range at one cut, ascending by key, and when asked for, the SHA-256 of the stored
/// frame committed at the cut's position (none at position zero, whose anchor is the genesis).
/// `work` is what the read scanned for each requested table, read off the same view as its rows; `None` for a table
/// whose ranges do not scan it whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRows {
    pub cut: Cut,
    pub ranges: Vec<Vec<AdapterRow>>,
    pub frame_digest: Option<[u8; 32]>,
    pub work: BTreeMap<TableRef, Option<TableWork>>,
}

/// The bytes one adapter read may fetch before it refuses `Overloaded`.
pub const ADAPTER_READ_BYTES: u64 = 64 << 20;

/// Reads `ranges` at the head, or at the applied position `at` within the history window.
pub(crate) async fn read(
    head: &HeadState, storage: &Arc<BufferPool>, ranges: &[AdapterRange], at: Option<u64>,
) -> Result<AdapterRows> {
    let current = head.cut();
    let cut = match at {
        None => current,
        Some(position) if position == current.basis.position() => current,
        Some(position) if position > current.basis.position() => {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-unretained", "The requested cut is not applied here"));
        }
        Some(position) => {
            let system_time = if position == 0 { Timestamp::MIN } else { super::reads::batch_time(head, storage, position).await? };
            let cut = Cut { basis: Basis::new(current.basis.database_id(), position), system_time };
            rtdb_index::read::within_floor(cut, head.catalog.fold().read_floor())?;
            cut
        }
    };
    let key = |range: &AdapterRange| ReadKey::Range {
        table: range.table.clone(), lo: range.start.clone(), hi: range.end.clone().unwrap_or_default(),
    };
    let keys = ranges.iter().map(key).collect::<BTreeSet<_>>();
    let tables = ranges.iter().map(|range| range.table.clone()).collect::<BTreeSet<_>>();
    let missing = head.unresident(&tables);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let work = tables.into_iter()
        .map(|table| Ok((table.clone(), rtdb_query::range_work(head, &table, cut)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let set = super::reads::read(head, storage, &keys, cut, ADAPTER_READ_BYTES).await?;
    let erasures = rtdb_index::read::masks(head);
    let own = current.basis.database_id();
    let mut read = Vec::with_capacity(ranges.len());
    for range in ranges {
        let entries = set.range(&range.table, &range.start, range.end.as_deref().unwrap_or_default())?;
        let mut rows = Vec::new();
        for (key, events) in entries {
            let Some(version) = visible(events, cut.system_time, |event| erasures.hides_event(&range.table, event)) else { continue };
            let StoredOperation::Put(cells) = &version.operation else { continue };
            let origin = match written(cells) {
                Some(basis) => AdapterOrigin { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                None => AdapterOrigin { database: None, position: super::reads::batch_written_at(head, storage, version.system_from).await? },
            };
            rows.push((key.clone(), value(&range.table, cells)?, origin));
        }
        read.push(rows);
    }
    Ok(AdapterRows { cut, ranges: read, frame_digest: None, work })
}

/// The put visible at `at` in a newest-first history, which an erase ends.
fn visible(events: &[StoredEvent], at: Timestamp, erased: impl Fn(&StoredEvent) -> bool) -> Option<&StoredEvent> {
    let version = events.iter()
        .filter(|event| event.system_from <= at)
        .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .find(|event| event.valid_time.contains(at))?;
    match &version.operation {
        StoredOperation::Put(_) if !erased(version) => Some(version),
        _ => None,
    }
}

/// The basis a version's batch stamped it with: the database and position that wrote it.
pub(super) fn written(cells: &rtdb_types::StructFields<Value>) -> Option<Basis> {
    match cells.get(rtdb_types::rtdb_v1::WRITTEN_BASIS_COLUMN)? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
        _ => None,
    }
}

fn value(table: &TableRef, cells: &rtdb_types::StructFields<Value>) -> Result<AdapterValue> {
    match (cells.get(ADAPTER_VALUE_CELL), cells.get(ADAPTER_COUNTER_CELL)) {
        (Some(Value::Binary(bytes)), None) => Ok(AdapterValue::Bytes(bytes.clone().into())),
        (None, Some(Value::I64(counter))) => Ok(AdapterValue::Counter(*counter)),
        _ => Err(Anomaly::incorrect("rtdb.adapter/not-a-byte-table", format!("The table {table} holds a row that is not an adapter row"))),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Iid, Interval, StructFields};

    use super::*;

    fn event(system_from: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(system_from),
            commit_position: 0, valid_time: Interval::new(Timestamp(system_from), Timestamp::MAX).unwrap(), operation,
            recency: None,
        }
    }

    fn put(system_from: i64, bytes: &[u8]) -> StoredEvent {
        event(system_from, StoredOperation::Put(StructFields::from([(ADAPTER_VALUE_CELL.into(), Value::Binary(bytes.to_vec()))])))
    }

    #[test]
    fn a_key_reads_its_newest_version_at_the_cut_and_is_absent_once_erased_or_deleted() {
        let history = [put(30, b"three"), event(20, StoredOperation::Delete), put(10, b"one")];
        let at = |time| visible(&history, Timestamp(time), |_| false).map(|event| {
            let StoredOperation::Put(cells) = &event.operation else { unreachable!() };
            value(&TableRef::new("public", "bytes"), cells).unwrap()
        });
        assert_eq!(at(15), Some(AdapterValue::Bytes(b"one".to_vec().into())));
        assert_eq!(at(25), None, "deleted");
        assert_eq!(at(35), Some(AdapterValue::Bytes(b"three".to_vec().into())));
        assert_eq!(visible(&history, Timestamp(35), |_| true), None, "hidden by the lineage's erase ledger");
        let erased = [event(40, StoredOperation::Erase), put(10, b"one")];
        assert_eq!(visible(&erased, Timestamp(45), |_| false), None, "an erase ends the history");
    }
}
