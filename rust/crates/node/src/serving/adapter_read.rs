//! The adapter's read of byte-table ranges at one admitted cut (`dev/doc/ordered-bytes-store.adoc`).
//!
//! A range read through [`super::reads::read`] at the cut, each key resolved to the `v` or `n` cell of its version
//! visible there. The lineage's erase ledgers apply as they do to every read: an erased key reads as absent.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{head::{Cut, HeadState}, store::StoreReads};
use rtdb_query::ReadKey;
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

/// The live rows of each requested range at one cut, ascending by key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRows {
    pub cut: Cut,
    pub ranges: Vec<Vec<(Vec<u8>, AdapterValue)>>,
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
            let cut = Cut { basis: Basis::new(current.basis.incarnation(), position), system_time };
            super::cut::within_history(cut, head.catalog.fold().read_floor())?;
            cut
        }
    };
    let key = |range: &AdapterRange| ReadKey::Range {
        table: range.table.clone(), lo: range.start.clone(), hi: range.end.clone().unwrap_or_default(),
    };
    let keys = ranges.iter().map(key).collect::<BTreeSet<_>>();
    let set = super::reads::read(head, storage, &keys, cut, ADAPTER_READ_BYTES).await?;
    let erasures = head.snapshot.lineage_erasures();
    let ranges = ranges.iter().map(|range| {
        let entries = set.range(&range.table, &range.start, range.end.as_deref().unwrap_or_default())?;
        entries.iter().filter_map(|(key, events)| {
            let visible = visible(events, cut.system_time, |event| erasures.hides(&range.table, event.iid, event.system_from))?;
            Some(value(&range.table, visible).map(|value| (key.clone(), value)))
        }).collect::<Result<Vec<_>>>()
    }).collect::<Result<Vec<_>>>()?;
    Ok(AdapterRows { cut, ranges })
}

/// The cells of the version visible at `at` in a newest-first history, which an erase ends.
fn visible(events: &[StoredEvent], at: Timestamp, erased: impl Fn(&StoredEvent) -> bool) -> Option<&rtdb_types::StructFields<Value>> {
    let version = events.iter()
        .filter(|event| event.system_from <= at)
        .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .find(|event| event.valid_time.contains(at))?;
    match &version.operation {
        StoredOperation::Put(cells) if !erased(version) => Some(cells),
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
        let at = |time| visible(&history, Timestamp(time), |_| false).map(|cells| value(&TableRef::new("public", "bytes"), cells).unwrap());
        assert_eq!(at(15), Some(AdapterValue::Bytes(b"one".to_vec().into())));
        assert_eq!(at(25), None, "deleted");
        assert_eq!(at(35), Some(AdapterValue::Bytes(b"three".to_vec().into())));
        assert_eq!(visible(&history, Timestamp(35), |_| true), None, "hidden by the lineage's erase ledger");
        let erased = [event(40, StoredOperation::Erase), put(10, b"one")];
        assert_eq!(visible(&erased, Timestamp(45), |_| false), None, "an erase ends the history");
    }
}
