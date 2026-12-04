//! The adapter's read of byte-table ranges at one admitted cut (`dev/doc/ordered-bytes-store.adoc`).
//!
//! Each range is sought in key order at the cut, each key resolved to the `v` or `n` cell of its version visible there,
//! until its page holds its limit. The lineage's erase ledgers apply as they do to every read: an erased key reads as
//! absent.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::head::{Cut, HeadState};
use rtdb_query::{KeySeek, OrderedWork, TableWork};
use rtdb_storage::cache::BufferPool;
use rtdb_tx::adapter::Value as AdapterValue;
use rtdb_tx::transact::{ADAPTER_COUNTER_CELL, ADAPTER_VALUE_CELL};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, Value, rtdb_v1::Basis};

/// One requested page of a byte table's range `[start, end)`, unbounded above without an end: ascending, or descending
/// with `reverse`, strictly past `after` in that direction, and at most `limit` rows, every row without one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRange {
    pub table: TableRef,
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
    pub reverse: bool,
    pub limit: Option<NonZeroUsize>,
}

impl AdapterRange {
    /// The keys the page may return as `[lo, hi)`, an empty `hi` unbounded above; `None` when `after` leaves none.
    fn bounds(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        let lo = self.start.clone();
        let hi = self.end.clone().unwrap_or_default();
        match (&self.after, self.reverse) {
            (None, _) => Some((lo, hi)),
            (Some(after), false) => {
                let past = [after.as_slice(), &[0]].concat();
                Some((lo.max(past), hi))
            }
            (Some(after), true) if after.is_empty() => None,
            (Some(after), true) if hi.is_empty() || *after < hi => Some((lo, after.clone())),
            (Some(_), true) => Some((lo, hi)),
        }
    }
}

/// Where a row's visible version was written: its position in this database's log, or with `database` the ancestor's
/// id and its position in that ancestor's log for a version a fork inherited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterOrigin {
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

pub type AdapterRow = (Vec<u8>, AdapterValue, AdapterOrigin);

/// One range's page: its live rows in the page's direction, and where rows remain past them, the key of its last row,
/// which the next page resumes after.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterPage {
    pub rows: Vec<AdapterRow>,
    pub resume: Option<Vec<u8>>,
}

/// The work of a read over one requested table: what a complete scan of it reads, from the catalog, `None` for a table
/// whose ranges route through the store's key index; and what the read's seeks decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWork {
    pub scan: Option<TableWork>,
    pub ordered: OrderedWork,
}

/// The page of each requested range at one cut, and when asked for, the SHA-256 of the stored frame committed at the
/// cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the pages, for each requested table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRows {
    pub cut: Cut,
    pub ranges: Vec<AdapterPage>,
    pub frame_digest: Option<[u8; 32]>,
    pub work: BTreeMap<TableRef, AdapterWork>,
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
    let tables = ranges.iter().map(|range| range.table.clone()).collect::<BTreeSet<_>>();
    let missing = head.unresident(&tables);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let erasures = rtdb_index::read::masks(head);
    let bounds = ranges.iter().map(AdapterRange::bounds).collect::<Vec<_>>();
    let mut admission = super::reads::admission(ADAPTER_READ_BYTES)?;
    let mut found = vec![Vec::new(); ranges.len()];
    let mut work = BTreeMap::new();
    for table in tables {
        let mut sought = Vec::new();
        let mut seeks = Vec::new();
        for (index, (range, bounds)) in ranges.iter().zip(&bounds).enumerate() {
            let Some((lo, hi)) = bounds.as_ref().filter(|_| range.table == table) else { continue };
            sought.push(index);
            seeks.push(KeySeek { lo, hi, reverse: range.reverse, wanted: range.limit.map(|limit| limit.get().saturating_add(1)) });
        }
        let counts = |events: &[StoredEvent]| {
            visible(events, cut.system_time, |event| erasures.hides_event(&table, event)).is_some()
        };
        let seek = rtdb_query::seek_ranges(head, storage, &table, cut, &seeks, &counts, &mut admission).await?;
        for (index, entries) in sought.into_iter().zip(seek.entries) { found[index] = entries; }
        let scan = rtdb_query::range_work(head, &table, cut)?;
        work.insert(table, AdapterWork { scan, ordered: seek.work });
    }
    let own = current.basis.database_id();
    let mut read = Vec::with_capacity(ranges.len());
    for (range, entries) in ranges.iter().zip(found) {
        let mut rows = Vec::new();
        for (key, events) in entries {
            let Some(version) = visible(&events, cut.system_time, |event| erasures.hides_event(&range.table, event)) else { continue };
            let StoredOperation::Put(cells) = &version.operation else { continue };
            let origin = match written(cells) {
                Some(basis) => AdapterOrigin { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                None => AdapterOrigin { database: None, position: super::reads::batch_written_at(head, storage, version.system_from).await? },
            };
            rows.push((key, value(&range.table, cells)?, origin));
        }
        read.push(page(rows, range.limit));
    }
    Ok(AdapterRows { cut, ranges: read, frame_digest: None, work })
}

/// The page of `rows`, which hold at most one row past `limit`: that row says the range continues past the page.
fn page(mut rows: Vec<AdapterRow>, limit: Option<NonZeroUsize>) -> AdapterPage {
    let resume = match limit {
        Some(limit) if rows.len() > limit.get() => {
            rows.truncate(limit.get());
            rows.last().map(|(key, _, _)| key.clone())
        }
        _ => None,
    };
    AdapterPage { rows, resume }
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

    fn range(start: &[u8], end: Option<&[u8]>, after: Option<&[u8]>, reverse: bool) -> AdapterRange {
        AdapterRange {
            table: TableRef::new("public", "bytes"), start: start.to_vec(), end: end.map(<[u8]>::to_vec),
            after: after.map(<[u8]>::to_vec), reverse, limit: None,
        }
    }

    #[test]
    fn a_continuation_narrows_its_range_to_the_keys_strictly_past_its_resume_key() {
        fn both(lo: &[u8], hi: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> { Some((lo.to_vec(), hi.to_vec())) }
        assert_eq!(range(b"b", Some(b"m"), None, false).bounds(), both(b"b", b"m"));
        assert_eq!(range(b"b", Some(b"m"), Some(b"d"), false).bounds(), both(b"d\0", b"m"), "the least key after d");
        assert_eq!(range(b"b", Some(b"m"), Some(b"a"), false).bounds(), both(b"b", b"m"), "a resume key below the range");
        assert_eq!(range(b"b", None, Some(b"d"), true).bounds(), both(b"b", b"d"), "descending, below d");
        assert_eq!(range(b"b", Some(b"m"), Some(b"z"), true).bounds(), both(b"b", b"m"), "a resume key above the range");
        assert_eq!(range(b"", None, Some(b""), true).bounds(), None, "no key lies below the empty key");
    }

    #[test]
    fn a_page_past_its_limit_resumes_after_its_last_row() {
        fn rows(keys: &[&[u8]]) -> Vec<AdapterRow> {
            let origin = AdapterOrigin { database: None, position: 1 };
            keys.iter().map(|key| (key.to_vec(), AdapterValue::Counter(1), origin)).collect()
        }
        let two = NonZeroUsize::new(2);
        assert_eq!(page(rows(&[b"a", b"b", b"c"]), two), AdapterPage { rows: rows(&[b"a", b"b"]), resume: Some(b"b".to_vec()) });
        assert_eq!(page(rows(&[b"a", b"b"]), two), AdapterPage { rows: rows(&[b"a", b"b"]), resume: None }, "a page that ends its range");
        assert_eq!(page(rows(&[b"c", b"b", b"a"]), None), AdapterPage { rows: rows(&[b"c", b"b", b"a"]), resume: None });
    }
}
