//! The adapter's read of byte-table ranges at one admitted cut (`dev/doc/ordered-bytes-store.adoc`).
//!
//! Each range is sought in key order at the cut, each key resolved to the `v` or `n` cell of its version visible there,
//! until its page holds its limit. The lineage's erase ledgers apply as they do to every read: an erased key reads as
//! absent.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::{AdapterChanges, AdapterChangesRequest};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold::head::HeadState;
use rtdb_types::applied_cut::Cut;
use rtdb_fold::persisted::KeySeek;
use rtdb_keys::storage::{cache::BufferPool, sealing::{PlaintextDelivery, PlaintextView}};
use rtdb_types::adapter::Value as AdapterValue;
use rtdb_tx::transact::{ADAPTER_COUNTER_CELL, ADAPTER_VALUE_CELL};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Result, TableRef, Timestamp, TypedRange, Value, rtdb_v1::Basis};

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
    /// The binary ids the page may return; `None` when the range, past `after`, holds none.
    fn bounds(&self) -> Result<Option<TypedRange>> {
        let mut lo = self.start.clone();
        let mut hi = self.end.clone().filter(|end| !end.is_empty());
        match (&self.after, self.reverse) {
            (None, _) => {}
            (Some(after), false) => lo = lo.max([after.as_slice(), &[0]].concat()),
            (Some(after), true) => if hi.as_ref().is_none_or(|hi| after < hi) { hi = Some(after.clone()) },
        }
        if hi.as_ref().is_some_and(|hi| *hi <= lo) { return Ok(None); }
        TypedRange::between(&EntityId::Binary(lo), hi.map(EntityId::Binary).as_ref()).map(Some)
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
    pub scan: Option<AdapterScanWork>,
    pub ordered_pages: u64,
    pub ordered_versions: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterScanWork {
    pub files: u64,
    pub versions: Option<u64>,
}

/// The page of each requested range at one cut, and when asked for, the SHA-256 of the stored frame committed at the
/// cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the pages, for each requested table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRows {
    pub cut: Cut,
    pub ranges: Vec<AdapterPage>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_types::writer_seal::WriterSeal>,
    pub work: BTreeMap<TableRef, AdapterWork>,
}

/// The bytes one adapter read may fetch before it refuses `Overloaded`.
pub const ADAPTER_READ_BYTES: u64 = 64 << 20;

/// Resolves a read's position within the published history window.
pub(crate) async fn adapter_read_cut(head: &HeadState, storage: &Arc<BufferPool>, at: Option<u64>) -> Result<Cut> {
    let current = head.cut();
    Ok(match at {
        None => current,
        Some(position) if position == current.basis.position() => current,
        Some(position) if position > current.basis.position().max(head.catalog.at().0) => {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-unretained", "The requested cut is not applied here"));
        }
        Some(position) => {
            let system_time = rtdb_fold::persisted::recorded_time(head, storage, position).await?.unwrap_or(Timestamp::MIN);
            if system_time < head.catalog.fold().read_floor() {
                return Err(Anomaly::new(AnomalyCategory::NotFound, rtdb_types::CUT_RETIRED, "The requested cut is below the published history floor"));
            }
            Cut { basis: Basis::new(current.basis.database_id(), position), system_time }
        }
    })
}

/// Reads `ranges` at the head, or at the applied position `at` within the history window.
pub async fn read_adapter_ranges(
    head: &HeadState, storage: &Arc<BufferPool>, ranges: &[AdapterRange], at: Option<u64>,
) -> Result<AdapterRows> {
    let cut = adapter_read_cut(head, storage, at).await?;
    read_adapter_ranges_at(head, storage, ranges, cut).await
}

pub(crate) async fn read_adapter_ranges_at(
    head: &HeadState, storage: &Arc<BufferPool>, ranges: &[AdapterRange], cut: Cut,
) -> Result<AdapterRows> {
    let tables = ranges.iter().map(|range| range.table.clone()).collect::<BTreeSet<_>>();
    let missing = head.unresident(&tables);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let erasures = rtdb_fold::read::masks(head);
    let bounds = ranges.iter().map(AdapterRange::bounds).collect::<Result<Vec<_>>>()?;
    let mut admission = rtdb_fold::persisted::read_admission(ADAPTER_READ_BYTES)?;
    let mut found = vec![Vec::new(); ranges.len()];
    let mut work = BTreeMap::new();
    for table in tables {
        let mut sought = Vec::new();
        let mut seeks = Vec::new();
        for (index, (range, bounds)) in ranges.iter().zip(&bounds).enumerate() {
            let Some(bounds) = bounds.as_ref().filter(|_| range.table == table) else { continue };
            sought.push(index);
            seeks.push(KeySeek { range: bounds, reverse: range.reverse, wanted: range.limit.map(|limit| limit.get().saturating_add(1)) });
        }
        let counts = |events: &[StoredEvent]| {
            visible(events, cut.system_time, |event| rtdb_fold::snapshot::hides_stored_event(&erasures, &table, event)).is_some()
        };
        let seek = rtdb_fold::persisted::seek_ranges(head, storage, &table, cut, &seeks, &counts, &mut admission).await?;
        for (index, entries) in sought.into_iter().zip(seek.entries) { found[index] = entries; }
        let scan = rtdb_fold::persisted::range_work(head, &table, cut)?;
        work.insert(table, AdapterWork {
            scan: scan.map(|work| AdapterScanWork { files: work.files, versions: work.versions }),
            ordered_pages: seek.work.pages,
            ordered_versions: seek.work.versions,
        });
    }
    let own = cut.basis.database_id();
    let mut read = Vec::with_capacity(ranges.len());
    for (range, entries) in ranges.iter().zip(found) {
        let mut rows = Vec::new();
        for (id, events) in entries {
            let EntityId::Binary(key) = id else { return Err(not_a_byte_table(&range.table)) };
            let Some(version) = visible(&events, cut.system_time, |event| rtdb_fold::snapshot::hides_stored_event(&erasures, &range.table, event)) else { continue };
            let StoredOperation::Put(cells) = &version.operation else { continue };
            let origin = match written(cells) {
                Some(basis) => AdapterOrigin { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                None => AdapterOrigin { database: None, position: rtdb_fold::persisted::batch_written_at(head, storage, version.system_from).await? },
            };
            rows.push((key, value(&range.table, cells)?, origin));
        }
        read.push(page(rows, range.limit));
    }
    Ok(AdapterRows { cut, ranges: read, frame_digest: None, exact_seal: None, work })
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
        _ => Err(not_a_byte_table(table)),
    }
}

fn not_a_byte_table(table: &TableRef) -> Anomaly {
    Anomaly::incorrect("rtdb.adapter/not-a-byte-table", format!("The table {table} holds a row that is not an adapter row"))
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
    fn a_continuation_narrows_its_range_to_the_binary_ids_strictly_past_its_resume_key() {
        fn binary(lo: &[u8], hi: Option<&[u8]>) -> Option<TypedRange> {
            Some(TypedRange::between(&EntityId::Binary(lo.to_vec()), hi.map(|hi| EntityId::Binary(hi.to_vec())).as_ref()).unwrap())
        }
        let bounds = |range: AdapterRange| range.bounds().unwrap();
        assert_eq!(bounds(range(b"b", Some(b"m"), None, false)), binary(b"b", Some(b"m")));
        assert_eq!(bounds(range(b"b", Some(b""), None, false)), binary(b"b", None), "an empty end is no end");
        assert_eq!(bounds(range(b"b", Some(b"m"), Some(b"d"), false)), binary(b"d\0", Some(b"m")), "the least key after d");
        assert_eq!(bounds(range(b"b", Some(b"m"), Some(b"a"), false)), binary(b"b", Some(b"m")), "a resume key below the range");
        assert_eq!(bounds(range(b"b", None, Some(b"d"), true)), binary(b"b", Some(b"d")), "descending, below d");
        assert_eq!(bounds(range(b"b", Some(b"m"), Some(b"z"), true)), binary(b"b", Some(b"m")), "a resume key above the range");
        assert_eq!(bounds(range(b"", None, Some(b""), true)), None, "no key lies below the empty key");
        assert_eq!(bounds(range(b"m", Some(b"b"), None, false)), None, "an end at or below the start");
        assert_eq!(bounds(range(b"b", Some(b"m"), Some(b"m"), false)), None, "a resume key at the end");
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

/// Evidence requested with a byte-table read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterReadEvidence {
    None,
    Digest,
    Exact,
}

#[async_trait]
pub trait AdapterReader: Send + Sync {
    /// The adapter's read of byte-table ranges at the head or at an applied position, with the plaintext view that
    /// fences its delivery.
    async fn adapter_read(
        &self, ranges: Vec<AdapterRange>, at: Option<u64>, evidence: AdapterReadEvidence, cancellation: &CancellationToken,
    ) -> Result<(AdapterRows, Arc<dyn AdapterReadDelivery>)>;

    /// The touches of a byte table's ranges after a feed cursor, or the marker of the restore the cursor sits in.
    async fn adapter_changes(&self, request: AdapterChangesRequest, cancellation: &CancellationToken) -> Result<AdapterChanges>;

    /// Waits until this database applies a position above `observed`, including one applied before the call.
    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()>;
}

/// The session's custody grant for handing one adapter response frame to the transport.
pub struct AdapterReadGrant(rtdb_cell::delivery::DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &rtdb_cell::delivery::DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> rtdb_cell::delivery::DeliveryGrant {
        self.0
    }
}

impl From<PlaintextDelivery> for AdapterReadGrant {
    fn from(delivery: PlaintextDelivery) -> Self {
        Self(delivery.into())
    }
}

/// Acquires custody for one frame from the retained view that admitted the read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<AdapterReadGrant>;
}

#[async_trait]
impl AdapterReadDelivery for PlaintextView {
    async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
        self.grant().await.map(AdapterReadGrant::from)
    }
}
