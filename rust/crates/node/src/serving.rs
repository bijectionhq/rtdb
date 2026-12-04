use std::{collections::BTreeSet, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_crypt::tokens::{PageToken, TokenAuthority};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{
    fold_meta::{FoldMeta, RestoreMark},
    head::{Cut, HeadState},
    read::Read,
    store::{KeyRange, StorePage, StoreRead, StoreWriterClaim, StoreWriterHandoff, closure_fence::{ClosureMarkerReads, closure_marker_ranges, needs_closure_check}, sizes::StorageSizes},
};
use rtdb_index::store::watch::StoreWatchIndex;
use rtdb_index::store::{StoreReads, StoreView};
use rtdb_query::{QueryContext, ReadKey, ReadSet};
use rtdb_storage::cache::BufferPool;
use rtdb_tx::transact::{CustodyGroupId, CustodyWriterFence, Receipt, Transact, TrustedCustodyCommand, workload};
#[cfg(feature = "multi")]
pub use rtdb_log::LogId;
pub use rtdb_db::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use rtdb_replication::{NativeCheckpointAuthority, NativeServingAuthority};
use rtdb_types::{
    Anomaly, AnomalyCategory, EntityId, Iid, Interval, MemoryBudget, MemoryReservation, Result, StructFields, TableRef, Timestamp, Value,
    rtdb_v1::{At, Basis, Claim, ClaimScope, Layer},
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "multi")]
pub(crate) mod adapter_read;
#[cfg(feature = "multi")]
pub use adapter_read::{ADAPTER_READ_BYTES, AdapterOrigin, AdapterPage, AdapterRange, AdapterRow, AdapterRows, AdapterWork};
#[cfg(feature = "multi")]
pub(crate) mod adapter_changes;
#[cfg(feature = "multi")]
pub use adapter_changes::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, ExpiredRestore};
pub(crate) mod batches;
pub(crate) mod custody;
pub mod custody_release;
pub mod cut;
mod reads;
pub mod restart;
mod sizes;
pub(crate) use sizes::store_size_snapshot;
pub(crate) mod default;
pub mod ranked_ivf;
mod store_changes;
mod store_watch_window;
mod visibility;
pub use custody::{ConfirmedCustodyOccurrence, CustodyInventory, CustodyScan};
pub use visibility::{ScopedLabels, ServingScope, ROW_VISIBILITY};
pub use store_changes::{StoreChangedKeys, StoreChanges};
pub use rtdb_index::fold_meta::ScopedHold;

#[derive(Clone)]
pub struct QuerySource {
    pub at: At,
    pub reads: cut::Reads,
    continued: Option<Basis>,
}

impl QuerySource {
    /// A read whose cut the history window has yet to admit.
    pub fn new(at: At, reads: cut::Reads) -> Self {
        Self { at, reads, continued: None }
    }

    /// A later page at the cut of `page`, which this server sealed and has just opened.
    /// It is gated as a fresh read is: below the history floor its versions may already be compacted away.
    pub fn continuing(page: &PageToken, reads: cut::Reads) -> Self {
        Self { at: At::Exactly(page.basis), reads, continued: Some(page.basis) }
    }

    /// Whether this read continues a page at exactly the cut it was opened at.
    pub fn continues(&self) -> bool {
        self.continued.is_some_and(|basis| self.at == At::Exactly(basis))
    }
}

pub struct WorkloadReadCut {
    pub basis: Basis,
    pub custody_groups: Option<BTreeSet<CustodyGroupId>>,
}

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: HeadState,
    pub cut: Cut,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    /// Set where the head holds custody groups: a context reading `head` installs it to open the sealed rows.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: Read,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub custody_contributors: Option<custody_release::CustodyContributors>,
    pub scoped_source_basis: Option<Basis>,
    /// Set on a label-scoped read: the query context drops what the scope cannot read as it scans.
    pub label_filter: Option<visibility::ScopedLabels>,
    /// Set where the cut may hold custody-sealed rows: the query context opens them as it scans.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ChangeOrder {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ChangeImages {
    None,
    Keys,
    Before,
    After,
    Both,
}

#[derive(Clone)]
pub struct Changes {
    pub tables: BTreeSet<TableRef>,
    pub after: Option<Basis>,
    pub until: Option<Basis>,
    pub order: ChangeOrder,
    pub images: ChangeImages,
    pub limit: usize,
    pub wait: Duration,
}

impl Changes {
    pub fn reads(&self) -> cut::Reads {
        cut::Reads::Tables(self.tables.iter().cloned().collect())
    }

    pub async fn poll_workload<Admitted, E>(
        &self, workload: Option<&dyn Workload>, cancellation: &CancellationToken,
        mut admit: impl FnMut() -> Admitted, map_anomaly: impl Fn(Anomaly) -> E, cancelled: impl FnOnce() -> E,
    ) -> std::result::Result<(ChangePage, WorkloadReadCut), E>
    where
        Admitted: std::future::Future<Output = std::result::Result<WorkloadReadCut, E>>,
    {
        let started = Instant::now();
        let mut applied = match workload {
            Some(workload) => Some(workload.watch_applied().await),
            None => None,
        };
        loop {
            if let Some(applied) = &mut applied { applied.mark_seen(); }
            let cut = admit().await?;
            let workload = workload.ok_or_else(|| map_anomaly(workload::denied()))?;
            let page = workload.changes_workload_root(self.clone(), cut.basis, cancellation).await.map_err(&map_anomaly)?;
            let remaining = self.wait.saturating_sub(started.elapsed());
            let answered = !page.groups.is_empty() || page.restored.is_some()
                || self.until.is_some() && page.complete || remaining.is_zero();
            let Some(applied) = applied.as_mut().filter(|_| !answered) else {
                return Ok((page, cut));
            };
            let change = applied.changed(Instant::now() + remaining);
            let Some(changed) = cancellation.run_until_cancelled(change).await else {
                return Err(cancelled());
            };
            if changed.is_err() {
                return Err(map_anomaly(Anomaly::new(
                    AnomalyCategory::Unavailable, "rtdb/unavailable", "The Original Changes attachment is unavailable",
                )));
            }
        }
    }
}

pub struct StoreWatch {
    pub ranges: Vec<KeyRange>,
    pub after: Basis,
    pub deadline: Instant,
}

#[derive(Debug)]
pub struct StoreWatchResult {
    pub touched: Option<Basis>,
    pub through: Basis,
    pub matched_ranges: Vec<usize>,
    /// The restore the watch's cursor crosses, reported ahead of any touch: every version after its cap up to its
    /// record reads as never written. A cursor at the cap watches on without a rebuild.
    pub restored: Option<RestoreMark>,
}

/// The store keys each batch of a feed's page touched, the position the page reads through, and the restore marker
/// [`rtdb_index::fold_meta::Lineage::feed_bound`] reports for it.
pub(crate) struct StoreTouches {
    pub index: StoreWatchIndex,
    pub through: Basis,
    pub restored: Option<RestoreMark>,
}

impl StoreWatch {
    pub(crate) fn inspect(&self, watches: &StoreWatchIndex, floor: Basis, through: Basis) -> Result<StoreWatchResult> {
        if floor.database_id() != through.database_id() {
            return Err(Anomaly::fault("rtdb.store/watch-cut", "The Store watch floor belongs to another database id"));
        }
        let after = self.after.position();
        let same_database_id = self.after.database_id() == through.database_id();
        match store_watch_window::cursor(same_database_id, after, floor.position(), through.position()) {
            store_watch_window::Cursor::Expired => {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The Store watch cursor is below the retained floor"));
            }
            store_watch_window::Cursor::Ahead => {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead", "The requested basis has not applied"));
            }
            store_watch_window::Cursor::Retained => (),
        }
        let Some(touch) = watches.first_touch(&self.ranges, after)? else {
            return Ok(StoreWatchResult { touched: None, through, matched_ranges: Vec::new(), restored: None });
        };
        if !store_watch_window::admits_touch(after, through.position(), touch.position) {
            return Err(Anomaly::fault("rtdb.store/watch-cut", "The Store watch touch is outside the inspected history"));
        }
        let touched = Basis::new(through.database_id(), touch.position);
        Ok(StoreWatchResult { touched: Some(touched), through: touched, matched_ranges: touch.matched_ranges, restored: None })
    }

    /// The watch over one feed page: what [`StoreWatch::inspect`] finds in it, carrying the page's restore marker.
    pub(crate) fn inspect_page(&self, touches: &StoreTouches, floor: Basis) -> Result<StoreWatchResult> {
        let result = self.inspect(&touches.index, floor, touches.through)?;
        Ok(StoreWatchResult { restored: touches.restored, ..result })
    }

    /// Whether the watch answers now rather than wait for another applied batch.
    pub(crate) fn answers(result: &StoreWatchResult) -> bool {
        result.touched.is_some() || result.restored.is_some()
    }
}

#[test]
fn store_watch_rejects_an_expired_cursor_and_a_touch_past_the_head() {
    let database_id = [1; 16];
    let watch = StoreWatch {
        ranges: vec![KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }],
        after: Basis::new(database_id, 7),
        deadline: Instant::now(),
    };
    let head = Basis::new(database_id, 9);
    let mut watches = StoreWatchIndex::default();
    watches.record(b"a", 10);
    let expired = watch.inspect(&watches, Basis::new(database_id, 8), head).unwrap_err();
    assert_eq!(expired.category, AnomalyCategory::NotFound);
    let invalid = watch.inspect(&watches, watch.after, head).unwrap_err();
    assert_eq!(invalid.category, AnomalyCategory::Fault);
    let result = watch.inspect(&watches, watch.after, Basis::new(database_id, 10)).unwrap();
    assert_eq!(result.touched, Some(Basis::new(database_id, 10)));
    assert_eq!(result.matched_ranges, vec![0]);
}

pub struct ChangePage {
    /// The restore the page's cursor crosses, reported ahead of every group: every batch after its time up to its
    /// record reads as never written. A cursor at its position reads on without a rebuild.
    pub restored: Option<RestoreMark>,
    pub scoped_custody: Option<(Basis, custody_release::CustodyContributors)>,
    pub groups: Vec<ChangeGroup>,
    pub through: Basis,
    pub complete: bool,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub key_generation: Option<u64>,
}

pub struct ChangeGroup {
    pub cut: Cut,
    pub rows: Vec<ChangeRow>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Opened,
    Closed,
    Erased,
}

pub struct ChangeRow {
    pub table: TableRef,
    pub id: EntityId,
    pub valid: Option<Interval>,
    pub kind: ChangeKind,
    pub erased_written_basis: Option<Basis>,
    pub before: Option<Arc<StructFields<Value>>>,
    pub after: Option<Arc<StructFields<Value>>>,
}

/// The head a change feed reads its batches above `floor` from, and reads their before images against.
pub(crate) struct ChangeSource<'a> {
    pub head: &'a HeadState,
    pub storage: &'a Arc<BufferPool>,
    pub memory: &'a Arc<MemoryBudget>,
    pub floor: u64,
    pub generation: Option<u64>,
    pub recent: batches::Recent<'a>,
}

impl ChangeSource<'_> {
    fn through(&self) -> u64 { self.head.cut().basis.position() }

    async fn batches(&self, tables: &BTreeSet<TableRef>, after: u64, upper: u64) -> Result<Vec<batches::AppliedBatch>> {
        batches::read(self.head, self.storage, self.memory, self.recent, tables, after, upper).await
    }
}

/// The bytes one change group may prefetch for its before images.
pub(crate) const CHANGE_IMAGE_READ_BYTES: u64 = 8 << 20;

pub(crate) async fn change_page(source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
    let database_id = source.head.cut().basis.database_id();
    let position = |basis: Basis| {
        if basis.database_id() != database_id {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        Ok(basis.position())
    };
    if request.limit == 0 {
        return Err(Anomaly::incorrect("rtdb/change-limit", "Changes requires a positive group limit"));
    }
    let after = request.after.map(position).transpose()?.unwrap_or(0);
    if after < source.floor {
        return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The changes cursor is below the retained floor"));
    }
    let until = request.until.map(position).transpose()?;
    if until.is_some_and(|until| until < after) {
        return Err(Anomaly::incorrect("rtdb/change-range", "The change interval is inverted"));
    }
    let head = source.through();
    if after > head {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead", "The requested basis has not applied"));
    }
    let bound = source.head.meta.lineage().feed_bound(after, until.unwrap_or(u64::MAX).min(head))?;
    let upper = bound.through;
    let descending = request.order == ChangeOrder::Descending;
    let applied = source.batches(&request.tables, after, upper).await?;
    let order: Box<dyn Iterator<Item = &batches::AppliedBatch> + Send> = if descending {
        Box::new(applied.iter().rev())
    } else {
        Box::new(applied.iter())
    };
    let mut page = Vec::new();
    let mut next = None;
    for batch in order {
        let writes = &batch.writes;
        if page.len() == request.limit {
            next = Some(batch.cut.basis.position());
            break;
        }
        let before = point_histories(
            source.head, source.storage, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
            CHANGE_IMAGE_READ_BYTES,
        ).await?;
        let mut rows = Vec::new();
        for write in writes {
            let previous = before.point(&write.table, write.event.iid)?;
            append_change_rows(&mut rows, &write.table, &write.id, &write.event, previous, request.images)?;
        }
        page.push(ChangeGroup { cut: batch.cut, rows });
    }
    let through = match (descending, next, page.last()) {
        (true, Some(next), _) => next,
        (false, Some(_), Some(group)) => group.cut.basis.position(),
        (true, None, _) => after,
        _ => upper.max(after),
    };
    Ok(ChangePage {
        restored: bound.restored,
        scoped_custody: None,
        groups: page,
        through: Basis::new(database_id, through),
        complete: next.is_none() && until.is_none_or(|until| until <= head),
        custody_groups: BTreeSet::new(),
        key_generation: source.generation,
    })
}

/// The refusal of every in-database branch feature: forks are sharing forks of whole databases now.
pub fn branches_retired() -> Anomaly {
    Anomaly::unsupported("rtdb/branches-retired", "In-database branches are retired")
}

/// A scope that names the whole database, the only read scope since in-database branches retired.
pub fn claim_scope(basis: Basis) -> ClaimScope {
    ClaimScope { branch: "main".into(), basis, layer: Layer::Merged }
}

/// Appends the change rows of one written event of `id`, slicing its valid interval at every boundary
/// of `before`, the entity's history visible at the previous cut (newest first).
pub(crate) fn append_change_rows(
    output: &mut Vec<ChangeRow>,
    table: &TableRef,
    id: &EntityId,
    written: &StoredEvent,
    before: &[StoredEvent],
    images: ChangeImages,
) -> Result<()> {
    let row = |valid, kind, before, after| ChangeRow {
        table: table.clone(), id: id.clone(), valid, kind, erased_written_basis: None, before, after,
    };
    let valid = written.valid_time;
    let current = match &written.operation {
        StoredOperation::Erase | StoredOperation::Redacted => {
            output.push(row(Some(valid), ChangeKind::Erased, None, None));
            return Ok(());
        }
        StoredOperation::Put(cells) => Some(Arc::new(cells.clone())),
        StoredOperation::Delete => None,
    };
    let mut boundaries = BTreeSet::from([valid.lower(), valid.upper()]);
    for event in before {
        boundaries.extend([event.valid_time.lower(), event.valid_time.upper()].into_iter()
            .filter(|boundary| valid.contains(*boundary)));
    }
    let starts = boundaries.iter().copied();
    for (from, to) in starts.clone().zip(starts.skip(1)) {
        let slice = Some(Interval::new(from, to)?);
        let previous = image_at(before, from);
        if previous.is_some() || current.is_none() {
            let image = previous.filter(|_| matches!(images, ChangeImages::Before | ChangeImages::Both));
            output.push(row(slice, ChangeKind::Closed, image, None));
        }
        if current.is_some() {
            let image = current.clone().filter(|_| matches!(images, ChangeImages::After | ChangeImages::Both));
            output.push(row(slice, ChangeKind::Opened, None, image));
        }
    }
    Ok(())
}

/// The image `history` (newest first) shows at `valid_at`: the newest event covering it, if a put.
/// Test infrastructure: the rows of `ids` in `table` that `view` reads, each at its cut's system time, fetched through
/// `files`, and how many rows of `table` the view reads in all. Rows, count and cut come from the one view, so a caller
/// reporting them reports one read.
#[cfg(feature = "testing")]
pub async fn visible_rows(
    view: &QueryView, files: &Arc<BufferPool>, table: &TableRef, ids: &[EntityId],
) -> Result<(Vec<(EntityId, Arc<StructFields<Value>>)>, u64)> {
    let iids = view.snapshot.snapshot().iids(table);
    let points = ids.iter().map(|id| (id.clone(), iids.of(id))).collect::<Vec<_>>();
    let count = ReadKey::Count { table: table.clone(), range: rtdb_query::CountRange::Present { columns: vec!["_id".into()], valid_at: None } };
    let keys = points.iter().map(|(_, iid)| ReadKey::Point { table: table.clone(), iid: *iid })
        .chain(std::iter::once(count.clone())).collect::<BTreeSet<_>>();
    let reads = reads::read(view.snapshot.head(), files, &keys, view.cut, 64 << 20).await?;
    let mut rows = Vec::new();
    for (id, iid) in points {
        if let Some(image) = image_at(reads.point(table, iid)?, view.cut.system_time) {
            rows.push((id, image));
        }
    }
    let total = reads.count(&count).ok_or_else(|| Anomaly::fault("rtdb/read-set-miss", "The count was not prefetched"))?;
    Ok((rows, total))
}

pub(crate) fn image_at(history: &[StoredEvent], valid_at: Timestamp) -> Option<Arc<StructFields<Value>>> {
    match &history.iter().find(|event| event.valid_time.contains(valid_at))?.operation {
        StoredOperation::Put(cells) => Some(Arc::new(cells.clone())),
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
    }
}

#[test]
fn change_rows_close_the_previous_image_and_open_the_written_one() {
    use rtdb_types::Iid;

    let table = TableRef::new("public", "facts");
    let id = EntityId::Integer(2);
    let event = |valid: Interval, system_from: i64, title: &str| StoredEvent {
        position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(system_from),
        commit_position: 0, valid_time: valid, recency: None,
        operation: StoredOperation::Put(StructFields::from([("title".into(), Value::Utf8(title.into()))])),
    };
    let previous = event(Interval::new(Timestamp(0), Timestamp(4)).unwrap(), 1, "one");
    let written = event(Interval::new(Timestamp(0), Timestamp(10)).unwrap(), 2, "two");
    let mut rows = Vec::new();
    append_change_rows(&mut rows, &table, &id, &written, std::slice::from_ref(&previous), ChangeImages::Both).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows[0].kind == ChangeKind::Closed);
    assert_eq!(rows[0].before.as_ref().unwrap()["title"], Value::Utf8("one".into()));
    assert!(rows[1].kind == ChangeKind::Opened);
    assert_eq!(rows[1].valid, Some(Interval::new(Timestamp(0), Timestamp(4)).unwrap()));
    assert!(rows[2].kind == ChangeKind::Opened);
    assert_eq!(rows[2].valid, Some(Interval::new(Timestamp(4), Timestamp(10)).unwrap()));
}

#[cfg(feature = "multi")]
pub use rtdb_db::AppliedWatch;
#[cfg(feature = "multi")]
pub use rtdb_db::{StoreReadTurn, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};

/// Without `multi` no attachment applies a log, so there is no position to watch.
#[cfg(not(feature = "multi"))]
pub enum AppliedWatch {}

#[cfg(not(feature = "multi"))]
impl AppliedWatch {
    pub fn mark_seen(&mut self) { match *self {} }

    pub async fn changed(&mut self, _until: tokio::time::Instant) -> Result<()> { match *self {} }
}

/// The byte-table adapter's exchange with a database: ranged reads, the feed of touches after a cursor, and submits and
/// handoffs under the writer epoch an exchange binds.
#[cfg(feature = "multi")]
#[async_trait]
pub trait Adapter: Send + Sync {
    /// The adapter's read of byte-table ranges at the head or at an applied position, with the plaintext view that
    /// fences its delivery.
    async fn adapter_read(
        &self, ranges: Vec<AdapterRange>, at: Option<u64>, evidence: bool, cancellation: &CancellationToken,
    ) -> Result<(AdapterRows, Arc<rtdb_storage::sealing::PlaintextView>)>;

    /// The touches of a byte table's ranges after a feed cursor, or the marker of the restore the cursor sits in.
    async fn adapter_changes(&self, request: AdapterChangesRequest, cancellation: &CancellationToken) -> Result<AdapterChanges>;

    /// Waits until this database applies a position above `observed`, including one applied before the call.
    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()>;

    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    async fn adapter_writer(&self, cancellation: &CancellationToken) -> Result<rtdb_db::AdapterWriter>;

    /// The adapter's submit, under the writer epoch its exchange bound.
    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter::Submit, cancellation: &CancellationToken,
    ) -> Result<rtdb_tx::transact::Receipt>;

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    async fn adapter_handoff(&self, from_epoch: Option<u64>, cancellation: &CancellationToken) -> Result<rtdb_db::AdapterHandoff>;
}

/// Store appends decided before a deadline that the log's cell limits let a witness bound.
#[cfg(feature = "multi")]
#[async_trait]
pub trait TimedStore: Send + Sync {
    /// Whether a timed append is ordered here now: the attachment holds the writer seat on a log with cell limits.
    async fn admits_timed_append(&self) -> bool;

    async fn append_timed_store(&self, request: TimedStoreAppend, cancellation: &CancellationToken) -> Result<TimedStoreReceipt>;
}

/// What a database's writer orders over its history: erasure, feed and Version holds, the purge floor and key reclamation.
#[async_trait]
pub trait Lifecycle: Send + Sync {
    /// Whether this attachment holds its database's writer seat now, which is where the purge floor and Version holds
    /// are ordered.
    async fn orders_writes(&self) -> bool;

    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    #[cfg(feature = "multi")]
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<Cut>;

    /// The adapter's erase, through the database's one erase entry point.
    #[cfg(feature = "multi")]
    async fn erase_rows(&self, request: rtdb_db::EraseRows, cancellation: &CancellationToken) -> Result<rtdb_db::ErasedRows>;

    #[cfg(feature = "multi")]
    async fn store_version_hold(
        &self, reader: [u8; 32], request: StoreVersionHoldRequest, cancellation: &CancellationToken,
    ) -> Result<StoreVersionHoldReply>;

    /// Success confirms the durable floor after checking the retained basis, census time, guards and current writer claim.
    async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: StoreWriterClaim,
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<()>;

    /// Runs one key reclamation pass: destroys, in the key home, the keys of the custody groups the database revoked.
    #[cfg(feature = "multi")]
    async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<rtdb_db::ReclaimedKeys>;
}

/// The refusal of a purge floor by an attachment without the Lifecycle capability.
pub fn purge_floor_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.store/purge-unsupported", "This route cannot order a store purge floor")
}

/// The refusal of a Store Version hold by an attachment without the Lifecycle capability.
pub fn version_hold_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot order a Store Version hold")
}

/// The ordered-bytes store: reads, watches, changed keys and sizes, and the turns that fence a reply.
#[async_trait]
pub trait StoreSurface: Send + Sync {
    /// One page of the ordered-bytes store at `at` (`rtdb.store.v1.Read`).
    async fn read_store(
        &self, read: StoreRead, at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage>;

    async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        mut at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Vec<StorePage>> {
        let mut pages = Vec::with_capacity(reads.len());
        for read in reads {
            let page = self.read_store(read, at, now, cancellation).await?;
            at = At::Exactly(page.cut.basis);
            pages.push(page);
        }
        Ok(pages)
    }

    #[cfg(feature = "multi")]
    async fn read_store_batch_in_turn(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, now: Timestamp, retained: Option<StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<(Vec<StorePage>, Option<StoreReadTurn>)> {
        let hold = match retained {
            Some(turn) => Some(turn),
            None => self.enter_local_store_read(at, cancellation).await?,
        };
        let at = hold.as_ref().map_or(at, |hold| At::Exactly(hold.basis()));
        let pages = self.read_store_batch(reads, at, now, cancellation).await?;
        Ok((pages, hold))
    }

    /// Revalidate a materialized Store reply before release.
    async fn check_local_store_basis(
        &self, _basis: Basis, _ranges: &[KeyRange], _cancellation: &CancellationToken,
        #[cfg(feature = "multi")] _turn: Option<&StoreReadTurn>,
    ) -> Result<()> {
        Ok(())
    }

    #[cfg(feature = "multi")]
    async fn enter_local_store_read(&self, _at: At, _cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        Ok(None)
    }

    #[cfg(feature = "multi")]
    async fn enter_local_store_watch(&self, _after: Basis, _cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        Ok(None)
    }

    #[cfg(feature = "multi")]
    async fn enter_held_store_read(
        &self, _at: At, _retention_window: bool, _reader: [u8; 32], _hold: StoreVersionHoldKey, _receiver: rtdb_format::db_log::StoreWatchReceiver, _cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot admit an exact retained Store read"))
    }

    #[cfg(feature = "multi")]
    async fn enter_held_store_watch(
        &self, _after: Basis, _reader: [u8; 32], _hold: StoreVersionHoldKey, _receiver: rtdb_format::db_log::StoreWatchReceiver, _cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot admit an exact retained Store watch"))
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes>;

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult>;

    #[cfg(feature = "multi")]
    async fn watch_store_in_turn(
        &self, watch: &mut StoreWatch, turn: Option<&StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<StoreWatchResult> {
        if let Some(turn) = turn.filter(|turn| turn.delivery_deadline().is_some()) {
            self.check_local_store_basis(watch.after, &watch.ranges, cancellation, Some(turn)).await?;
            watch.deadline = turn.bound_watch_deadline(watch.deadline)?;
        }
        self.watch_store(watch, cancellation).await
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys>;
}

/// The ordered custody catalog: its current head, original receipts, and trusted releases.
#[async_trait]
pub trait Custody: Send + Sync {
    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState>;

    fn custody_read_resources(&self) -> Option<(&Arc<BufferPool>, &Arc<rtdb_types::MemoryBudget>)>;

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt>;

    async fn store_writer_handoff_receipt(&self, _handoff: StoreWriterHandoff, _cancellation: &CancellationToken) -> Result<Receipt> {
        Err(Anomaly::unsupported("rtdb.store/handoff-unsupported", "This route cannot confirm a writer handoff"))
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.original_custody_receipt(key, basis, cancellation).await
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt>;

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()>;
}

/// The custody capability of `driver`, refused where the attachment has no ordered custody catalog.
pub fn custody(driver: &dyn ServingDriver) -> Result<&dyn Custody> {
    driver.custody().ok_or_else(|| Anomaly::unsupported("rtdb/custody-release", "The attachment has no ordered custody catalog"))
}

/// A managed workload's verbs: its writer's requests, its read root's queries and changes, and funded appointments.
#[async_trait]
pub trait Workload: Send + Sync {
    async fn managed_workload(&self, request: workload::Request, cancellation: &CancellationToken) -> Result<workload::Reply>;

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView>;

    async fn changes_workload_root(&self, request: Changes, cut: Basis, cancellation: &CancellationToken) -> Result<ChangePage>;

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool>;

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt>;

    /// Watches the log position this attachment has applied, and the log past it; a long poll over
    /// `changes_workload_root` waits on it between pages.
    async fn watch_applied(&self) -> AppliedWatch;
}

/// What an attachment's database reports to the node's health checks.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentHealth {
    /// This node writes the database under `writer_epoch`, with `unflushed_bytes` not yet in a flushed root.
    Writing { writer_epoch: u64, unflushed_bytes: u64 },
    /// This node only reads the database.
    Following,
    /// Work that holds the database, such as a flush upload, is in progress.
    Busy,
    /// The database refuses to catch up again.
    Failed(Anomaly),
}

/// The attachment's liveness, flush lag and failure, and the flush an operator asks for.
#[async_trait]
pub trait Health: Send + Sync {
    /// Answers without waiting on work in progress, so a probe never queues behind a flush.
    fn status(&self) -> AttachmentHealth;

    /// Runs a flush cut on this node's writer if policy calls for one, and reports whether one published; a follower
    /// has none to run.
    async fn finish_block(&self) -> Result<bool>;
}

/// Transactions submitted to the attachment's database, and their receipts.
#[async_trait]
pub trait Writer: Send + Sync {
    async fn transact(&self, request: Transact, cancellation: &CancellationToken) -> Result<Receipt>;

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt>;
}

pub enum TransactionWriter<'a> {
    Unscoped(&'a dyn Writer),
    Scoped { visibility: &'a dyn RowVisibility, scope: ServingScope },
}

impl TransactionWriter<'_> {
    pub async fn transact(self, request: Transact, cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.transact(request, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.transact_scoped(request, scope, cancellation).await,
        }
    }

    pub async fn tx_status(self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.tx_status(key, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.tx_status_scoped(key, &scope, cancellation).await,
        }
    }
}

/// The attachment's change feed.
#[async_trait]
pub trait Feed: Send + Sync {
    /// A cursor below the retained effect floor reports `rtdb/cursor-expired`.
    async fn changes(&self, request: Changes, cancellation: &CancellationToken) -> Result<ChangePage>;

    async fn changes_with_delivery(
        &self, request: Changes, context: Arc<QueryContext>, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, Arc<QueryContext>)> {
        let context = context.with_plaintext();
        let page = context.reading(self.changes(request, cancellation)).await?;
        Ok((page, context))
    }
}

/// The refusal of a managed workload request by an attachment without the Workload capability.
pub fn managed_workload_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb/managed-workload", "The attachment has no managed workload writer")
}

/// Reads and writes under a caller's row-visibility labels.
#[async_trait]
pub trait RowVisibility: Send + Sync {
    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt>;

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt>;

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage>;
}

/// Ranked IVF reads, served by an attachment whose catalog publishes ranked index files.
#[async_trait]
pub trait RankedIvf: Send + Sync {
    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &ranked_ivf::Target, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, ranked_ivf::Catalog)>;
}

/// An admitted database attachment. Each mode establishes its own barriers and publishes only applied state.
#[async_trait]
pub trait ServingDriver: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn features(&self) -> &[&str];
    fn token_authority(&self) -> Option<TokenAuthority> { None }
    fn uses_database_tokens(&self) -> bool { false }
    /// The pool a query reads this attachment's files through, when its files live in storage of its own rather than
    /// the node database's.
    fn files(&self) -> Option<Arc<BufferPool>> { None }

    #[cfg(feature = "multi")]
    fn timed_store(&self) -> Option<&dyn TimedStore> { None }

    #[cfg(feature = "multi")]
    fn adapter(&self) -> Option<&dyn Adapter> { None }

    fn writer(&self) -> Option<&dyn Writer> { None }

    fn feed(&self) -> Option<&dyn Feed> { None }

    fn workload(&self) -> Option<&dyn Workload> { None }

    fn row_visibility(&self) -> Option<&dyn RowVisibility> { None }

    fn health(&self) -> Option<&dyn Health> { None }

    async fn check_custody_delivery(&self, groups: &BTreeSet<CustodyGroupId>, _cancellation: &CancellationToken) -> Result<()> {
        if groups.is_empty() { return Ok(()); }
        Err(rtdb_types::Anomaly::unsupported("rtdb/row-custody", "The query route has no protected delivery authority"))
    }

    async fn check_read_delivery(&self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        if generation.is_some() {
            return Err(rtdb_types::Anomaly::fault("rtdb/delivery-generation", "The serving route cannot verify its view generation"));
        }
        self.check_custody_delivery(groups, cancellation).await
    }

    async fn release_read(
        &self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_storage::sealing::ReleasePermit>> {
        self.check_read_delivery(generation, groups, cancellation).await?;
        Ok(None)
    }

    /// Refuses `rtdb/erased-since-basis` once work opened under `basis` has outlived `T_INFLIGHT` past an erase its
    /// masks miss; a route over no erase ledger has none to miss.
    async fn check_erased_since(&self, _basis: &rtdb_index::erase_inflight::InflightBasis, _cancellation: &CancellationToken) -> Result<()> {
        Ok(())
    }

    fn custody(&self) -> Option<&dyn Custody> { None }

    fn store(&self) -> Option<&dyn StoreSurface> { None }

    fn lifecycle(&self) -> Option<&dyn Lifecycle> { None }

    async fn query_sql(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken)
        -> Result<(QueryView, Option<Arc<rtdb_storage::cache::BufferPool>>)> {
        Ok((self.query(source, false, now, cancellation).await?, None))
    }

    async fn query_head(&self, _at: At, _now: Timestamp, _cancellation: &CancellationToken) -> Result<QueryHead> {
        Err(Anomaly::unsupported("rtdb/query-head", "The attachment cannot capture a query head"))
    }

    async fn query(
        &self,
        source: QuerySource,
        track: bool,
        now: Timestamp,
        cancellation: &CancellationToken,
    ) -> Result<QueryView>;

    async fn query_ranked_artefacts(
        &self, _database: &str, source: QuerySource, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.query(source, false, now, cancellation).await
    }

    fn ranked_ivf(&self) -> Option<&dyn RankedIvf> { None }
}

/// The bytes one Store page may prefetch; a page whose range reads more refuses `Overloaded` before any effect.
const STORE_PAGE_READ_BYTES: u64 = 8 << 20;

/// One Store page at `cut`, read as a prefetched range of the store relation beside the closure markers its fence reads.
pub async fn store_page(head: &HeadState, storage: &Arc<BufferPool>, at: Cut, read: &StoreRead) -> Result<StorePage> {
    let range = read.range.page_range(read.after.as_deref(), read.reverse);
    let markers = closure_marker_ranges(std::slice::from_ref(&read.range), at.basis);
    let keys = std::iter::once(range).chain(markers.iter().cloned())
        .map(|range| ReadKey::Range { table: rtdb_index::store::store_table(), lo: range.start, hi: range.end.unwrap_or_default() })
        .collect();
    let reads = reads::read(head, storage, &keys, at, STORE_PAGE_READ_BYTES).await?;
    StoreView::new(&ClosureMarkerReads::new(&reads, &markers), &head.meta, at, head.snapshot.lineage_keys()).store_page(read)
}

/// Refuses while a store closure over `ranges` is still building at `served`.
pub(crate) async fn require_store_closure_ready(
    head: &HeadState, storage: &Arc<BufferPool>, ranges: &[KeyRange], served: Basis,
) -> Result<()> {
    if !ranges.iter().any(needs_closure_check) {
        return ranges.iter().try_for_each(KeyRange::check);
    }
    let cut = head.cut();
    let key = ReadKey::Range { table: rtdb_index::store::store_table(), lo: Vec::new(), hi: Vec::new() };
    let reads = reads::read(head, storage, &BTreeSet::from([key]), cut, STORE_PAGE_READ_BYTES).await?;
    StoreView::new(&WholeStore(&reads), &head.meta, cut, head.snapshot.lineage_keys()).require_store_closure_ready_at(ranges, served)
}

/// Answers every key range of the store from one read of the whole store, since a closure check reads ranges of
/// its own choosing.
struct WholeStore<'a>(&'a ReadSet);

impl StoreReads for WholeStore<'_> {
    fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        let entries = self.0.range(table, &[], &[])?;
        Ok(entries.iter().find(|(_, events)| events.iter().any(|event| event.iid == iid))
            .map_or(&[][..], |(_, events)| events.as_slice()))
    }

    fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        let entries = self.0.range(table, &[], &[])?;
        let start = entries.partition_point(|(key, _)| key.as_slice() < lo);
        let end = if hi.is_empty() { entries.len() } else { entries.partition_point(|(key, _)| key.as_slice() < hi) };
        Ok(&entries[start..end.max(start)])
    }
}

/// The store keys each batch of `(after, through]` touched, read through the page [`rtdb_index::fold_meta::Lineage::feed_bound`] allows: a
/// page stops at the next restore's cap, and a cursor at a cap gets the restore's marker.
pub(crate) async fn store_touches(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, recent: batches::Recent<'_>, after: Basis, through: Basis,
) -> Result<StoreTouches> {
    let store = BTreeSet::from([rtdb_index::store::store_table()]);
    let bound = if after.position() <= through.position() {
        head.meta.lineage().feed_bound(after.position(), through.position())?
    } else {
        rtdb_index::fold_meta::FeedBound { restored: None, through: through.position(), stop: None }
    };
    let batches = batches::read(head, storage, memory, recent, &store, after.position(), bound.through).await?;
    Ok(StoreTouches {
        index: batches::store_touches(&batches),
        through: Basis::new(through.database_id(), bound.through),
        restored: bound.restored,
    })
}

/// One page of the store keys changed in `(changes.after, changes.through]`, retained above `floor`.
pub(crate) async fn changed_store_keys(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, recent: batches::Recent<'_>, changes: &StoreChanges, floor: Basis,
) -> Result<StoreChangedKeys> {
    require_store_closure_ready(head, storage, changes.ranges(), changes.after).await?;
    let through = head.cut().basis;
    let store = BTreeSet::from([rtdb_index::store::store_table()]);
    let upper = changes.through().position().min(through.position());
    let bound = head.meta.lineage().feed_bound(changes.after.position(), upper.max(changes.after.position()))?;
    let restarted;
    let changes = if bound.restored.is_some() && changes.continues() {
        restarted = changes.restarted();
        &restarted
    } else {
        changes
    };
    let batches = batches::read(head, storage, memory, recent, &store, changes.after.position(), bound.through).await?;
    let groups = batches.iter().map(|batch| (batch.cut.basis, batch.writes.len(), batch.store_keys()));
    let page = changes.page(floor, through, Basis::new(through.database_id(), bound.through), groups)?;
    Ok(StoreChangedKeys { restored: bound.restored, ..page })
}

/// Every version of the given entities visible at `at`, newest first per entity.
pub(crate) async fn point_histories(
    head: &HeadState, storage: &Arc<BufferPool>, at: Cut, entities: impl IntoIterator<Item = (TableRef, rtdb_types::Iid)>,
    bytes: u64,
) -> Result<ReadSet> {
    let keys = entities.into_iter().map(|(table, iid)| ReadKey::Point { table, iid }).collect::<BTreeSet<_>>();
    reads::read(head, storage, &keys, at, bytes).await
}

/// The bytes a whole small system relation may read.
const SYSTEM_RELATION_READ_BYTES: u64 = 8 << 20;

/// The current image at the head of every entity in `table`, with the basis of the batch that wrote it.
/// Small system relations (the deployment catalog) read this way instead of through SQL.
pub async fn current_images(
    head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
) -> Result<Vec<(Basis, Arc<StructFields<Value>>)>> {
    let cut = head.cut();
    let key = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let reads = reads::read(head, storage, &BTreeSet::from([key]), cut, SYSTEM_RELATION_READ_BYTES).await?;
    let mut images = Vec::new();
    for (_, history) in reads.range(table, &[], &[])? {
        let Some(current) = history.iter().find(|event| event.valid_time.contains(cut.system_time)) else { continue };
        let StoredOperation::Put(cells) = &current.operation else { continue };
        let written = Basis::new(cut.basis.database_id(), reads::batch_written_at(head, storage, current.system_from).await?);
        images.push((written, Arc::new(cells.clone())));
    }
    Ok(images)
}

pub(crate) fn require_unlabelled_store(meta: &FoldMeta) -> Result<()> {
    if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
    }
    Ok(())
}
