use std::{collections::BTreeSet, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index_meta::{CustodyGroupId, Cut, RestoreMark};
use rtdb_log::AppliedWatch;
use rtdb_query::QueryContext;
use rtdb_tx::transact::workload;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Interval, Result, StructFields, TableRef, Timestamp, Value, rtdb_v1::Basis};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub type CustodyContributors = BTreeSet<(CustodyGroupId, [u8; 32])>;

pub struct WorkloadReadCut {
    pub basis: Basis,
    pub custody_groups: Option<BTreeSet<CustodyGroupId>>,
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
    pub fn read_tables(&self) -> Vec<TableRef> { self.tables.iter().cloned().collect() }

    pub async fn poll_workload<W: WorkloadFeed + ?Sized, Admitted, E>(
        &self, workload: Option<&W>, clock: &dyn rtdb_types::HostClock, cancellation: &CancellationToken,
        mut admit: impl FnMut() -> Admitted, map_anomaly: impl Fn(Anomaly) -> E, cancelled: impl FnOnce() -> E,
    ) -> std::result::Result<(ChangePage, WorkloadReadCut), E>
    where
        Admitted: std::future::Future<Output = std::result::Result<WorkloadReadCut, E>>,
    {
        let started = clock.runtime_now();
        let mut applied = match workload {
            Some(workload) => Some(workload.watch_applied().await),
            None => None,
        };
        loop {
            if let Some(applied) = &mut applied { applied.mark_seen(); }
            let cut = admit().await?;
            let workload = workload.ok_or_else(|| map_anomaly(workload::denied()))?;
            let page = workload.changes_workload_root(self.clone(), cut.basis, cancellation).await.map_err(&map_anomaly)?;
            let remaining = self.wait.saturating_sub(clock.runtime_now().saturating_duration_since(started));
            let answered = !page.groups.is_empty() || page.restored.is_some()
                || self.until.is_some() && page.complete || remaining.is_zero();
            let Some(applied) = applied.as_mut().filter(|_| !answered) else {
                return Ok((page, cut));
            };
            let change = applied.changed(Instant::from_std(clock.runtime_now()) + remaining);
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

pub struct ChangePage {
    /// The restore the page's cursor crosses, reported ahead of every group: every batch after its time up to its
    /// record reads as never written. A cursor at its position reads on without a rebuild.
    pub restored: Option<RestoreMark>,
    pub scoped_custody: Option<(Basis, CustodyContributors)>,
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

#[async_trait]
pub trait WorkloadFeed: Send + Sync {
    async fn changes_workload_root(&self, request: Changes, cut: Basis, cancellation: &CancellationToken) -> Result<ChangePage>;

    /// Watches the log position this attachment has applied, and the log past it; a long poll over
    /// `changes_workload_root` waits on it between pages.
    async fn watch_applied(&self) -> AppliedWatch;
}

/// Appends the change rows of one written event of `id`, slicing its valid interval at every boundary
/// of `before`, the entity's history visible at the previous cut (newest first).
pub fn append_change_rows(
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
fn image_at(history: &[StoredEvent], valid_at: Timestamp) -> Option<Arc<StructFields<Value>>> {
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
