use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_types::applied_cut::{Cut, RestoreMark};
use rtdb_types::custody_release::CustodyGroupId;
use rtdb_fold::meta::{store_rows::StoreReads};
use rtdb_cell::read_progress::AppliedProgress;
use rtdb_fold::head::HeadState;
use rtdb_fold::persisted::{ReadKey, ReadSet};
use rtdb_keys::storage::cache::BufferPool;
use crate::feed_batches::{AppliedBatch, read_applied_batches};
use rtdb_query::QueryContext;
use rtdb_tx::transact::workload;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Iid, Interval, MemoryBudget, Result, StructFields, TableRef, Timestamp, Value, rtdb_v1::Basis};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Decodes the event time projected by a SQL history read.
pub fn history_event_time(
    field: &arrow_schema::Field, column: &dyn arrow_array::Array, row: usize, timezone: &str,
) -> Result<Timestamp> {
    let value = rtdb_columnar::read_value(field, column, row)?;
    rtdb_expr::timestamp_micros(&value, timezone)
}

#[cfg(test)]
#[test]
fn history_event_time_uses_the_projected_timestamp() {
    let batch = arrow_array::TimestampMicrosecondArray::from(vec![Some(-2), Some(7)]).with_timezone("UTC");
    let field = arrow_schema::Field::new("time", arrow_array::Array::data_type(&batch).clone(), false);
    assert_eq!(history_event_time(&field, &batch, 1, "UTC").unwrap(), Timestamp(7));
}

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

    pub fn require_limit(&self) -> Result<()> {
        if self.limit == 0 {
            return Err(Anomaly::incorrect("rtdb/change-limit", "Changes requires a positive group limit"));
        }
        Ok(())
    }

    /// Reads one held page per observed applied position until the request can answer or its wait expires.
    pub async fn poll_attachment<Page>(
        &self, watch: impl Future<Output = AppliedProgress>, now: impl Fn() -> Instant,
        cancellation: &CancellationToken, interrupted: impl FnOnce() -> Anomaly, mut read: impl FnMut() -> Page,
    ) -> Result<ChangePage>
    where
        Page: Future<Output = Result<ChangePage>>,
    {
        cancellation.run_until_cancelled(async {
            let start = now();
            let mut applied = watch.await;
            loop {
                applied.mark_seen();
                let page = read().await?;
                let remaining = self.wait.saturating_sub(now().saturating_duration_since(start));
                if !page.groups.is_empty() || page.restored.is_some() || self.until.is_some() && page.complete || remaining.is_zero() {
                    return Ok(page);
                }
                applied.changed(now() + remaining).await?;
            }
        }).await.ok_or_else(interrupted)?
    }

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
    async fn watch_applied(&self) -> AppliedProgress;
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

/// The head a change feed reads its batches above `floor` from, and reads their before images against.
pub struct ChangeSource<'a> {
    pub head: &'a HeadState,
    pub storage: &'a Arc<BufferPool>,
    pub memory: &'a Arc<MemoryBudget>,
    pub floor: u64,
    pub generation: Option<u64>,
}

impl ChangeSource<'_> {
    fn through(&self) -> u64 { self.head.cut().basis.position() }

    pub async fn batches(&self, tables: &BTreeSet<TableRef>, after: u64, upper: u64) -> Result<Vec<AppliedBatch>> {
        read_applied_batches(self.head, self.storage, self.memory, tables, after, upper).await
    }
}

/// The bytes one change group may prefetch for its before images.
pub const CHANGE_IMAGE_READ_BYTES: u64 = 8 << 20;

pub async fn change_page(source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
    let database_id = source.head.cut().basis.database_id();
    let position = |basis: Basis| {
        if basis.database_id() != database_id {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        Ok(basis.position())
    };
    request.require_limit()?;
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
    let order: Box<dyn Iterator<Item = &AppliedBatch> + Send> = if descending {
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

pub async fn point_histories(
    head: &HeadState, storage: &Arc<BufferPool>, at: Cut, entities: impl IntoIterator<Item = (TableRef, rtdb_types::Iid)>,
    bytes: u64,
) -> Result<ReadSet> {
    let keys = entities.into_iter().map(|(table, iid)| ReadKey::Point { table, iid }).collect::<BTreeSet<_>>();
    rtdb_fold::persisted::read_with_limit(head, storage, &keys, at, bytes).await
}
