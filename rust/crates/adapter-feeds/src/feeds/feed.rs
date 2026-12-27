#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_step;
pub use change_step::ChangeImages;
pub(crate) use change_step::follows;
use change_step::DropNotice;

use rtdb_domain::scope::{ScopeGrant, ScopeFilter, RowAccess};
use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc, time::Duration};

use rtdb_format::event::{StoredEvent, StoredOperation};
use {rtdb_value::coord::TimedCut as Cut, rtdb_history::lineage::RestoreMark};
/// Progress of the attachment whose applied cut bounds a change page.
#[async_trait::async_trait]
pub trait AttachmentProgress: Send {
    fn mark_seen(&mut self);
    async fn changed(&mut self, until: Instant) -> Result<()>;
}

use crate::read_capture::CapturedHead;
use crate::read_files::{DatabaseFiles, StandingRows};
use crate::ordered_reads::{EraseLine, RangeErasures};
use super::adapter_changes::{generation_at, of_generation, scope_column_at_change};
use super::batch_order::{Close, Span, close_plan, superseded};
#[cfg(test)]
use super::batch_order::closes;
use super::page_end::{FeedStop, GroupStep, PageBound, PageEnd, await_progress, before_stop, first_stop, group_step, page_bound, page_end};
use rtdb_fold_core::temporal::time_map;
use rtdb_fold_persisted::{history::require_database, typed_columns::{ReadDefinitions, may_define}};
use rtdb_typed_engine::changes::Coverage;
use rtdb_typed_model::changes::{
    erase_notice, erase_reader, expired_by_version, read_erased, reads_erased_sample, within, EraseNotice, ErasedRow,
    Reader, Remains,
};
use crate::retained_batches::{AppliedBatch, BatchWrite, FeedHistory, read_applied_batches, recorded_position};
use {
    rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, TableRef}, time::{Interval, NewestEvent}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::{Cut as Basis, Version}},
    rtdb_budget::memory::MemoryBudget,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ChangeOrder {
    Ascending,
    Descending,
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
    pub fn require_limit(&self) -> Result<()> {
        if !change_step::admits_groups(self.limit) {
            return Err(Anomaly::from_code(crate::errors::CHANGE_LIMIT, "Changes requires a positive group limit"));
        }
        Ok(())
    }

    /// Reads one held page per observed applied position until the request can answer or its wait expires.
    pub async fn poll_attachment<Answer: AsRef<ChangePage>, Page, Progress: AttachmentProgress>(
        &self, watch: impl Future<Output = Progress>, now: impl Fn() -> Instant,
        cancellation: &CancellationToken, interrupted: impl FnOnce() -> Anomaly, mut read: impl FnMut() -> Page,
    ) -> Result<Answer>
    where
        Page: Future<Output = Result<Answer>>,
    {
        cancellation.run_until_cancelled(async {
            let start = now();
            let mut applied = watch.await;
            loop {
                applied.mark_seen();
                let answer = read().await?;
                let page = answer.as_ref();
                let remaining = self.wait.saturating_sub(now().saturating_duration_since(start));
                if !await_progress(
                    page.coverage.reach(), self.until.is_some(), page.groups.len(), page.restored.is_some(), remaining.as_nanos(),
                ) {
                    return Ok(answer);
                }
                applied.changed(now() + remaining).await?;
            }
        }).await.ok_or_else(interrupted)?
    }
}

pub struct ChangePage {
    /// The restore the page's cursor crosses, reported ahead of every group: every batch after its time up to its
    /// record reads as never written. A cursor at its position reads on without a rebuild.
    pub restored: Option<RestoreMark>,
    pub groups: Vec<ChangeGroup>,
    /// The placement changes of a database of shards in the page's window, each once at the version of its `Place`
    /// (SHARD-v2 ix-interface 3): the query layer re-routes the live queries on the moved places and wakes them. Empty at
    /// N = 1 and for a page that crosses no `Place`.
    pub through: Basis,
    /// What the page gives of the interval that was asked. `through` is its position.
    pub coverage: Coverage,
}

impl AsRef<ChangePage> for ChangePage {
    fn as_ref(&self) -> &ChangePage { self }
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
    /// The positions that wrote `before` and `after`, where they name one.
    pub written: (Option<u64>, Option<u64>),
}

impl ChangeRow {
    fn images(&mut self) -> impl Iterator<Item = (&mut Arc<StructFields<Value>>, Option<u64>)> {
        let (before, after) = self.written;
        self.before.as_mut().map(|image| (image, before)).into_iter().chain(self.after.as_mut().map(|image| (image, after)))
    }
}

/// No page follows the cursor: it is below the retained floor, or an erase removed a row the reader may hold and left nothing
/// to show it by. The SQL feeds answer both alike for every reader and do not say which, so the answer claims of no version that
/// it is gone, and tells of no row, no erase and no range. The reader takes a new read and follows from its cut. The typed
/// feeds turn it into a [`rtdb_typed_model::changes::FeedEnd`].
pub fn cursor_expired() -> Anomaly {
    Anomaly::from_code(crate::errors::CURSOR_EXPIRED, "The feed cannot go on from this changes cursor. Read again and follow from the basis of that read")
}

/// The answer to a cursor that a drop at version `at` left behind, both counted as the reader counts. The code is that of
/// [`cursor_expired`], so every client that reads again on it does so here too. `table` is named only to a reader who may know
/// it.
pub fn table_dropped(table: Option<&TableRef>, at: u64) -> Anomaly {
    let named = table.map_or_else(|| "A table".to_owned(), |table| format!("Table {table}"));
    let dropped = Anomaly::from_code(crate::errors::CURSOR_EXPIRED, format!(
        "{named} was dropped at version {at}, which ends every row read from it before. Read again and follow from the basis of that read"
    )).with_context("dropped-at", at.into());
    match table { Some(table) => dropped.with_context("dropped-table", table.to_string().into()), None => dropped }
}

/// The events of one batch that supersede each of its writes. A batch may write one entity several times over the same
/// valid time, and only the last write covering an instant is ever read there.
pub struct BatchOrder<'a>(BTreeMap<(&'a TableRef, Iid), Vec<&'a StoredEvent>>);

impl<'a> BatchOrder<'a> {
    pub fn of(writes: impl IntoIterator<Item = &'a BatchWrite>) -> Self {
        let mut entities = BTreeMap::<_, Vec<&StoredEvent>>::new();
        for write in writes {
            entities.entry((&write.table, write.event.iid)).or_default().push(&write.event);
        }
        for events in entities.values_mut() {
            events.sort_unstable_by_key(|event| event.header().precedence());
        }
        Self(entities)
    }

    /// The events of `write`'s entity that the batch wrote after it.
    pub fn after<'s>(&'s self, write: &'s BatchWrite) -> &'s [&'s StoredEvent] {
        let Some(events) = self.0.get(&(&write.table, write.event.iid)) else { return &[] };
        let written = NewestEvent::default().shown(write.event.header().precedence());
        let (_, later) = events.split_at(events.partition_point(|event| written.covers(event.header().precedence())));
        later
    }
}

/// Appends the change rows of one written event of `id`, slicing its valid interval at every boundary
/// of `before`, the entity's versions that stood at the previous cut (newest first). A slice one of `later`, the events the
/// same batch wrote after it, also covers is that event's to report: a batch closes and opens each instant at most once.
/// A put whose `_expires` has passed at the batch's own time opens nothing and shows no image: a row the sweep removes,
/// or a write replaces after its expiry, still closes, so a mirror drops it.
pub fn append_change_rows(
    output: &mut Vec<ChangeRow>,
    table: &TableRef,
    id: &EntityId,
    written: &StoredEvent,
    later: &[&StoredEvent],
    before: &[StoredEvent],
    images: ChangeImages,
) -> Result<()> {
    let row = |valid, kind, before, after| ChangeRow {
        table: table.clone(), id: id.clone(), valid, kind, erased_written_basis: None, before, after, written: (None, None),
    };
    let valid = written.valid_time;
    if matches!(written.operation, StoredOperation::Erase | StoredOperation::Redacted) {
        output.push(row(Some(valid), ChangeKind::Erased, None, None));
        return Ok(());
    }
    let current = opened_image(written)?;
    let boundaries = slice_boundaries(valid, before, later);
    let later: Vec<_> = later.iter()
        .map(|event| Span { from: event.valid_time.lower().0, to: event.valid_time.upper().0 }).collect();
    let starts = boundaries.iter().copied();
    for (from, to) in starts.clone().zip(starts.skip(1)) {
        if superseded(&later, from.0) { continue; }
        let slice = Some(Interval::new(from, to)?);
        let closed = |image, at| ChangeRow {
            written: (at, None), ..row(slice, ChangeKind::Closed, image, None)
        };
        close_slice(output, image_at(before, from), &current, images, written.system_from, closed)?;
        if current.is_some() {
            let image = current.clone().filter(|_| change_step::shows_after(images));
            output.push(ChangeRow { written: (None, recorded_position(written)), ..row(slice, ChangeKind::Opened, None, image) });
        }
    }
    Ok(())
}

/// Whether the lifetime of a stored row goes on at `at`.
fn live_at(cells: &StructFields<Value>, at: Timestamp) -> Result<bool> {
    Ok(rtdb_domain::liveness::expiry_live_at(rtdb_fold_persisted::persisted::stored_expiry(cells)?, at.0))
}

/// The image that `written` opens: that of a put whose lifetime goes on at its own batch.
fn opened_image(written: &StoredEvent) -> Result<Option<Arc<StructFields<Value>>>> {
    Ok(match &written.operation {
        StoredOperation::Put(cells) if live_at(cells, written.system_from)? => Some(Arc::new(cells.clone())),
        StoredOperation::Put(_) | StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
    })
}

/// Every instant of `valid` at which an earlier or a later event starts or ends, between the bounds of `valid`.
fn slice_boundaries(valid: Interval, before: &[StoredEvent], later: &[&StoredEvent]) -> BTreeSet<Timestamp> {
    let mut boundaries = BTreeSet::from([valid.lower(), valid.upper()]);
    for event in before.iter().chain(later.iter().copied()) {
        boundaries.extend([event.valid_time.lower(), event.valid_time.upper()].into_iter()
            .filter(|boundary| valid.contains(*boundary)));
    }
    boundaries
}

/// Appends the close of one slice, whose row `closed` makes from the image that it may show and the position of that image.
fn close_slice(
    output: &mut Vec<ChangeRow>,
    previous: Option<(Arc<StructFields<Value>>, Option<u64>)>,
    current: &Option<Arc<StructFields<Value>>>,
    images: ChangeImages,
    batch_time: Timestamp,
    closed: impl Fn(Option<Arc<StructFields<Value>>>, Option<u64>) -> ChangeRow,
) -> Result<()> {
    let live = |cells: &StructFields<Value>| live_at(cells, batch_time);
    match close_plan(previous, current.is_some(), change_step::shows_before(images)) {
        Close::Omit => {}
        Close::Clear => output.push(closed(None, None)),
        Close::CheckExpiry((cells, at)) => {
            if live(&cells)? {
                output.push(closed(Some(cells), at));
            } else {
                output.push(closed(None, None));
            }
        }
    }
    Ok(())
}

/// The image `history` (newest first) shows at `valid_at`, with the position that wrote it: the newest event covering it,
/// if a put.
fn image_at(history: &[StoredEvent], valid_at: Timestamp) -> Option<(Arc<StructFields<Value>>, Option<u64>)> {
    let event = history.iter().find(|event| event.valid_time.contains(valid_at))?;
    match &event.operation {
        StoredOperation::Put(cells) => Some((Arc::new(cells.clone()), recorded_position(event))),
        StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
    }
}

#[test]
fn change_rows_close_the_previous_image_and_open_the_written_one() {
    use rtdb_value::id::Iid;

    let table = TableRef::new("public", "facts");
    let id = EntityId::Integer(2);
    let event = |valid: Interval, system_from: i64, title: &str| StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(system_from),
        commit_position: 0, valid_time: valid, recency: None,
        operation: StoredOperation::Put(StructFields::from([("title".into(), Value::Utf8(title.into()))])),
    };
    let previous = event(Interval::new(Timestamp(0), Timestamp(4)).unwrap(), 1, "one");
    let written = event(Interval::new(Timestamp(0), Timestamp(10)).unwrap(), 2, "two");
    let mut rows = Vec::new();
    append_change_rows(&mut rows, &table, &id, &written, &[], std::slice::from_ref(&previous), ChangeImages::Both).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows[0].kind == ChangeKind::Closed);
    assert_eq!(rows[0].before.as_ref().unwrap()["title"], Value::Utf8("one".into()));
    assert!(rows[1].kind == ChangeKind::Opened);
    assert_eq!(rows[1].valid, Some(Interval::new(Timestamp(0), Timestamp(4)).unwrap()));
    assert!(rows[2].kind == ChangeKind::Opened);
    assert_eq!(rows[2].valid, Some(Interval::new(Timestamp(4), Timestamp(10)).unwrap()));
}

/// A sweep's delete, or a write over the row, closes a row whose lifetime ended before the batch, and shows no image of it.
/// A put that is itself expired opens nothing.
#[test]
fn a_change_row_shows_no_image_of_a_row_expired_at_its_batch() {
    let table = TableRef::new("public", "facts");
    let id = EntityId::Integer(2);
    let put = |title: &str, expires: i64| StoredOperation::Put(StructFields::from([
        ("title".into(), Value::Utf8(title.into())),
        ("_expires".into(), Value::instant(expires, rtdb_value::logical::TimeUnit::Microsecond, "UTC")),
    ]));
    let event = |system_from: i64, operation| StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(system_from),
        commit_position: 0, valid_time: Interval::from_micros(0, 10).unwrap(), recency: None, operation,
    };
    let previous = event(1, put("old", 5));
    let changes = |written: StoredEvent| {
        let mut rows = Vec::new();
        append_change_rows(&mut rows, &table, &id, &written, &[], std::slice::from_ref(&previous), ChangeImages::Both).unwrap();
        rows.iter().map(|row| (row.kind == ChangeKind::Opened, row.before.is_some(), row.after.is_some())).collect::<Vec<_>>()
    };
    assert_eq!(changes(event(4, StoredOperation::DELETE)), [(false, true, false)]);
    assert_eq!(changes(event(5, StoredOperation::DELETE)), [(false, false, false)]);
    assert_eq!(changes(event(5, put("new", 9))), [(false, false, false), (true, false, true)]);
    assert_eq!(changes(event(5, put("late", 5))), [(false, false, false)]);
}

/// Two writes of one batch overlap in valid time. The feed reports what the batch changed.
/// Negative control: with no `later` events the previous image of [2, 4) is closed twice, and the superseded image of
/// [2, 6), which no cut ever read, is opened.
#[test]
fn a_batch_reports_each_instant_once_by_the_last_write_covering_it() {
    let table = TableRef::new("public", "facts");
    let id = EntityId::Integer(2);
    let event = |from: i64, to: i64, system_from: i64, commit_position: u32, title: &str| StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(system_from),
        commit_position, valid_time: Interval::from_micros(from, to).unwrap(), recency: None,
        operation: StoredOperation::Put(StructFields::from([("title".into(), Value::Utf8(title.into()))])),
    };
    let previous = event(0, 4, 1, 0, "previous");
    // The page may hold a batch's events in any order.
    let writes = [event(2, 10, 2, 1, "last"), event(0, 6, 2, 0, "first")]
        .map(|event| BatchWrite { table: table.clone(), id: id.clone(), event });
    let order = BatchOrder::of(&writes);
    assert!(order.after(&writes[0]).is_empty());
    assert_eq!(order.after(&writes[1]).len(), 1);
    let mut hidden = Vec::new();
    append_change_rows(&mut hidden, &table, &id, &writes[1].event, order.after(&writes[1]),
        std::slice::from_ref(&previous), ChangeImages::After).unwrap();
    assert_eq!(hidden.len(), 2);
    assert!(hidden[0].kind == ChangeKind::Closed && hidden[0].before.is_none());
    assert!(hidden[1].kind == ChangeKind::Opened && hidden[1].after.is_some());
    let mut rows = Vec::new();
    for write in &writes {
        append_change_rows(&mut rows, &table, &id, &write.event, order.after(write), std::slice::from_ref(&previous), ChangeImages::Both).unwrap();
    }
    let title = |image: &Option<Arc<StructFields<Value>>>| image.as_ref().map(|cells| cells["title"].clone());
    let named = |text: &str| Some(Value::Utf8(text.into()));
    let mut seen = rows.iter().map(|row| {
        let valid = row.valid.unwrap();
        (valid.lower().0, valid.upper().0, row.kind == ChangeKind::Opened, title(&row.before), title(&row.after))
    }).collect::<Vec<_>>();
    seen.sort_by_key(|row| (row.0, row.2));
    assert_eq!(seen, [
        (0, 2, false, named("previous"), None),
        (0, 2, true, None, named("first")),
        (2, 4, false, named("previous"), None),
        (2, 4, true, None, named("last")),
        (4, 10, true, None, named("last")),
    ]);
}

/// The head a change feed reads its batches above `floor` from, and reads their before images against.
pub struct ChangeSource<'a> {
    pub head: &'a CapturedHead,
    pub storage: &'a DatabaseFiles,
    pub memory: &'a Arc<MemoryBudget>,
    pub floor: u64,
}

impl ChangeSource<'_> {
    /// Whether the scope reads every row of the table under the declaration of the change at `time`, which its position tells
    /// from another one of the same time.
    pub(super) fn exposes_table(&self, scope: &ScopeFilter, table: &TableRef, time: Timestamp, position: Option<u64>) -> bool {
        let governed = scope_column_at_change(self.head, table, time, position).is_some();
        scope.for_table(governed) == RowAccess::All
    }

    fn through(&self) -> u64 { self.head.cut().basis.position() }

    /// Whether an image of `groups` is of a table that can have a typed definition.
    pub fn images_typed_rows(&self, groups: &[ChangeGroup]) -> bool {
        groups.iter().flat_map(|group| &group.rows).any(|row| {
            change_step::has_image(row.before.is_some(), row.after.is_some()) && may_define(self.head.fold().snapshot(), &row.table)
        })
    }

    /// Shows in the images of a page what a read at `through`, the cut the page reaches, shows: the backfill of a column that
    /// a later definition of the same table added. A page can pass a drop, and an image stays one of the table before it.
    pub async fn show_backfills(&self, groups: &mut [ChangeGroup], through: u64) -> Result<()> {
        if !self.images_typed_rows(groups) { return Ok(()); }
        let definitions = ReadDefinitions::through_head(self.head.fold(), self.storage.engine_files()).await?;
        let index = self.head.fold().meta.index();
        for row in groups.iter_mut().flat_map(|group| &mut group.rows) {
            if !may_define(self.head.fold().snapshot(), &row.table) { continue; }
            let table = row.table.clone();
            for (image, written) in row.images() {
                let last = index.definition_history(&table).fold(through, |limit, (at, definition)| {
                    change_step::image_limit(limit, definition.generation, at.0, written)
                });
                let columns = definitions.at(Version(last)).of(&table, None)?;
                for (name, backfill) in &columns.backfills {
                    if backfill.stands_for(image.get(name), written) {
                        Arc::make_mut(image).insert(name.clone(), backfill.value.clone());
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn batches(&self, tables: &BTreeSet<TableRef>, after: u64, upper: u64) -> Result<Vec<AppliedBatch>> {
        read_applied_batches(self.head, self.storage, self.memory, tables, after, upper).await
    }

    /// The first drop in `(after, upper]` of a table that the reader follows. A drop writes no row, so no group of a page shows
    /// it, and the reader's copy still holds the rows of the table. A drop and a new definition in one commit leave one
    /// definition, which carries the stamp of the drop. `may_hold` says whether the reader can hold rows of the table that a
    /// drop at that version ends.
    pub fn drop_end(
        &self, tables: &BTreeSet<TableRef>, after: u64, upper: u64, may_hold: impl Fn(&TableRef, u64) -> bool,
    ) -> Option<(u64, TableRef)> {
        let index = self.head.fold().meta.index();
        index.changed_tables_after(Version(after))
            .filter(|table| change_step::follows((!tables.is_empty()).then(|| tables.contains(*table)), table.schema == time_map::SCHEMA))
            .filter_map(|table| {
                let at = index.definition_history(table)
                    .filter(|(at, definition)| change_step::drops_within(definition.generation, at.0, after, upper))
                    .map(|(at, _)| at.0)
                    .find(|&at| may_hold(table, at))?;
                Some((at, table.clone()))
            })
            .min()
    }

    /// The first position of `(after, upper]` where an erase ends the feed of a reader of `scope`: it removed a row the
    /// reader may hold, and `shows` finds no change in the page that says so. An erase only the reader's other scopes
    /// could read is passed, so the page tells nothing of it. The feed's masks must hold every erase through `upper`, as
    /// `batches` requires.
    pub async fn erase_end(
        &self, tables: &BTreeSet<TableRef>, scope: &ScopeFilter, starts_empty: bool, after: u64, upper: u64,
        shows: impl Fn(u64, &TableRef, Iid) -> bool,
    ) -> Result<Option<u64>> {
        if change_step::tells_no_erase(starts_empty, after, upper) { return Ok(None); }
        let every_table = if tables.is_empty() { self.head.fold().snapshot().tables() } else { Default::default() };
        let (head, _rows) = self.head.telling(self.storage, |table| {
            change_step::asked((!tables.is_empty()).then(|| tables.contains(table)))
        }, after.saturating_add(1)).await?;
        let head = &*head;
        let listed = every_table.iter().chain(tables).filter(|table| table.schema != time_map::SCHEMA);
        let (erases, unnamed) = erases_within(head, listed, scope, starts_empty, after, upper, shows)?;
        for (at, erased) in erases {
            if change_step::is_past(unnamed, at) { break; }
            if self.erase_ends(head, scope, starts_empty, at, erased).await? { return Ok(Some(at)); }
        }
        Ok(unnamed)
    }

    /// Whether the erase at `at` took a row that the reader may hold and that the page does not show as erased.
    async fn erase_ends(&self, head: &CapturedHead, scope: &ScopeFilter, starts_empty: bool, at: u64, erased: ErasedRows) -> Result<bool> {
        let database_id = head.cut().basis.database_id();
        let mut named = None;
        for (table, shown, line) in erased {
            let visibility = crate::scope_filter::scope_column_at_cut(head, &table, Basis::new(database_id, at));
            let reader = erase_reader(scope, visibility.is_some());
            let remains = match (reader, scope) {
                // No batch here recorded the labels of another database's erase.
                (Reader::Labels, ScopeFilter::Scoped { labels }) if line == EraseLine::Own => {
                    self.recorded_labels(&mut named, head, labels, at).await?
                }
                _ => Remains::Unknown,
            };
            let (reads, may_read) = read_erased(reader, remains);
            if erase_notice(ErasedRow { reads: shown, may_read: reads || may_read, starts_empty, named: shown }) == EraseNotice::End {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What the batch at `at` recorded of the labels that its erase took. `named` keeps the answer for the other rows of the
    /// erase, so the batch is read once.
    async fn recorded_labels(
        &self, named: &mut Option<Option<bool>>, head: &CapturedHead, labels: &ScopeGrant, at: u64,
    ) -> Result<Remains> {
        let names = match *named {
            Some(names) => names,
            None => *named.insert(self.storage.batch_names(head, self.memory, labels, at).await?),
        };
        Ok(names.map_or(Remains::Unknown, Remains::Recorded))
    }

    /// The erase that ends the page of `request`, where the page's own batches do not report it.
    async fn page_erase(
        &self, request: &Changes, scope: &ScopeFilter, applied: &[AppliedBatch], starts_empty: bool, after: u64, upper: u64,
    ) -> Result<Option<u64>> {
        self.erase_end(&request.tables, scope, starts_empty, after, upper, |at, table, iid| {
            applied.iter().filter(|batch| batch.cut.basis.position() == at).flat_map(|batch| &batch.writes)
                .any(|write| change_step::reports_erase(
                    write.table == *table, u128::from_be_bytes(write.event.iid.0), u128::from_be_bytes(iid.0),
                    matches!(write.event.operation, StoredOperation::Erase),
                ))
        }).await
    }

    /// The drop that ends the page of `request`.
    fn page_drop(
        &self, request: &Changes, scope: &ScopeFilter, applied: &[AppliedBatch], starts_empty: bool, after: u64, upper: u64,
    ) -> Option<(u64, TableRef)> {
        let database_id = self.head.cut().basis.database_id();
        self.drop_end(&request.tables, after, upper, |table, at| {
            // A reader who sees no row of the table is not told of its drop.
            let governed = crate::scope_filter::scope_column_at_cut(self.head, table, Basis::new(database_id, at)).is_some();
            // One that starts empty holds only what this page gives it before the drop.
            match change_step::told_of_drop(scope.for_table(governed) == RowAccess::All, starts_empty) {
                DropNotice::Hidden => false,
                DropNotice::Tell => true,
                DropNotice::CheckEarlierPuts => applied.iter()
                    .filter(|batch| change_step::before_drop(batch.cut.basis.position(), at))
                    .flat_map(|batch| &batch.writes)
                    .any(|write| change_step::put_for_table(write.table == *table, matches!(write.event.operation, StoredOperation::Put(_)))),
            }
        })
    }
}

/// The rows that an erase of a position took, each with its table, whether the page shows its erase, and the line of that erase.
type ErasedRows = BTreeSet<(TableRef, bool, EraseLine)>;

/// The erases of `(after, upper]` in `tables` by position, and the first one whose rows no record names yet and that ends the
/// feed of a reader of `scope`.
fn erases_within<'t>(
    head: &CapturedHead, tables: impl Iterator<Item = &'t TableRef>, scope: &ScopeFilter, starts_empty: bool,
    after: u64, upper: u64, shows: impl Fn(u64, &TableRef, Iid) -> bool,
) -> Result<(BTreeMap<u64, ErasedRows>, Option<u64>)> {
    let order = &head.fold().meta;
    let database_id = head.cut().basis.database_id();
    let mut erases = BTreeMap::<u64, ErasedRows>::new();
    let mut unnamed: Option<u64> = None;
    for table in tables {
        let erasures = RangeErasures::new(head, order, table, after.saturating_add(1))?;
        for (iid, at, line) in erasures.boundaries(Iid::MIN..=Iid::MAX) {
            if within(at, after, upper, false) { erases.entry(at).or_default().insert((table.clone(), shows(at, table, iid), line)); }
        }
        // No change of the page can say which rows such an erase hides, because no record names them yet.
        for at in erasures.closings(|at| within(at, after, upper, false)) {
            let visibility = crate::scope_filter::scope_column_at_cut(head, table, Basis::new(database_id, at));
            let (reads, may_read) = reads_erased_sample(scope, visibility);
            if erase_notice(ErasedRow { reads, may_read, starts_empty, named: false }) == EraseNotice::End {
                unnamed = Some(change_step::earliest(unnamed, at));
            }
        }
    }
    Ok((erases, unnamed))
}

/// The bytes one change group may prefetch for its before images.
pub const CHANGE_IMAGE_READ_BYTES: u64 = 8 << 20;

/// The versions of a newest-first `history` that the table held at `at` can be made of. The rows of a dropped table still
/// stand in the history of its name, and a change of the table defined again replaces none of them.
pub fn table_images<'e>(head: &CapturedHead, table: &TableRef, at: Basis, history: &'e [StoredEvent]) -> impl Iterator<Item = &'e StoredEvent> + use<'e> {
    let generation = generation_at(head, table, at.position());
    history.iter().take_while(move |event| of_generation(event, generation))
}

pub async fn change_page(source: ChangeSource<'_>, request: &Changes, scope: &ScopeFilter) -> Result<ChangePage> {
    let database_id = source.head.cut().basis.database_id();
    let position = |basis: Basis| require_database(database_id, basis).map(|()| basis.position());
    request.require_limit()?;
    let cursor = request.after.map(position).transpose()?;
    let after = change_step::starts_after(cursor, source.floor);
    if expired_by_version(after, source.floor) {
        return Err(cursor_expired());
    }
    let until = request.until.map(position).transpose()?;
    let head = source.through();
    let through = page_through(after, until, head)?;
    let bound = FeedHistory::from_head(source.head).bound(after, through)?;
    let upper = bound.through;
    let descending = request.order == ChangeOrder::Descending;
    let interval = FeedHistory::interval(after, until, head, upper, descending, &bound)?;
    let applied = source.batches(&request.tables, after, upper).await?;
    let starts_empty = change_step::starts_empty(cursor);
    let ends = source.page_erase(request, scope, &applied, starts_empty, after, upper).await?;
    if change_step::has_ended(descending, ends) { return Err(cursor_expired()); }
    // A descending page lists what was written and keeps no copy, and a drop takes no group from it.
    let dropped = if descending { None } else { source.page_drop(request, scope, &applied, starts_empty, after, upper) };
    let stop = first_stop(ends, dropped.as_ref().map(|(at, _)| *at));
    let (mut page, next) = page_groups(&source, request, scope, &applied, stop).await?;
    let more = page_goes_on(page_end(stop, next.is_some(), page.is_empty()), dropped.as_ref())?;
    let last = page.last().map(|group| group.cut.basis.position());
    let coverage = interval.page(change_step::resumes_at(descending, next, last, more));
    source.show_backfills(&mut page, change_step::images_through(descending, upper, coverage.through())).await?;
    Ok(ChangePage {
        restored: bound.restored,
        groups: page,

        through: Basis::new(database_id, coverage.through()),
        coverage,
    })
}

/// The last position that a page of `(after, until]` can reach at the applied `head`.
fn page_through(after: u64, until: Option<u64>, head: u64) -> Result<u64> {
    match page_bound(after, until, head) {
        PageBound::Inverted => Err(Anomaly::from_code(crate::errors::CHANGE_RANGE, "The change interval is inverted")),
        PageBound::Ahead => Err(Anomaly::from_code(crate::errors::CHANGE_BASIS_AHEAD, "The requested basis has not applied")),
        PageBound::Through(at) => Ok(at),
    }
}

/// Whether more follows the page, or the refusal that stands for it.
fn page_goes_on(end: PageEnd, dropped: Option<&(u64, TableRef)>) -> Result<bool> {
    match end {
        PageEnd::Answers { more } => Ok(more),
        PageEnd::Expired => Err(cursor_expired()),
        PageEnd::Dropped => Err(dropped.map_or_else(cursor_expired, |(at, table)| table_dropped(Some(table), *at))),
    }
}

impl ChangeOrder {
    fn in_order(self, applied: &[AppliedBatch]) -> Box<dyn Iterator<Item = &AppliedBatch> + Send + '_> {
        match self {
            ChangeOrder::Descending => Box::new(applied.iter().rev()),
            ChangeOrder::Ascending => Box::new(applied.iter()),
        }
    }
}

fn exposed_writes<'a>(source: &ChangeSource<'_>, scope: &ScopeFilter, batch: &'a AppliedBatch) -> Vec<&'a BatchWrite> {
    batch.writes.iter()
        .filter(|write| source.exposes_table(scope, &write.table, batch.cut.system_time, Some(batch.cut.basis.position())))
        .collect()
}

/// The groups of the page in the order of `request`, and the position of the first group that found no room.
async fn page_groups(
    source: &ChangeSource<'_>, request: &Changes, scope: &ScopeFilter, applied: &[AppliedBatch], stop: Option<FeedStop>,
) -> Result<(Vec<ChangeGroup>, Option<u64>)> {
    let mut page = Vec::new();
    let mut next = None;
    for batch in request.order.in_order(applied) {
        if !before_stop(stop, batch.cut.basis.position()) { break; }
        let writes = exposed_writes(source, scope, batch);
        match group_step(writes.len(), *scope == ScopeFilter::Unrestricted, page.len(), request.limit) {
            GroupStep::Omit => continue,
            GroupStep::Resume => {
                next = Some(batch.cut.basis.position());
                break;
            }
            GroupStep::Emit => {}
        }
        let before = source.storage.standing_rows(
            source.head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)), CHANGE_IMAGE_READ_BYTES, scope,
        ).await?;
        page.push(ChangeGroup { cut: batch.cut, rows: group_rows(source.head, batch.cut, &writes, &before, scope, request.images)? });
    }
    Ok((page, next))
}

/// The change rows of the `writes` of one batch at `cut`, against the rows that stood `before` it.
fn group_rows(
    head: &CapturedHead, cut: Cut, writes: &[&BatchWrite], before: &StandingRows, scope: &ScopeFilter, images: ChangeImages,
) -> Result<Vec<ChangeRow>> {
    let mut rows = Vec::new();
    let order = BatchOrder::of(writes.iter().copied());
    for write in writes {
        let previous = before.of(&write.table, write.event.iid)?;
        // The declaration of this commit judges the images that it replaces too, and it admitted the write.
        let previous: Vec<_> = table_images(head, &write.table, cut.basis, previous).cloned().collect();
        let mut written = write.event.clone();
        crate::scope_filter::project_event_at_cut(head, &write.table, cut.basis, &mut written, scope);
        append_change_rows(&mut rows, &write.table, &write.id, &written, order.after(write), &previous, images)?;
    }
    Ok(rows)
}

#[cfg(test)]
#[test]
fn only_a_fresh_open_omits_the_close() {
    assert!(!closes(false, true));
    assert!(closes(true, true));
    assert!(closes(false, false));
    assert!(closes(true, false));
}
