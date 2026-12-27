#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_step;
use image_step::{DropQuery, Image};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
use page_step::ScopedErase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visibility_w35_step;
use visibility_w35_step::{Asked, PageCap};

use rtdb_database::retained_batches::{AppliedBatch, FeedHistory};
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_database::read_capture::CapturedHead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_database::scope_filter::{admit_scoped, event_visible, project_event_at_cut, scope_column_at_cut};
use rtdb_database::read_files::{DatabaseFiles, ScopedCut};
use rtdb_domain::scope::ScopeFilter;
use {rtdb_domain::scope::ScopeGrant, rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_attachment::read_selector::ReadSelector;

use crate::AdmittedQuery;
use rtdb_database::feeds::{BatchOrder, CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeRow, ChangeSource, Changes, FeedStop, PageEnd, append_change_rows, cursor_expired, first_stop, page_end, table_dropped, table_images};

#[derive(Clone)]
pub struct ServingScope {
    pub labels: ScopeGrant,
    pub receipt_namespace: [u8; 32],
    pub hold: Option<[u8; 16]>,
}

/// A drop that ends a scoped feed: its position in the database, its number for the scope and its table.
type ScopedDrop = (u64, u64, TableRef);

/// What a page may show: the interval in the reader's coordinates, and the batches of the database that can hold it.
struct PageBound {
    after: u64,
    upper: u64,
    descending: bool,
    raw_after: Basis,
    through: u64,
}

fn in_page_order(applied: &[AppliedBatch], descending: bool) -> Box<dyn Iterator<Item = &AppliedBatch> + Send + '_> {
    if descending { Box::new(applied.iter().rev()) } else { Box::new(applied.iter()) }
}

/// Whether the feed ends at the batch or before it.
fn is_past(stop: Option<FeedStop>, batch: &AppliedBatch) -> bool {
    visibility_w35_step::past_stop(stop.map(|stop| stop.at), batch.cut.basis.position())
}

/// The images before a write as the reader saw them, and whether it saw one. An image outside the scope reads as deleted.
fn readable_images<'e>(
    images: impl Iterator<Item = &'e StoredEvent>, visible: impl Fn(&StoredEvent) -> bool,
) -> (Vec<StoredEvent>, bool) {
    let mut visible_before: Vec<_> = images.cloned().collect();
    let mut has_readable_predecessor = false;
    for event in &mut visible_before {
        if visible(event) {
            has_readable_predecessor = true;
        } else {
            event.operation = StoredOperation::DELETE;
            event.admission = None;
        }
    }
    (visible_before, has_readable_predecessor)
}

/// Whether more groups follow the page, or the refusal that it ends with.
fn has_more(end: PageEnd, dropped: Option<ScopedDrop>, request: &Changes) -> Result<bool> {
    match end {
        PageEnd::Answers { more } => Ok(more),
        PageEnd::Expired => Err(cursor_expired()),
        // Only a reader who named the table learns which one it was.
        PageEnd::Dropped => Err(dropped.map_or_else(cursor_expired, |(_, number, table)| table_dropped(request.tables.get(&table), number))),
    }
}

impl ServingScope {
    /// A label-filtered read the cell admits at the raw cut that `at`, in projected coordinates, selects. Returns the
    /// admitted query, whose cut is projected and whose statements each open the tables they scan, and the raw basis
    /// it reads.
    pub async fn query(
        &self, head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, at: ReadSelector, now: Timestamp,
    ) -> Result<(AdmittedQuery, Basis)> {
        let (read, cut, raw) =
            admit_scoped(head, storage, memory, &self.labels, self.receipt_namespace, self.hold, at, now).await?;
        let query = AdmittedQuery { read, cut, claim: None, reader_scope: ScopeFilter::scoped(self.labels.clone()) };
        Ok((query, raw))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image. A page ends with the expired answer where an
    /// erase removed a row the scope may read, or where a table with labels was dropped, and passes every other erase. A cursor from before a restore names either a
    /// batch that the restore kept, or one that it undid, and is then refused (`rtdb_typed::changes::scoped_number`).
    pub async fn changes(&self, source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
        let (projected_head, after, until) = self.asked_interval(&source, request).await?;
        let raw_after = self.raw_start(&source, request.after, projected_head.database_id()).await?;
        let (raw_from, projected_end) = (raw_after.position(), projected_head.position());
        let bound = FeedHistory::from_head(source.head).bound(raw_from, source.head.cut().basis.position())?;
        let next_restore = bound.stop.map(|stop| (stop.position, stop.cap));
        let upper = visibility_w35_step::capped_at(until, projected_end);
        let upper = self.page_upper(&source, after, upper, bound.restored.map(|mark| mark.at), next_restore).await?;
        let descending = request.order == ChangeOrder::Descending;
        let interval = FeedHistory::interval(after, until, projected_end, upper, descending, &bound)?;
        let applied = source.batches(&request.tables, raw_from, bound.through).await?;
        let page = PageBound { after, upper, descending, raw_after, through: bound.through };
        let (stop, dropped) = self.stops(&source, request, &applied, &page).await?;
        let (mut groups, full) = self.groups(&source, request, &applied, &page, stop).await?;
        let more = has_more(page_end(stop, full, groups.is_empty()), dropped, request)?;
        let coverage = interval.page(groups.last().filter(|_| more).map(|group| {
            let last = group.cut.basis.position();
            page_step::resume_at(last, descending)
        }));
        let through = coverage.through();
        let reached = Basis::new(projected_head.database_id(), visibility_w35_step::newest_shown(descending, upper, through));
        self.show_backfills(&source, &mut groups, reached).await?;
        Ok(ChangePage { restored: bound.restored, groups, through: Basis::new(projected_head.database_id(), through), coverage })
    }

    /// Where an erase or a drop first ends the feed of the scope, and the drop that the page reaches.
    #[allow(clippy::needless_borrow, reason = "`session-state.json` holds the text of these calls.")]
    async fn stops(
        &self, source: &ChangeSource<'_>, request: &Changes, applied: &[AppliedBatch], bound: &PageBound,
    ) -> Result<(Option<FeedStop>, Option<ScopedDrop>)> {
        let PageBound { after, upper, descending, raw_after, .. } = *bound;
        let scope = ScopeFilter::scoped(self.labels.clone());
        // The scope's own labels tell whether it may hold an erased row, and no image is left to show it by.
        let ends = source.erase_end(&request.tables, &scope, after == 0, raw_after.position(), bound.through, |_, _, _| false).await?;
        let ends = match ends {
            Some(end) => match page_step::erase_at(end, self.number_at(&source, end).await?, upper, descending) {
                ScopedErase::Beyond => None,
                ScopedErase::Stop(raw) => Some(raw),
                ScopedErase::Expired => return Err(cursor_expired()),
            },
            None => None,
        };
        // A descending page lists what was written and keeps no copy, and a drop takes no group from it.
        let dropped = if descending { None } else {
            self.drop_end(&source, request, &applied, after == 0, raw_after.position(), bound.through).await?.filter(|(_, number, _)| *number <= upper)
        };
        let stop = first_stop(ends, dropped.as_ref().map(|(at, _, _)| *at));
        Ok((stop, dropped))
    }

    /// The head as the scope counts it, and the interval that the request asks of it.
    async fn asked_interval(&self, source: &ChangeSource<'_>, request: &Changes) -> Result<(Basis, u64, Option<u64>)> {
        request.require_limit()?;
        let head = source.storage.projected(source.head, source.memory, &self.labels, source.head.cut()).await?;
        let position = |basis: Basis| {
            if basis.database_id() != head.database_id() {
                return Err(Anomaly::from_code(rtdb_database::errors::FOREIGN_BASIS, "The basis belongs to another read scope"));
            }
            Ok(basis.position())
        };
        let after = request.after.map(position).transpose()?;
        let until = request.until.map(position).transpose()?;
        match visibility_w35_step::asked(after, until, head.position()) {
            Asked::Inverted => Err(Anomaly::from_code(rtdb_database::errors::CHANGE_RANGE, "The change interval is inverted")),
            Asked::Ahead => Err(Anomaly::from_code(rtdb_database::errors::CHANGE_BASIS_AHEAD, "The requested basis has not applied")),
            Asked::After(after) => Ok((head, after, until)),
        }
    }

    /// The cut of the database that the cursor names. A request without a cursor starts at the floor of the source.
    async fn raw_start(&self, source: &ChangeSource<'_>, after: Option<Basis>, database: [u8; 16]) -> Result<Basis> {
        let Some(basis) = after else { return Ok(Basis::new(database, source.floor)); };
        match source.storage.scoped_cut(source.head, source.memory, &self.labels, basis).await? {
            ScopedCut::At(cut) if cut.basis.position() < source.floor => Err(cursor_expired()),
            ScopedCut::At(cut) => Ok(cut.basis),
            ScopedCut::Undone(cut) => {
                FeedHistory::from_head(source.head).check_resume(cut.basis.position())?;
                Err(cursor_expired())
            }
        }
    }

    /// Where the page ends in the reader's coordinates. A page whose interval ends in what a restore undid carries the marker
    /// and stays where it started, and any other one stays at the cap of the next restore.
    async fn page_upper(
        &self, source: &ChangeSource<'_>, after: u64, upper: u64, restored: Option<u64>, next_restore: Option<(u64, Timestamp)>,
    ) -> Result<u64> {
        match visibility_w35_step::page_cap(upper, restored, next_restore) {
            PageCap::Held => Ok(after),
            PageCap::Stopped((position, system_time)) => {
                let cap = Cut { basis: Basis::new(source.head.cut().basis.database_id(), position), system_time };
                let cap = source.storage.projected(source.head, source.memory, &self.labels, cap).await?;
                Ok(visibility_w35_step::capped_at(Some(cap.position()), upper))
            }
            PageCap::Open => Ok(upper),
        }
    }

    /// The groups of the page in its order, and whether another one has no place in it.
    async fn groups(
        &self, source: &ChangeSource<'_>, request: &Changes, applied: &[AppliedBatch], page: &PageBound, stop: Option<FeedStop>,
    ) -> Result<(Vec<ChangeGroup>, bool)> {
        let (head, storage, memory) = (source.head, source.storage, source.memory);
        let PageBound { after, upper, descending, .. } = *page;
        let mut groups = Vec::new();
        for batch in in_page_order(applied, descending) {
            if is_past(stop, batch) { break; }
            let projected = storage.projected(head, memory, &self.labels, batch.cut).await?;
            if !page_step::in_page(batch.cut.basis.position(), source.floor, projected.position(), after, upper) { continue; }
            let rows = self.batch_rows(source, request, batch).await?;
            if rows.is_empty() { continue; }
            if visibility_w35_step::is_full(groups.len(), request.limit) { return Ok((groups, true)); }
            groups.push(ChangeGroup { cut: Cut { basis: projected, system_time: batch.cut.system_time }, rows });
        }
        Ok((groups, false))
    }

    /// The changes of one batch that the scope can see.
    async fn batch_rows(&self, source: &ChangeSource<'_>, request: &Changes, batch: &AppliedBatch) -> Result<Vec<ChangeRow>> {
        let head = source.head;
        let scope = ScopeFilter::scoped(self.labels.clone());
        let writes = &batch.writes;
        let before = source.storage.standing_rows(
            head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
            CHANGE_IMAGE_READ_BYTES, &scope,
        ).await?;
        let mut rows = Vec::new();
        let order = BatchOrder::of(writes);
        for write in writes {
            let visible = |event: &StoredEvent| {
                event_visible(head, &write.table, batch.cut.basis, event, &self.labels)
            };
            let before = before.of(&write.table, write.event.iid)?;
            let (visible_before, has_readable_predecessor) =
                readable_images(table_images(head, &write.table, batch.cut.basis, before), visible);
            let mut written = write.event.clone();
            project_event_at_cut(head, &write.table, batch.cut.basis, &mut written, &scope);
            match image_step::image(&written.operation, visible(&written), has_readable_predecessor) {
                Image::Omit => continue,
                Image::Mask => {
                    written.operation = StoredOperation::DELETE;
                    written.admission = None;
                }
                Image::Keep => {}
            }
            append_change_rows(&mut rows, &write.table, &write.id, &written, order.after(write), &visible_before, request.images)?;
        }
        Ok(rows)
    }

    /// Shows the images of the page as a read of this scope at `reached` shows them.
    async fn show_backfills(&self, source: &ChangeSource<'_>, groups: &mut [ChangeGroup], reached: Basis) -> Result<()> {
        if !source.images_typed_rows(groups) { return Ok(()); }
        let (ScopedCut::At(cut) | ScopedCut::Undone(cut)) =
            source.storage.scoped_cut(source.head, source.memory, &self.labels, reached).await?;
        source.show_backfills(groups, cut.basis.position()).await
    }

    /// The number of the cut at `position`.
    async fn number_at(&self, source: &ChangeSource<'_>, position: u64) -> Result<u64> {
        let basis = Basis::new(source.head.cut().basis.database_id(), position);
        let cut = Cut { basis, system_time: source.storage.batch_time(source.head, position).await? };
        Ok(source.storage.projected(source.head, source.memory, &self.labels, cut).await?.position())
    }

    /// The first drop in `(after, upper]` that ends this scope's feed, its number and its table. A drop of a table with labels
    /// names the unknown label, so it has a number of its own. One whose record names none, of an earlier build, shares the
    /// number of the cut before it. The scope passes it, because no cursor of the scope lies between the two.
    async fn drop_end(
        &self, source: &ChangeSource<'_>, request: &Changes, applied: &[AppliedBatch], starts_empty: bool, after: u64, upper: u64,
    ) -> Result<Option<ScopedDrop>> {
        let head = source.head;
        let may_hold = |table: &TableRef, at: u64| self.may_hold(head, applied, starts_empty, table, at);
        let mut after = after;
        while let Some((at, table)) = source.drop_end(&request.tables, after, upper, may_hold) {
            let named = source.storage.batch_names(head, source.memory, &self.labels, at).await?;
            if image_step::named_drop(named) {
                return Ok(Some((at, self.number_at(source, at).await?, table)));
            }
            after = at;
        }
        Ok(None)
    }

    /// Whether the reader can hold rows of `table` that a drop at `at` ends.
    fn may_hold(&self, head: &CapturedHead, applied: &[AppliedBatch], starts_empty: bool, table: &TableRef, at: u64) -> bool {
        let database = head.cut().basis.database_id();
        let labelled = scope_column_at_cut(head, table, Basis::new(database, at)).is_some();
        match image_step::drop_query(labelled, starts_empty) {
            DropQuery::Ignore => false,
            DropQuery::CheckBatch => true,
            DropQuery::FindWrite => applied.iter().filter(|batch| batch.cut.basis.position() < at)
                .any(|batch| batch.writes.iter().any(|write| {
                    write.table == *table && event_visible(head, table, batch.cut.basis, &write.event, &self.labels)
                })),
        }
    }
}
