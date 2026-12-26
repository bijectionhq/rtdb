#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_step;
use image_step::{DropQuery, Image};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
use page_step::ScopedErase;

use rtdb_database::retained_batches::{AppliedBatch, FeedHistory};
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_database::read_capture::CapturedHead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_database::visibility::{admit_scoped, event_visible, project_event_at_cut, visibility_at_cut};
use rtdb_database::read_files::{DatabaseFiles, ScopedCut};
use rtdb_value::labels::ReaderScope;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::MemoryBudget,
    rtdb_database::read_selector::ReadSelector,
};

use crate::AdmittedQuery;
use rtdb_database::feeds::{BatchOrder, CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, PageEnd, append_change_rows, cursor_expired, first_stop, page_end, table_dropped, table_images};

#[derive(Clone)]
pub struct ServingScope {
    pub labels: LabelScope,
    pub receipt_namespace: [u8; 32],
    pub hold: Option<[u8; 16]>,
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
        let query = AdmittedQuery { read, cut, claim: None, reader_scope: ReaderScope::scoped(self.labels.clone()) };
        Ok((query, raw))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image. A page ends with the expired answer where an
    /// erase removed a row the scope may read, or where a table with labels was dropped, and passes every other erase. A cursor from before a restore names either a
    /// batch that the restore kept, or one that it undid, and is then refused (`rtdb_typed::changes::scoped_number`).
    pub async fn changes(&self, source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
        request.require_limit()?;
        let (head, storage, memory) = (source.head, source.storage, source.memory);
        let projected_head = storage.projected(head, memory, &self.labels, head.cut()).await?;
        let position = |basis: Basis| {
            if basis.database_id() != projected_head.database_id() {
                return Err(Anomaly::from_code(rtdb_database::errors::FOREIGN_BASIS, "The basis belongs to another read scope"));
            }
            Ok(basis.position())
        };
        let after = request.after.map(position).transpose()?.unwrap_or(0);
        let until = request.until.map(position).transpose()?;
        if until.is_some_and(|until| until < after) {
            return Err(Anomaly::from_code(rtdb_database::errors::CHANGE_RANGE, "The change interval is inverted"));
        }
        let upper = until.unwrap_or(u64::MAX).min(projected_head.position());
        let history = FeedHistory::from_head(head);
        if after > projected_head.position() {
            return Err(Anomaly::from_code(rtdb_database::errors::CHANGE_BASIS_AHEAD, "The requested basis has not applied"));
        }
        let raw_after = match request.after {
            Some(basis) => match storage.scoped_cut(head, memory, &self.labels, basis).await? {
                ScopedCut::At(cut) if cut.basis.position() < source.floor => return Err(cursor_expired()),
                ScopedCut::At(cut) => cut.basis,
                ScopedCut::Undone(cut) => {
                    history.check_resume(cut.basis.position())?;
                    return Err(cursor_expired());
                }
            },
            None => Basis::new(projected_head.database_id(), source.floor),
        };
        let raw_head = head.cut().basis;
        let bound = history.bound(raw_after.position(), raw_head.position())?;
        // Every number above a restore's record is at least the record's position, and every number below it is less.
        let upper = match (bound.restored, bound.stop) {
            // The interval ends in what the restore undid: the page carries the marker and stays at the cap.
            (Some(mark), _) if upper < mark.at => after,
            (_, Some(stop)) => {
                let cap = Cut { basis: Basis::new(raw_head.database_id(), stop.position), system_time: stop.cap };
                upper.min(storage.projected(head, memory, &self.labels, cap).await?.position())
            }
            _ => upper,
        };
        let descending = request.order == ChangeOrder::Descending;
        let interval = FeedHistory::interval(after, until, projected_head.position(), upper, descending, &bound)?;
        let scope = ReaderScope::scoped(self.labels.clone());
        let applied = source.batches(&request.tables, raw_after.position(), bound.through).await?;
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
        let mut groups = Vec::new();
        let mut full = false;
        let ordered: Box<dyn Iterator<Item = _> + Send> = if descending {
            Box::new(applied.iter().rev())
        } else {
            Box::new(applied.iter())
        };
        for batch in ordered {
            if stop.is_some_and(|stop| batch.cut.basis.position() >= stop.at) { break; }
            let projected = storage.projected(head, memory, &self.labels, batch.cut).await?;
            if !page_step::in_page(batch.cut.basis.position(), source.floor, projected.position(), after, upper) { continue; }
            let writes = &batch.writes;
            let before = storage.standing_rows(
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
                let mut visible_before: Vec<_> = table_images(head, &write.table, batch.cut.basis, before).cloned().collect();
                let mut has_readable_predecessor = false;
                for event in &mut visible_before {
                    if visible(event) {
                        has_readable_predecessor = true;
                    } else {
                        event.operation = StoredOperation::DELETE;
                        event.admission = None;
                    }
                }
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
            if rows.is_empty() { continue; }
            if groups.len() == request.limit {
                full = true;
                break;
            }
            groups.push(ChangeGroup { cut: Cut { basis: projected, system_time: batch.cut.system_time }, rows });
        }
        let more = match page_end(stop, full, groups.is_empty()) {
            PageEnd::Answers { more } => more,
            PageEnd::Expired => return Err(cursor_expired()),
            // Only a reader who named the table learns which one it was.
            PageEnd::Dropped => return Err(dropped.as_ref().map_or_else(cursor_expired, |(_, number, table)| table_dropped(request.tables.get(table), *number))),
        };
        let coverage = interval.page(groups.last().filter(|_| more).map(|group| {
            let last = group.cut.basis.position();
            page_step::resume_at(last, descending)
        }));
        if source.images_typed_rows(&groups) {
            // The cut that a read of this scope at the page's end takes.
            let reached = Basis::new(projected_head.database_id(), if descending { upper } else { coverage.through() });
            let (ScopedCut::At(cut) | ScopedCut::Undone(cut)) = storage.scoped_cut(head, memory, &self.labels, reached).await?;
            source.show_backfills(&mut groups, cut.basis.position()).await?;
        }
        Ok(ChangePage {
            restored: bound.restored,
            groups,

            through: Basis::new(projected_head.database_id(), coverage.through()),
            coverage,
        })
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
    ) -> Result<Option<(u64, u64, TableRef)>> {
        let (head, database) = (source.head, source.head.cut().basis.database_id());
        let may_hold = |table: &TableRef, at: u64| {
            let labelled = visibility_at_cut(head, table, Basis::new(database, at)).is_some();
            match image_step::drop_query(labelled, starts_empty) {
                DropQuery::Ignore => false,
                DropQuery::CheckBatch => true,
                DropQuery::FindWrite => applied.iter().filter(|batch| batch.cut.basis.position() < at)
                    .any(|batch| batch.writes.iter().any(|write| {
                        write.table == *table && event_visible(head, table, batch.cut.basis, &write.event, &self.labels)
                    })),
            }
        };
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
}
