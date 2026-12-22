use rtdb_database::retained_batches::FeedHistory;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_database::read_capture::CapturedHead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_database::visibility::{admit_scoped, event_visible, project_event_at_cut};
use rtdb_database::read_files::DatabaseFiles;
use rtdb_value::labels::ReaderScope;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::MemoryBudget,
    rtdb_database::read_selector::ReadSelector,
};

use crate::AdmittedQuery;
use rtdb_database::feeds::{BatchOrder, CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, append_change_rows, cursor_expired};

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
        let query = AdmittedQuery { read, cut, claim: None, reader_scope: ReaderScope::scoped(self.labels.clone()), key_generation: None };
        Ok((query, raw))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image. A page ends with the expired answer where an
    /// erase removed a row the scope may read, and passes every other erase.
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
        let raw_after = match request.after {
            Some(basis) if after > projected_head.position() => Basis::new(basis.database_id(), head.cut().basis.position()),
            Some(basis) => {
                // The scope sees no batch a restore undid, so the last raw position of a cursor at a cap can lie inside
                // the undone interval: the cursor stands at the cap, where it gets the marker.
                let last = storage.source_cut(head, memory, &self.labels, basis).await?.basis;
                if last.position() < source.floor { return Err(cursor_expired()); }
                let cap = history.restore_cap(last.position());
                Basis::new(last.database_id(), cap.unwrap_or(last.position()))
            }
            _ => Basis::new(projected_head.database_id(), 0),
        };
        let raw_head = head.cut().basis;
        let bound = history.bound(raw_after.position(), raw_head.position())?;
        let upper = match bound.stop {
            Some(stop) => {
                let cap = Cut { basis: Basis::new(raw_head.database_id(), stop.position), system_time: stop.cap };
                upper.min(storage.projected(head, memory, &self.labels, cap).await?.position())
            }
            // The page carries the marker of a restore whose record lies past the head, so it reads no batch: it
            // advances the reader to the cap, never past it into the undone interval.
            None if bound.through < raw_head.position() => match bound.restored {
                Some(mark) => {
                    let cap = Cut { basis: Basis::new(raw_head.database_id(), mark.position), system_time: mark.cap };
                    upper.min(storage.projected(head, memory, &self.labels, cap).await?.position()).max(after)
                }
                None => upper.min(after),
            },
            None => upper,
        };
        let descending = request.order == ChangeOrder::Descending;
        let scope = ReaderScope::scoped(self.labels.clone());
        let applied = source.batches(&request.tables, raw_after.position(), bound.through).await?;
        // The scope's own labels tell whether it may hold an erased row, and no image is left to show it by.
        let ends = source.erase_end(&request.tables, &scope, after == 0, raw_after.position(), bound.through, |_, _, _| false).await?;
        let ends = match ends {
            Some(end) => {
                let cut = Cut { basis: Basis::new(raw_head.database_id(), end), system_time: storage.batch_time(head, end).await? };
                (storage.projected(head, memory, &self.labels, cut).await?.position() <= upper).then_some(end)
            }
            None => None,
        };
        if descending && ends.is_some() { return Err(cursor_expired()); }
        let mut groups = Vec::new();
        let mut more = false;
        let ordered: Box<dyn Iterator<Item = _> + Send> = if descending {
            Box::new(applied.iter().rev())
        } else {
            Box::new(applied.iter())
        };
        for batch in ordered {
            if ends.is_some_and(|end| batch.cut.basis.position() >= end) { break; }
            let projected = storage.projected(head, memory, &self.labels, batch.cut).await?;
            if batch.cut.basis.position() <= source.floor || projected.position() <= after || projected.position() > upper { continue; }
            let writes = &batch.writes;
            let before = storage.point_histories(
                head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
                CHANGE_IMAGE_READ_BYTES, &scope,
            ).await?;
            let mut rows = Vec::new();
            let order = BatchOrder::of(writes);
            for write in writes {
                let visible = |event: &StoredEvent| {
                    event_visible(head, &write.table, batch.cut.basis, event, &self.labels)
                };
                let mut visible_before = before.point(&write.table, write.event.iid)?.to_vec();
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
                if !visible(&written) && !is_erasure(&written) {
                    written.operation = StoredOperation::DELETE;
                    written.admission = None;
                }
                if !matches!(written.operation, StoredOperation::Put(_)) && !has_readable_predecessor { continue; }
                append_change_rows(&mut rows, &write.table, &write.id, &written, order.after(write), &visible_before, request.images)?;
            }
            if rows.is_empty() { continue; }
            if groups.len() == request.limit {
                more = true;
                break;
            }
            groups.push(ChangeGroup { cut: Cut { basis: projected, system_time: batch.cut.system_time }, rows });
        }
        if ends.is_some() && !more {
            // The page delivers what came before the erase, and the read that resumes there meets it first.
            if groups.is_empty() { return Err(cursor_expired()); }
            more = true;
        }
        let through = match (descending, more, groups.last()) {
            (true, true, Some(group)) => group.cut.basis.position().saturating_sub(1),
            (false, true, Some(group)) => group.cut.basis.position(),
            (true, _, _) => after,
            _ => upper.max(after),
        };
        Ok(ChangePage {
            restored: bound.restored,
            groups,

            through: Basis::new(projected_head.database_id(), through),
            complete: !more && until.is_none_or(|until| until <= projected_head.position()),
            key_generation: source.generation,
        })
    }
}

/// A version is visible iff its table declares a label column and the label is in the read scope.
fn is_erasure(event: &StoredEvent) -> bool {
    matches!(event.operation, StoredOperation::Erase | StoredOperation::Redacted)
}
