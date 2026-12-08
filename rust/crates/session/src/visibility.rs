use rtdb_cell::database_handle::retained_batches::FeedHistory;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_cell::database_handle::read_capture::{CapturedHead, admit_cut};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::scoped_hold::ScopedHold;
use rtdb_cell::database_handle::visibility::{check_hold, event_visible, open_hold};
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_query_scan::ReaderScope;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::MemoryBudget,
    rtdb_fold_persisted::read::AdmittedRead,
    rtdb_cell::database_handle::read_selector::{ReadPoint, ReadSelector},
};

use crate::{AdmittedQuery, feeds::{CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, append_change_rows}};

pub const ROW_VISIBILITY: &str = "row-visibility";

#[derive(Clone)]
pub struct ServingScope {
    pub labels: LabelScope,
    pub receipt_namespace: [u8; 32],
    pub hold: Option<[u8; 16]>,
}

impl ServingScope {
    pub async fn open_hold(
        &self, head: &CapturedHead, storage: &DatabaseFiles, id: [u8; 16], now: impl FnOnce() -> Timestamp,
    ) -> Result<ScopedHold> {
        open_hold(head, storage, &self.labels, self.receipt_namespace, id, now).await
    }

    /// A label-filtered read admitted at the raw cut that `at`, in projected coordinates, selects (Pass J §3.2: the
    /// projected position is translated to a raw point before admission). Returns the admitted query, whose cut is
    /// projected and whose statements each open the tables they scan, and the raw basis it reads.
    pub async fn query(
        &self, head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, at: ReadSelector, now: Timestamp,
    ) -> Result<(AdmittedQuery, Basis)> {
        let raw = match at.point {
            ReadPoint::Head | ReadPoint::Linearizable => {
                if let Some(projected) = at.floor {
                    storage.source_cut(head, memory, &self.labels, projected).await?;
                }
                head.cut()
            }
            ReadPoint::Exact(projected) => {
                if let Some(floor) = at.floor {
                    storage.source_cut(head, memory, &self.labels, floor).await?;
                    if floor > projected {
                        return Err(rtdb_fold_persisted::persisted::basis_ahead());
                    }
                }
                storage.source_cut(head, memory, &self.labels, projected).await?
            }
            ReadPoint::AsOf(_) => {
                if let Some(floor) = at.floor {
                    storage.source_cut(head, memory, &self.labels, floor).await?;
                }
                rtdb_cell::database_handle::read_capture::resolve(head, storage, at.with_floor(None)).await?
            }
        };
        let basis = storage.projected(head, memory, &self.labels, raw).await?;
        if let Some(id) = self.hold {
            check_hold(head, storage, &self.labels, self.receipt_namespace, id, now, raw, basis).await?;
        }
        let query = AdmittedQuery {
            read: AdmittedRead::Cut(admit_cut(head, raw)?),
            cut: Cut { basis, system_time: raw.system_time },
            claim: None,
            reader_scope: ReaderScope::scoped(self.labels.clone()),
            key_generation: None,
        };
        Ok((query, raw.basis))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image.
    pub async fn changes(&self, source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
        request.require_limit()?;
        let (head, storage, memory) = (source.head, source.storage, source.memory);
        let projected_head = storage.projected(head, memory, &self.labels, head.cut()).await?;
        let position = |basis: Basis| {
            if basis.database_id() != projected_head.database_id() {
                return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another read scope"));
            }
            Ok(basis.position())
        };
        let after = request.after.map(position).transpose()?.unwrap_or(0);
        let until = request.until.map(position).transpose()?;
        if until.is_some_and(|until| until < after) {
            return Err(Anomaly::incorrect("rtdb/change-range", "The change interval is inverted"));
        }
        let upper = until.unwrap_or(u64::MAX).min(projected_head.position());
        let history = FeedHistory::from_head(head);
        let raw_after = match request.after {
            Some(basis) if after > projected_head.position() => Basis::new(basis.database_id(), head.cut().basis.position()),
            Some(basis) => {
                // The scope sees no batch a restore undid, so the last raw position of a cursor at a cap can lie inside
                // the undone interval: the cursor stands at the cap, where it gets the marker.
                let last = storage.source_cut(head, memory, &self.labels, basis).await?.basis;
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
        let applied = source.batches(&request.tables, raw_after.position(), bound.through).await?;
        let mut groups = Vec::new();
        let mut more = false;
        let ordered: Box<dyn Iterator<Item = _> + Send> = if descending {
            Box::new(applied.iter().rev())
        } else {
            Box::new(applied.iter())
        };
        for batch in ordered {
            let projected = storage.projected(head, memory, &self.labels, batch.cut).await?;
            if batch.cut.basis.position() <= source.floor || projected.position() <= after || projected.position() > upper { continue; }
            let writes = &batch.writes;
            let before = storage.point_histories(
                head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
                CHANGE_IMAGE_READ_BYTES,
            ).await?;
            let mut rows = Vec::new();
            for write in writes {
                let visible = |event: &StoredEvent| {
                    event_visible(head, &write.table, batch.cut.system_time, event, &self.labels)
                };
                let visible_before = before.point(&write.table, write.event.iid)?.iter()
                    .filter(|event| visible(event)).cloned().collect::<Vec<_>>();
                let written = if visible(&write.event) || is_erasure(&write.event) {
                    write.event.clone()
                } else {
                    StoredEvent { operation: StoredOperation::Delete, ..write.event.clone() }
                };
                if matches!(written.operation, StoredOperation::Delete) && visible_before.is_empty() { continue; }
                if is_erasure(&written) && visible_before.is_empty() { continue; }
                append_change_rows(&mut rows, &write.table, &write.id, &written, &visible_before, request.images)?;
            }
            if rows.is_empty() { continue; }
            if groups.len() == request.limit {
                more = true;
                break;
            }
            groups.push(ChangeGroup { cut: Cut { basis: projected, system_time: batch.cut.system_time }, rows });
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
