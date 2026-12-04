use rtdb_cell::retained_batches::FeedHistory;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold::head::HeadState;
use rtdb_cell::read_capture::{CapturedHead, DatabaseRead};
use rtdb_types::applied_cut::Cut;
use rtdb_types::scoped_hold::ScopedHold;
use rtdb_cell::visibility::{check_hold, event_visible, label_columns, open_hold, require_custody};
use rtdb_cell::read_files::DatabaseFiles;
use rtdb_query::LabelFilter;
use rtdb_tx::transact::ScopedTransact;
use rtdb_types::{Anomaly, MemoryBudget, Result, TableRef, Timestamp, rtdb_v1::{At, Basis, LabelScope}};

use crate::{CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, append_change_rows, cut::{self, QuerySource}};

pub const ROW_VISIBILITY: &str = "row-visibility";

/// The scope a read was opened under and the label column of each table it governs at the read's cut.
#[derive(Clone, Debug)]
pub struct ScopedLabels {
    pub scope: LabelScope,
    pub governed: Vec<(TableRef, String)>,
}

impl ScopedLabels {
    pub fn filter(&self, database: impl Into<String>) -> LabelFilter {
        LabelFilter::new(database, &self.scope, self.governed.iter().cloned())
    }
}

/// A scoped snapshot and the projected cut and labels it holds.
pub struct ScopedQuery {
    pub snapshot: DatabaseRead,
    pub cut: Cut,
    pub labels: ScopedLabels,
}

#[derive(Clone)]
pub struct ServingScope {
    pub labels: LabelScope,
    pub receipt_namespace: [u8; 32],
    pub custody_evidence: bool,
    pub hold: Option<[u8; 16]>,
}

impl ServingScope {
    pub fn transaction_scope(&self) -> ScopedTransact<'_> {
        ScopedTransact { labels: &self.labels, receipt_namespace: self.receipt_namespace }
    }

    pub async fn open_hold(
        &self, head: &CapturedHead, storage: &DatabaseFiles, id: [u8; 16], now: impl FnOnce() -> Timestamp,
    ) -> Result<ScopedHold> {
        open_hold(head, storage, &self.labels, self.receipt_namespace, id, now).await
    }

    /// A label-filtered read at the raw cut that `source`, in projected coordinates, selects.
    /// Returns the view, whose cut is projected, and the raw basis it reads.
    pub async fn query(
        &self, head: &HeadState, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, source: QuerySource, now: Timestamp,
    ) -> Result<(ScopedQuery, Basis)> {
        require_custody(head, self.custody_evidence)?;
        let raw = match source.at {
            At::Latest | At::Linearizable => head.cut(),
            At::AtLeast(projected) => {
                storage.source_cut(head, memory, &self.labels, projected).await?;
                head.cut()
            }
            At::Exactly(projected) => storage.source_cut(head, memory, &self.labels, projected).await?,
            At::AsOf(_) => rtdb_cell::read_capture::resolve(head, storage, source.at).await?,
        };
        let basis = storage.projected(head, memory, &self.labels, raw).await?;
        if let Some(id) = self.hold {
            check_hold(head, storage, &self.labels, self.receipt_namespace, id, now, raw, basis).await?;
        }
        let governed = label_columns(head, raw.system_time);
        let view = ScopedQuery {
            snapshot: cut::read(&head.clone().into(), raw, &source.reads).await?,
            cut: Cut { basis, system_time: raw.system_time },
            labels: ScopedLabels { scope: self.labels.clone(), governed },
        };
        Ok((view, raw.basis))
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
            scoped_custody: Some((head.cut().basis, BTreeSet::new())),
            groups,
            through: Basis::new(projected_head.database_id(), through),
            complete: !more && until.is_none_or(|until| until <= projected_head.position()),
            custody_groups: BTreeSet::new(),
            key_generation: source.generation,
        })
    }
}

/// A version is visible iff its table declares a label column and the label is in the read scope.
fn is_erasure(event: &StoredEvent) -> bool {
    matches!(event.operation, StoredOperation::Erase | StoredOperation::Redacted)
}
