pub(crate) mod access_path;
pub(crate) mod entity_history;
pub(crate) mod gather;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::CatalogTrie;
use rtdb_columnar::ColumnBatch;
use rtdb_format::table_keys::{TableSlug, TrieKey};
use rtdb_fold_persisted::{live::RowSource, persisted::point_cancelled, snapshot::Snapshot};
use rtdb_plan::{Expr, Scan, Schema};
use rtdb_query_scan::{IidScope, PointPages, PointRead as PointEventRead, PointSettling, resolution_order};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::Result,
    id::Iid,
    time::{EventHeader, EventOrigin, RowVersion, TemporalBounds},
};
use tokio_util::sync::CancellationToken;

use crate::DatabaseSnapshot;

use self::gather::PointGatherer;

/// One partition's scan as the host's intrinsic entity-history point read sees it before it opens.
#[derive(Clone, Copy)]
pub(crate) struct ScanRequest<'a> {
    pub(crate) scan: &'a Scan,
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) storage: &'a Arc<BufferPool>,
    pub(crate) bounds: TemporalBounds,
    pub(crate) memory: &'a Arc<MemoryBudget>,
    pub(crate) cancellation: &'a CancellationToken,
    /// The database the scan's query reads, as the read law filtered it.
    pub(crate) read: &'a DatabaseSnapshot,
    /// Resolves the partition's temporal basis exactly as the scan will.
    pub(crate) basis: &'a dyn PointTemporalBasis,
}

impl<'a> ScanRequest<'a> {
    /// What this scan needs of the histories of `keys`, or None where it does not read one instant.
    fn settling(&self, keys: &BTreeSet<Iid>) -> Result<Option<PointSettling>> {
        let basis = self.basis.temporal_basis(self.bounds.system_time.upper())?;
        PointSettling::new(self.bounds, self.scan.clamp_valid_time, basis, keys.iter().copied())
    }

    /// Resolves the versions of the admitted point keys, held down to the one at which each key's read stops.
    pub(crate) fn resolve_point<W: Copy>(
        &self,
        history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>,
    ) -> Result<Option<Vec<(ResolvedPointRow, Option<W>)>>> {
        let basis = self.basis.temporal_basis(self.bounds.system_time.upper())?;
        resolve_located_point_in(history, self.bounds, self.scan.clamp_valid_time, basis)
    }
}

/// The scan's temporal basis for the partition a point read resolves within.
pub(crate) trait PointTemporalBasis: Send + Sync {
    fn temporal_basis(
        &self,
        exclusive_cap: rtdb_value::timestamp::Timestamp,
    ) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>>;
}

#[derive(Clone)]
pub(crate) enum PointRowLocation {
    Persisted { trie: TrieKey, page: u32, row: u32 },
    Live(RowSource),
}

#[derive(Clone)]
pub(crate) struct ResolvedPointRow {
    pub(crate) version: RowVersion,
    pub(crate) origin: Option<EventOrigin>,
    pub(crate) location: PointRowLocation,
    pub(crate) visibility: TemporalBounds,
}

pub(crate) struct LocatedHistoryEvent<W> {
    pub(crate) header: EventHeader,
    pub(crate) origin: Option<EventOrigin>,
    pub(crate) location: PointRowLocation,
    pub(crate) witness: Option<W>,
}

pub(crate) async fn primary_point_events(
    request: &ScanRequest<'_>, slug: &TableSlug, trie: &CatalogTrie, keys: Option<IidScope<'_>>, max_rows: usize,
    read_ahead: bool, reuse: Option<&PointPages>, settling: Option<&PointSettling>,
    mut visit: impl FnMut(LocatedHistoryEvent<()>, Option<&[u8]>) -> Result<bool> + Send,
) -> Result<Option<usize>> {
    let source = request.read.source_for(request.storage);
    source.point_events(PointEventRead {
        slug, trie, keys, max_rows, read_ahead, reuse, settling, memory: request.memory,
        check_cancelled: &|| if request.cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) },
    }, &mut |event, key| visit(LocatedHistoryEvent {
        header: event.header, origin: event.origin, witness: None,
        location: PointRowLocation::Persisted { trie: trie.key.clone(), page: event.page, row: event.row },
    }, key)).await
}

pub(crate) struct PointRead<'a> {
    pub(crate) gatherer: &'a PointGatherer<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

pub(crate) enum PointOutcome {
    Declined,
    Empty,
    Batch(ColumnBatch),
}

impl PointRead<'_> {
    pub(crate) async fn read(&self, bounds: TemporalBounds, iids: &BTreeSet<Iid>) -> Result<PointOutcome> {
        let scan = self.gatherer.scan;
        let execution = self.gatherer.execution;
        if execution.context.options.bypass_temporal_pruning
            && self.gatherer.partition.cold_archive(&scan.table.name.table).is_some_and(|archive| !archive.is_empty())
        {
            return Ok(PointOutcome::Declined);
        }
        let request = ScanRequest {
            scan,
            snapshot: self.gatherer.partition,
            storage: self.gatherer.storage,
            bounds,
            memory: &execution.context.memory,
            cancellation: &execution.context.cancellation,
            basis: self.gatherer,
            read: self.database,
        };
        let visibility = rtdb_query_scan::RowVisibility::for_scan(self.gatherer.partition, scan, bounds, execution.context.visibility());
        let pages = (iids.len() == 1).then(|| PointPages::new(visibility.put_columns(scan)));
        let resolved = entity_history::table_point_rows_with_pages(&request, iids, pages.as_ref()).await?;
        let Some(mut rows) = resolved else {
            if let Some(pages) = &pages { pages.clear(); }
            return Ok(PointOutcome::Declined);
        };
        // Every version older than a visible erased one is erased too, so a visible version at or below its iid's `t_e`
        // leaves the entity absent at this cut, whichever path resolved it.
        rows.retain(|row| !self.gatherer.erased(row));
        if rows.is_empty() { return Ok(PointOutcome::Empty); }
        let gathered = self.gatherer.gather_point_rows(scan, &rows, &visibility, pages.as_ref()).await;
        let mut batch = match (gathered, &pages) {
            (Err(error), Some(pages)) if error.is_memory_exhausted() => {
                pages.clear();
                self.gatherer.gather_point_rows(scan, &rows, &visibility, None).await?
            }
            (result, _) => result?,
        };
        if let Some(predicate) = scan.predicates.iter().cloned().reduce(|a, b| Expr::binary(rtdb_plan::BinaryOp::And, a, b)) {
            let schema = Schema::new(scan.columns.clone())?;
            let selection = rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &schema, &execution.expressions())?;
            batch = batch.select_predicate(&selection, &execution.context.memory)?;
        }
        Ok(if batch.len == 0 { PointOutcome::Empty } else { PointOutcome::Batch(batch) })
    }
}

#[cfg(test)]
fn resolve_located_point<W: Copy>(
    history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    _memory: &Arc<MemoryBudget>,
) -> Result<Option<Vec<(ResolvedPointRow, Option<W>)>>> {
    resolve_located_point_in(history, bounds, clamp_valid_time, None)
}

fn resolve_located_point_in<W: Copy>(
    mut history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    basis: Option<rtdb_fold_core::temporal::basis::Basis>,
) -> Result<Option<Vec<(ResolvedPointRow, Option<W>)>>> {
    let Some(mut resolver) = rtdb_query_scan::point_resolver(bounds, clamp_valid_time, basis)? else {
        return Ok(None);
    };
    let mut visible = Vec::new();
    for events in history.values_mut() {
        events.sort_unstable_by_key(|event| resolution_order(event.header));
        if events.windows(2).any(|pair| {
            let [left, right] = pair else { return true };
            if left.header.version() != right.header.version() { return false; }
            match (left.origin, right.origin) {
                (Some(a), Some(b)) if a == b => left.header.op != right.header.op || left.header.valid_time.intersects(right.header.valid_time),
                (Some(a), Some(b)) => a.0[..16] != b.0[..16] || a.source() != b.source() || a.ordinal() == b.ordinal(),
                _ => true,
            }
        }) { return Ok(None); }
        for event in events {
            let ControlFlow::Break(winner) = resolver.resolve(event.header)? else { continue; };
            if let Some(visibility) = winner {
                visible.push((ResolvedPointRow {
                    version: event.header.version(),
                    origin: event.origin,
                    location: event.location.clone(),
                    visibility,
                }, event.witness));
            }
            break;
        }
    }
    Ok(Some(visible))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn located_point_preserves_breakpoints_and_witness_without_a_ceiling_allocation() {
        use rtdb_value::{coord::Version, time::{EventOp, Interval}, timestamp::Timestamp};

        let iid = Iid([1; 16]);
        let trie = TrieKey::l0(Version(0)).unwrap();
        let events = [(5, 0, 100, EventOp::Redacted), (20, 0, 40, EventOp::Put),
            (10, 0, 100, EventOp::Put), (20, 60, 100, EventOp::Delete), (30, 40, 60, EventOp::Put)]
            .into_iter().enumerate().map(|(ordinal, (system, lower, upper, op))| {
                let row = ordinal as u32;
                LocatedHistoryEvent {
                    header: EventHeader { iid, system_from: Timestamp(system), position: None,
                        commit_position: row, valid_time: Interval::from_micros(lower, upper).unwrap(), op },
                    origin: None,
                    location: PointRowLocation::Persisted { trie: trie.clone(), page: 0, row },
                    witness: Some(row),
                }
            }).collect();
        let bounds = TemporalBounds {
            valid_time: Interval::at(Timestamp(50)).unwrap(),
            system_time: Interval::at(Timestamp(25)).unwrap(),
        };
        let rows = resolve_located_point(BTreeMap::from([(iid, events)]), bounds, false,
            &MemoryBudget::new(0)).unwrap().unwrap();
        let [(row, witness)] = rows.as_slice() else { panic!("Expected one visible winner"); };
        assert_eq!(*witness, Some(2));
        assert_eq!(row.version.system_from, Timestamp(10));
        assert_eq!(row.visibility.valid_time, Interval::from_micros(40, 60).unwrap());
        assert_eq!(row.visibility.system_time, Interval::new(Timestamp(10), Timestamp::MAX).unwrap());
    }
}
