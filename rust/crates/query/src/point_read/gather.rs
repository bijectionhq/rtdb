use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::StreamExt;
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::Scan;
use rtdb_query_scan::{PointPages, PointRowRead, RowVisibility, ScanCounts, ScanObservation, gather_with_funded_columns};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, time::EventOp, timestamp::Timestamp};

use crate::{execution::Execution, invalid};

use super::{PointRowLocation, PointTemporalBasis, ResolvedPointRow};

/// One partition's scan as its point read resolves and gathers named IIDs through the intrinsic entity history.
pub(crate) struct PointGatherer<'a> {
    pub(crate) scan: &'a Scan,
    pub(crate) execution: &'a Execution,
    pub(crate) pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>,
    pub(crate) partition: &'a Snapshot,
    pub(crate) storage: &'a Arc<BufferPool>,
    pub(crate) observation: Arc<dyn ScanObservation>,
}

impl PointTemporalBasis for PointGatherer<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
        self.execution
            .context
            .catalog
            .database(&self.scan.table.name.database)?
            .for_window(exclusive_cap)
    }
}

impl PointGatherer<'_> {
    /// Whether an erase of the database's lineage hides `row`: a resolved version at or below its iid's `t_e` leaves
    /// the entity absent at this cut, since every version older than it is erased too.
    pub(super) fn erased(&self, row: &ResolvedPointRow) -> bool {
        self.partition
            .lineage_erasures()
            .table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.erases(row.version.iid, row.version.system_from, row.version.transaction_version().0, row.version.ordinal()))
    }

    pub(crate) async fn gather_point_rows(
        &self,
        scan: &Scan,
        rows: &[ResolvedPointRow],
        visibility: &RowVisibility,
        point_pages: Option<&PointPages>,
    ) -> Result<rtdb_columnar::ColumnBatch> {
        use futures::TryStreamExt;

        let table = &scan.table.name.table;
        let memory = &self.execution.context.memory;
        let _scratch = memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(768)))?;
        let mut inputs = BTreeMap::<_, BTreeSet<u32>>::new();
        for row in rows {
            if let PointRowLocation::Persisted { trie, page, .. } = &row.location {
                inputs.entry(trie.clone()).or_default().insert(*page);
            }
        }
        if let Some(point_pages) = point_pages { point_pages.keep_selected(&inputs); }
        let put_columns = visibility.put_columns(scan);
        let put_columns = put_columns.as_slice();
        let entry = self.partition.table_entry(table);
        let files = futures::stream::iter(inputs).map(|(trie, mut pages)| async move {
            self.execution.context.check_cancelled()?;
            let mut loaded = Vec::with_capacity(pages.len());
            if let Some(point_pages) = point_pages {
                let mut missing = BTreeSet::new();
                for page in pages {
                    match point_pages.take(&trie, page)? {
                        Some(batch) => loaded.push(((trie.clone(), page), batch)),
                        None => { missing.insert(page); }
                    }
                }
                pages = missing;
                if pages.is_empty() { return Ok(loaded); }
            }
            let entry = entry.ok_or_else(|| invalid(crate::errors::POINT_ROW, "Resolved point row has no table entry"))?;
            let record = self.partition.trie_catalog().trie(table, &trie)
                .ok_or_else(|| invalid(crate::errors::POINT_ROW, "Resolved point row has no live source in this snapshot"))?;
            let source = self.execution.context.catalog.database(&scan.table.name.database)?.source_for(self.storage);
            source.point_rows(PointRowRead {
                slug: &entry.slug, trie: record, pages: &pages, put_columns, memory,
                check_cancelled: &|| self.execution.context.check_cancelled(),
            }, &mut loaded).await?;
            Ok::<_, Anomaly>(loaded)
        }).buffered(8).try_collect::<Vec<_>>().await?;
        let mut sources = Vec::new();
        let mut located = BTreeMap::new();
        for (key, batch) in files.into_iter().flatten() {
            located.insert(key, sources.len() as u32);
            sources.push(batch);
        }
        let pages_used = located.len();
        let mut resolved = Vec::with_capacity(rows.len());
        let unread = || invalid(crate::errors::POINT_ROW, "Resolved point row names a page that was not read");
        for row in rows {
            let (batch, position) = match &row.location {
                PointRowLocation::Persisted { trie, page, row } => (located.get(&(trie.clone(), *page)).copied().ok_or_else(unread)?, *row),
                PointRowLocation::Live(source) => {
                    let batch = sources.len() as u32;
                    sources.push(Arc::clone(&source.batch));
                    (batch, u32::try_from(source.row).map_err(|error| invalid(crate::errors::POINT_ROW, error.to_string()))?)
                }
            };
            let source = sources.get(batch as usize).ok_or_else(unread)?;
            let header = source.header(position as usize)?;
            if header.version() != row.version || header.op != EventOp::Put
                || (row.origin.is_some() && source.view().origin(position as usize)? != row.origin)
            {
                return Err(invalid(crate::errors::POINT_ROW, "Resolved point location names a different version"));
            }
            if !visibility.admits_winner(source, position as usize)? { continue; }
            resolved.push(ResolvedRow {
                source: (batch, position),
                valid_time: row.visibility.valid_time,
                system_time: row.visibility.system_time,
            });
        }
        let result = gather_with_funded_columns(&resolved, &sources, &scan.columns, memory, |_| Ok(None))?;
        self.observation.record_scan(ScanCounts {
            pages_used: pages_used as u64,
            rows_read: resolved.len() as u64,
            ..ScanCounts::default()
        });
        Ok(result)
    }
}
