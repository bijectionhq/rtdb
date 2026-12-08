use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use futures::StreamExt;
use rtdb_fold_persisted::{catalog::TrieState, snapshot::Snapshot};
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::Scan;
use rtdb_query_scan::{ConstantEvaluator, PointPages, PointRowRead, PreparedSearchQuery, ScanCounts, ScanObservation, gather_with_funded_columns, resolved_match_column};
use rtdb_value::{error::{Anomaly, Result}, time::EventOp, timestamp::Timestamp};

use crate::{context::Execution, invalid};

use super::ExecutionConstants;

/// One partition's scan as its point read resolves and gathers named IIDs through the intrinsic entity history.
pub(crate) struct ScanVerifier<'a> {
    pub(crate) scan: &'a Scan,
    pub(crate) execution: &'a Execution,
    pub(crate) constants: &'a ExecutionConstants<'a>,
    pub(crate) pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>,
    pub(crate) partition: &'a Snapshot,
    pub(crate) storage: &'a Arc<BufferPool>,
    pub(crate) observation: Arc<dyn ScanObservation>,
}

impl crate::accelerate::CandidateVerifier for ScanVerifier<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
        self.execution.context.catalog.database(&self.scan.table.name.database)?
            .for_window(exclusive_cap)
    }
}

impl ScanVerifier<'_> {
    /// Whether an erase of the database's lineage hides `row`: a resolved version at or below its iid's `t_e` leaves
    /// the entity absent at this cut, since every version older than it is erased too.
    pub(super) fn erased(&self, row: &crate::accelerate::ResolvedSearchRow) -> bool {
        self.partition.lineage_erasures().table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.erases(row.version.iid, row.version.system_from, row.version.ordinal()))
    }

    pub(crate) async fn gather_search_rows(&self, scan: &Scan, rows: &[crate::accelerate::ResolvedSearchRow],
        point_pages: Option<&PointPages>)
        -> Result<rtdb_columnar::ColumnBatch> {
        use crate::accelerate::SearchRowLocation;
        use futures::TryStreamExt;

        let table = &scan.table.name.table;
        let memory = &self.execution.context.memory;
        let _scratch = memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(768)))?;
        let mut inputs = BTreeMap::<_, BTreeSet<u32>>::new();
        for row in rows {
            if let SearchRowLocation::Persisted { trie, page, .. } = &row.location {
                inputs.entry(trie.clone()).or_default().insert(*page);
            }
        }
        if let Some(point_pages) = point_pages { point_pages.keep_selected(&inputs); }
        let put_columns: Vec<_> = scan.columns.iter().map(|field| field.name.clone())
            .chain(scan.access.matches().iter().map(|matched| matched.column.clone())).collect();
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
            let entry = entry.ok_or_else(|| invalid("search-row", "Resolved search row has no table entry"))?;
            let record = self.partition.trie_catalog().trie(table, &trie).filter(|entry| entry.state == TrieState::Live)
                .ok_or_else(|| invalid("search-row", "Resolved search row has no live source in this snapshot"))?;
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
        for row in rows {
            let (batch, position) = match &row.location {
                SearchRowLocation::Persisted { trie, page, row } => (located[&(trie.clone(), *page)], *row),
                SearchRowLocation::Live(source) => {
                    let batch = sources.len() as u32;
                    sources.push(Arc::clone(&source.batch));
                    (batch, u32::try_from(source.row).map_err(|error| invalid("search-row", error))?)
                }
            };
            let source = &sources[batch as usize];
            let header = source.header(position as usize)?;
            if header.version() != row.version || header.op != EventOp::Put
                || (row.origin.is_some() && source.view().origin(position as usize)? != row.origin) {
                return Err(invalid("search-row", "Resolved search location names a different version"));
            }
            resolved.push(ResolvedRow { source: (batch, position), valid_time: row.visibility.valid_time, system_time: row.visibility.system_time });
        }
        let mut matches = BTreeMap::new();
        for evaluated in scan.access.matches() {
            let query = self.constants.search_query(&evaluated.query, evaluated.analyzer).await?;
            matches.insert(evaluated.id, (&evaluated.column, query));
        }
        let result = gather_with_funded_columns(&resolved, &sources, &scan.columns, memory, |position| {
            let id = scan.columns[position].id;
            matches.get(&id).map(|(name, query)| {
                resolved_match_column(name, query.as_deref().map(PreparedSearchQuery::query), &resolved, &sources, memory, |_, _, _| None).map(|column| (column, None))
            }).transpose()
        })?;
        self.observation.record_scan(ScanCounts {
            pages_used: pages_used as u64,
            rows_read: resolved.len() as u64,
            ..ScanCounts::default()
        });
        Ok(result)
    }
}

