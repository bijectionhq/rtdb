use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use futures::StreamExt;
use rtdb_fold_persisted::{inventory::TrieState, snapshot::Snapshot};
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{Expr, Scan, Schema};
use rtdb_columnar::BatchCursor;
use rtdb_query_scan::{CandidateIids, ConstantEvaluator, PointPages, PointRowRead, PreparedSearchQuery, ScanCounts, ScanObservation, gather_with_funded_columns, resolved_match_column};
use rtdb_value::{error::{Anomaly, Result}, time::EventOp, id::Iid, timestamp::Timestamp};

use crate::{context::Execution, invalid, scan::{admission::ScanAdmission, include_iid, open::{PrimaryPartition, open_primary_partition}}};

use super::ExecutionConstants;

/// Runs the scan itself over one partition, restricted to a batch of IIDs, its predicates applied as the scan's filter applies them; narrowing is skipped because the IIDs are fixed.
pub(crate) struct ScanVerifier<'a> {
    pub(crate) scan: &'a Scan,
    pub(crate) execution: &'a Execution,
    pub(crate) constants: &'a ExecutionConstants<'a>,
    pub(crate) pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>,
    pub(crate) partition: &'a Snapshot,
    pub(crate) storage: &'a Arc<BufferPool>,
    pub(crate) canonical_entity_iids: bool,
    pub(crate) observation: Arc<dyn ScanObservation>,
}

#[async_trait]
impl crate::CandidateVerifier for ScanVerifier<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
        self.execution.context.catalog.read_admission(&self.scan.table.name.database)?
            .map(|read| read.for_window(exclusive_cap)).transpose()
    }

    async fn retain_visible(&self, iids: &CandidateIids) -> Result<Option<CandidateIids>> {
        let memory = &self.execution.context.memory;
        let iids = iids.clone().retain(|iid| self.within_pushdowns(iid), memory)?;
        if iids.is_empty() { return Ok(Some(iids)); }
        let mut scan = self.scan.clone();
        let required: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
        scan.columns.retain(|field| required.contains(&field.id));
        if let Some(matches) = scan.access.matches_mut() { matches.retain(|evaluated| required.contains(&evaluated.id)); }
        scan.access.set_claim(None);
        let iid_at = include_iid(&mut scan)?;
        let schema = Schema::new(scan.columns.clone())?;
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        scan.access.clear_points();
        let mut cursor = self.open_primary(scan, Some(&iids)).await?;
        let _visibility = memory.reserve(256usize.saturating_add(iids.len()))?;
        let mut visible = vec![false; iids.len()];
        while let Some(batch) = cursor.next_batch().await? {
            let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[iid_at] else {
                return Err(invalid("verifier-iid", "Verified scan returned no IID array"));
            };
            let resolved = rtdb_columnar::IidView::new(array.as_ref())?;
            let selection = match &predicate {
                Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, predicate, &schema, &self.execution.expressions()).await?),
                None => None,
            };
            for row in 0..batch.len {
                if selection.as_ref().is_some_and(|selection| !selection.contains(row)) { continue; }
                let position = iids.position(resolved.get(row)?).ok_or_else(|| invalid("verifier-iid", "Verified scan returned an IID outside its candidate selection"))?;
                visible[position] = true;
            }
        }
        drop(cursor);
        Ok(Some(iids.select_visible(&visible, memory)?))
    }
}

impl ScanVerifier<'_> {
    async fn open_primary(&self, scan: Scan, candidates: Option<&CandidateIids>) -> Result<PrimaryPartition> {
        let admission = ScanAdmission::normalize(scan, &self.execution.context.catalog, std::slice::from_ref(self.partition),
            self.execution.parameters.as_parameters(), candidates)?;
        Box::pin(open_primary_partition(admission, self.execution, self.partition, self.storage,
            self.constants, self.pushdowns.clone())).await
    }

    /// Whether an erase of the database's lineage hides `row`: a resolved version at or below its iid's `t_e` leaves
    /// the entity absent at this cut, since every version older than it is erased too.
    pub(super) fn erased(&self, row: &crate::ResolvedSearchRow) -> bool {
        self.partition.lineage_erasures().table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.erases(row.version.iid, row.version.system_from, row.version.ordinal()))
    }

    /// Whether a revoked custody group may have placed `row`'s version. A revocation hides that version alone, so the
    /// entity's older version may be the visible one, which only the full scan resolves.
    pub(super) fn maybe_revoked(&self, row: &crate::ResolvedSearchRow) -> bool {
        self.partition.lineage_erasures().table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.revokes_at(row.version.iid, row.version.system_from))
    }

    fn within_pushdowns(&self, iid: Iid) -> bool {
        self.pushdowns.as_ref().is_none_or(|pushdowns| pushdowns.iid_matches(&self.scan.columns, iid, self.canonical_entity_iids))
    }

    pub(crate) async fn gather_search_rows(&self, scan: &Scan, rows: &[crate::ResolvedSearchRow],
        point_pages: Option<&PointPages>)
        -> Result<rtdb_columnar::ColumnBatch> {
        use crate::SearchRowLocation;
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

