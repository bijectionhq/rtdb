use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::{Array, builder::{FixedSizeBinaryBuilder, Float64Builder}};
use async_trait::async_trait;
use futures::StreamExt;
use rtdb_fold_persisted::{inventory::TrieState, live::RowSource, snapshot::Snapshot};
use rtdb_fold_core::{temporal::ResolvedRow};
use rtdb_format::event::PutText;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{Expr, Scan, Schema};
use rtdb_columnar::{BatchCursor, Column, ColumnBatch, gather::{GatherCustody, gather_rows}};
use rtdb_query_scan::{CandidateIids, ConstantEvaluator, PageSource, PartitionScan, PointPages, PointRowRead, PreparedSearchQuery, ScanCounts, ScanObservation, basis::bounds, gather_with_funded_columns, resolved_match_column};
use {rtdb_value::{error::{Anomaly, AnomalyKind, Result}, time::{EventOp, TemporalBounds}, id::Iid, timestamp::Timestamp}, rtdb_budget::memory::MemoryBudget};

use crate::{context::Execution, invalid, scan::{PushdownFilters, admission::ScanAdmission, bind_partition, include_iid, open::{PrimaryPartition, open_primary_partition}}};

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
    pub(crate) ranked_projection_memory: Option<&'a Arc<MemoryBudget>>,
}

pub(crate) struct RankedGather<'a> {
    columns: &'a [rtdb_plan::ColumnId],
    batches: &'a [rtdb_columnar::ColumnBatch],
    rows: &'a [(usize, usize)],
}

impl RankedGather<'_> {
    fn position(&self, id: rtdb_plan::ColumnId) -> Option<usize> {
        self.columns.iter().position(|column| *column == id)
    }
}

fn compact_ranked_projection(batch: &ColumnBatch, row: usize, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    const MAX_ROW_BYTES: usize = 64 * 1024;
    let base = positions.len().saturating_mul(std::mem::size_of::<Column>()).saturating_add(256);
    if base > MAX_ROW_BYTES { return Ok(None); }
    let mut reservation = memory.reserve(base)?;
    let lease = Arc::get_mut(&mut reservation).expect("A ranked projection owns its reservation");
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let Some(Some((array, field, logical, offset))) = batch.columns[position].arrow_cell(row) else { return Ok(None); };
        if !rtdb_columnar::flat(array.data_type()) { return Ok(None); }
        let retained = lease.bytes();
        let schema = field.size().saturating_add(logical.map_or(Ok(0), rtdb_value::logical::LogicalType::retained_bytes)?);
        let bound = rtdb_columnar::estimate_copy_cell_bytes(field, array, offset)?.saturating_mul(4)
            .saturating_add(schema.saturating_mul(8)).saturating_add(4096);
        if retained.saturating_add(bound) > MAX_ROW_BYTES { return Ok(None); }
        lease.grow_to(retained + bound)?;
        // A contiguous slice could keep the IPC allocation for the entire primary page alive.
        let array = rtdb_columnar::copy_selected_cells(&[array], &[(0, offset)])?;
        let bytes = retained.saturating_add(schema).saturating_add(array.get_array_memory_size());
        lease.shrink_to(bytes)?;
        columns.push(Column::Arrow { array, field: Arc::new(field.clone()), logical: logical.cloned() });
    }
    Ok(Some(ColumnBatch::sharing(columns, 1, reservation)))
}

pub(crate) fn ranked_key(column: &rtdb_columnar::Column, row: usize, score: f64) -> Result<Option<rtdb_query_scan::rank_cutoff::RankKey>> {
    use rtdb_query_scan::rank_cutoff::RankKey;
    use rtdb_columnar::EntityIdRef;

    fn key(id: EntityIdRef<'_>, score: f64) -> Option<RankKey> {
        match id {
            EntityIdRef::Integer(id) => Some(RankKey::integer(score, Some(id))),
            EntityIdRef::Uuid(id) => Some(RankKey::uuid(score, id)),
            _ => None,
        }
    }
    match column.arrow_cell(row) {
        Some(Some((array, field, logical, offset))) => {
            match rtdb_columnar::read_execution_entity_id_as(logical, field, array, offset) {
                Ok(id) => Ok(id.and_then(|id| key(id, score))),
                Err(error) if error.is(AnomalyKind::InvalidEntityId) => Ok(None),
                Err(error) => Err(error),
            }
        }
        Some(None) => Ok(None),
        None => Ok(column.value(row)?.entity_id().ok().as_ref().and_then(|id| key(id.into(), score))),
    }
}


#[async_trait]
impl crate::CandidateVerifier for ScanVerifier<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
        self.execution.context.catalog.read_admission(&self.scan.table.name.database)?
            .map(|read| read.for_window(exclusive_cap)).transpose()
    }

    async fn score_visible(&self, mut iids: BTreeSet<Iid>, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<rtdb_query_scan::CandidateScores> {
        iids.retain(|&iid| self.within_pushdowns(iid));
        self.score_iids(iids, column, ascending_id, scorer).await
    }

    async fn verify_ranked(&self, iids: &BTreeSet<Iid>, rows: Option<Vec<crate::ResolvedSearchRow>>, column: rtdb_plan::ColumnId,
        ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<Option<Vec<crate::VerifiedRankRow>>> {
        // Rows an index resolved against tries this snapshot no longer reads are re-read from the primary index;
        // any error reading rows this snapshot does hold is a fault, and propagates.
        if let Some(rows) = rows.filter(|rows| self.resolved_rows_resident(rows)) {
            return self.verify_ranked_rows(rows, column, ascending_id, scorer).await;
        }
        let rows = self.primary_ranked_rows(iids).await?;
        self.verify_ranked_rows(rows, column, ascending_id, scorer).await
    }

    async fn retain_visible(&self, iids: &CandidateIids) -> Result<Option<CandidateIids>> {
        let memory = &self.execution.context.memory;
        let iids = iids.clone().retain(|iid| self.within_pushdowns(iid), memory)?;
        if iids.is_empty() { return Ok(Some(iids)); }
        let mut scan = self.scan.clone();
        let required: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
        scan.columns.retain(|field| required.contains(&field.id));
        if let Some(matches) = scan.access.matches_mut() { matches.retain(|evaluated| required.contains(&evaluated.id)); }
        scan.access.unranked();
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

    async fn gather_ranked(&self, rows: Vec<crate::VerifiedRankRow>) -> Result<BTreeMap<Iid, rtdb_query_scan::SnapshotRow>> {
        if rows.is_empty() { return Ok(BTreeMap::new()); }
        let mut scan = self.scan.clone();
        if let Some(score) = scan.access.ranked().and_then(|top| top.score) {
            scan.columns.retain(|field| field.id != score);
        }
        let Some(columns) = rows.iter().find_map(|row| row.projection.as_ref().map(|projection| Arc::clone(&projection.columns))) else {
            let rows = rows.into_iter().map(|winner| winner.row).collect::<Vec<_>>();
            return self.gather_ranked_group(&scan, &rows, None).await;
        };
        let _scratch = self.execution.context.memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(256)))?;
        let reusable = |row: &crate::VerifiedRankRow| {
            row.projection.as_ref().is_some_and(|projection| projection.columns == columns)
        };
        let has_late_fields = scan.columns.iter().any(|field| !columns.contains(&field.id));
        // Gather one projection per primary page, including pages shared by retained and uncopied winners.
        let mut full_pages = BTreeMap::<_, BTreeSet<_>>::new();
        for row in rows.iter().filter(|row| has_late_fields && !reusable(row)) {
            if let Some((trie, page)) = row.row.location.persisted_page() {
                full_pages.entry(trie.clone()).or_default().insert(page);
            }
        }
        let mut full = Vec::new();
        let mut reused = Vec::new();
        let mut batches = Vec::new();
        for winner in rows {
            let uses_full_page = winner.row.location.persisted_page()
                .is_some_and(|(trie, page)| full_pages.get(trie).is_some_and(|pages| pages.contains(&page)));
            if reusable(&winner) && !uses_full_page {
                batches.push(winner.projection.expect("A reusable winner has a projection").batch);
                reused.push(winner.row);
            } else {
                full.push(winner.row);
            }
        }
        let mut output = self.gather_ranked_group(&scan, &full, None).await?;
        let picks = (0..reused.len()).map(|index| (index, 0)).collect::<Vec<_>>();
        let projection = RankedGather { columns: &columns, batches: &batches, rows: &picks };
        output.extend(self.gather_ranked_group(&scan, &reused, Some(&projection)).await?);
        Ok(output)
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

    async fn gather_ranked_group(&self, scan: &Scan, rows: &[crate::ResolvedSearchRow], reuse: Option<&RankedGather<'_>>)
        -> Result<BTreeMap<Iid, rtdb_query_scan::SnapshotRow>> {
        if rows.is_empty() { return Ok(BTreeMap::new()); }
        let batch = Arc::new(self.gather_search_rows(scan, rows, reuse, None).await?);
        Ok(rows.iter().enumerate().map(|(row, resolved)| {
            (resolved.version.iid, rtdb_query_scan::SnapshotRow { batch: Arc::clone(&batch), row })
        }).collect())
    }

    async fn primary_ranked_rows(&self, iids: &BTreeSet<Iid>) -> Result<Vec<crate::ResolvedSearchRow>> {
        use crate::{ResolvedSearchRow, SearchRowLocation};

        let bounds = bounds(self.scan, self.partition, self.execution).await?;
        let mut scan = self.scan.clone();
        scan.access.restrict(iids.iter().copied().filter(|&iid| self.within_pushdowns(iid)).collect());
        scan.access.unranked();
        let mut read = bind_partition(self.partition.clone(), Arc::clone(self.storage), scan, self.execution.clone(), bounds)?;
        read.pushdowns = self.pushdowns.clone().map(PushdownFilters);
        read.canonical_entity_iids = self.canonical_entity_iids;
        let mut scan = PartitionScan::new(read, Arc::clone(&self.observation));
        let mut resolved = Vec::new();
        while let Some(task) = scan.next_resolved_task(None).await? {
            for (group, rows) in task.groups.iter().enumerate() {
                let source = &scan.pages()[task.selected[group]].source;
                for row in rows {
                    let (batch, index) = row.source;
                    let batch = &task.batches[batch as usize];
                    let header = batch.header(index as usize)?;
                    let origin = batch.view().origin(index as usize)?;
                    let location = match source {
                        PageSource::File { trie, page, .. } => SearchRowLocation::Persisted {
                            trie: (**trie).clone(), page: u32::try_from(*page).map_err(|error| invalid("search-row", error))?, row: index,
                        },
                        PageSource::Live { .. } => SearchRowLocation::Live(RowSource { batch: Arc::clone(batch), row: index as usize }),
                    };
                    resolved.push(ResolvedSearchRow { version: header.version(), origin, location,
                        visibility: TemporalBounds { valid_time: row.valid_time, system_time: row.system_time } });
                }
            }
        }
        Ok(resolved)
    }

    fn verification_scan(&self, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>) -> Scan {
        let mut scan = self.scan.clone();
        let mut required = BTreeSet::from([column]);
        required.extend(ascending_id);
        for predicate in &scan.predicates { required.extend(predicate.referenced_columns()); }
        scan.columns.retain(|field| required.contains(&field.id));
        if let Some(matches) = scan.access.matches_mut() { matches.retain(|evaluated| required.contains(&evaluated.id)); }
        scan.access.unranked();
        scan
    }

    async fn verify_ranked_rows(&self, mut rows: Vec<crate::ResolvedSearchRow>, column: rtdb_plan::ColumnId,
        ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<Option<Vec<crate::VerifiedRankRow>>> {
        use rtdb_query_scan::rank_cutoff::RankKey;

        if rows.iter().any(|row| self.maybe_revoked(row)) { return Ok(None); }
        rows.retain(|row| self.within_pushdowns(row.version.iid) && !self.erased(row));
        if rows.is_empty() { return Ok(Some(Vec::new())); }
        let mut unique = BTreeSet::new();
        if rows.iter().any(|row| !unique.insert(row.version.iid)) { return Ok(None); }
        let scope = self.execution.context.reader_scope();
        if scope.is_scoped()
            && let Some(label_column) = self.partition.label_column(&self.scan.table.name.table)
        {
            let mut label_scan = self.scan.clone();
            label_scan.columns = vec![rtdb_plan::Field {
                id: rtdb_plan::ColumnId(0),
                name: label_column.to_owned(),
                qualifier: None,
                qualified_only: false,
                unnamed: true,
                data_type: label_scan.table.scan_column_type(label_column),
            }];
            label_scan.predicates.clear();
            label_scan.access.unranked();
            let labels = self.gather_search_rows(&label_scan, &rows, None, None).await?;
            let mut visible = Vec::with_capacity(rows.len());
            for (index, row) in rows.into_iter().enumerate() {
                if scope.admits_value(&labels.columns[0].value(index)?) {
                    visible.push(row);
                }
            }
            rows = visible;
            if rows.is_empty() { return Ok(Some(Vec::new())); }
        }
        let memory = &self.execution.context.memory;
        let scan = self.verification_scan(column, ascending_id);
        let position = scan.columns.iter().position(|field| field.id == column)
            .ok_or_else(|| invalid("verifier-column", "Verified column is not projected by the scan"))?;
        let id = ascending_id.and_then(|id| scan.columns.iter().position(|field| field.id == id));
        let batch = self.gather_search_rows(&scan, &rows, None, None).await?;
        let reuse = self.ranked_projection_memory.filter(|_| rows.iter().any(|row| row.location.persisted_page().is_some())).and_then(|memory| {
            let score = self.scan.access.ranked().and_then(|top| top.score);
            let (positions, columns): (Vec<_>, Vec<_>) = scan.columns.iter().enumerate()
                .filter(|(_, field)| Some(field.id) != score).map(|(position, field)| (position, field.id)).unzip();
            (!positions.is_empty()).then(|| (memory, positions, Arc::<[_]>::from(columns)))
        });
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        let selection = match predicate {
            Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &Schema::new(scan.columns)?, &self.execution.expressions()).await?),
            None => None,
        };
        let mut verified = Vec::new();
        let mut types = rtdb_columnar::TextTypes::default();
        for (position_in_batch, row) in rows.into_iter().enumerate() {
            self.execution.context.check_cancelled_at(position_in_batch)?;
            if selection.as_ref().is_some_and(|selection| !selection.contains(position_in_batch)) { continue; }
            let PutText::Utf8(text) = types.text(&batch.columns[position], position_in_batch)? else { continue; };
            let token_bytes = text.len().saturating_mul(32);
            let scratch = memory.reserve(256usize.saturating_add(token_bytes))?;
            let score = scorer.bm25_text(text);
            drop(scratch);
            let key = match id {
                Some(id) => {
                    let Some(key) = ranked_key(&batch.columns[id], position_in_batch, score)? else { return Ok(None); };
                    key
                }
                None => RankKey::integer(score, None),
            };
            if !score.is_finite() || score < 0.0 { return Ok(None); }
            let projection = reuse.as_ref().and_then(|(memory, positions, columns)| {
                row.location.persisted_page()?;
                let batch = compact_ranked_projection(&batch, position_in_batch, positions, memory).ok()??;
                Some(crate::ranking::VerifiedRankProjection { columns: Arc::clone(columns), batch })
            });
            verified.push(crate::VerifiedRankRow { key, row, projection });
        }
        Ok(Some(verified))
    }

    fn within_pushdowns(&self, iid: Iid) -> bool {
        self.pushdowns.as_ref().is_none_or(|pushdowns| pushdowns.iid_matches(&self.scan.columns, iid, self.canonical_entity_iids))
    }

    /// Whether this snapshot can read every resolved row where its location names it: a live row is held by its batch,
    /// and a persisted row needs the scanned table's entry and a live trie of that table.
    /// A search index may resolve rows against tries a later compaction replaced, which this decides before any read.
    fn resolved_rows_resident(&self, rows: &[crate::ResolvedSearchRow]) -> bool {
        let table = &self.scan.table.name.table;
        let mut tries = rows.iter().filter_map(|row| row.location.persisted_page().map(|(trie, _)| trie)).peekable();
        if tries.peek().is_none() { return true; }
        let catalog = self.partition.trie_catalog();
        self.partition.table_entry(table).is_some()
            && tries.all(|trie| catalog.trie(table, trie).is_some_and(|entry| entry.state == TrieState::Live))
    }

    async fn score_iids(&self, iids: BTreeSet<Iid>, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>,
        scorer: &rtdb_text::Scorer) -> Result<rtdb_query_scan::CandidateScores> {
        let memory = &self.execution.context.memory;
        let mut reservation = memory.reserve(256)?;
        let mut selected = FixedSizeBinaryBuilder::with_capacity(0, 16);
        let mut scores = Float64Builder::with_capacity(0);
        if iids.is_empty() { return Ok(rtdb_query_scan::CandidateScores::new(selected.finish(), scores.finish(), reservation)); }
        let mut scan = self.verification_scan(column, ascending_id);
        let iid_at = include_iid(&mut scan)?;
        let position = scan.columns.iter().position(|field| field.id == column)
            .ok_or_else(|| invalid("verifier-column", "Verified column is not projected by the scan"))?;
        let id_position = ascending_id.and_then(|id| scan.columns.iter().position(|field| field.id == id));
        let mut ranked_ids = id_position.map(|_| arrow_array::builder::Int64Builder::new());
        let schema = Schema::new(scan.columns.clone())?;
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        scan.access.restrict(iids);
        let mut cursor = self.open_primary(scan, None).await?;
        let mut selected_rows = 0usize;
        while let Some(batch) = cursor.next_batch().await? {
            let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[iid_at] else {
                return Err(invalid("verifier-iid", "Verified scan returned no IID array"));
            };
            let iids = rtdb_columnar::IidView::new(array.as_ref())?;
            let selection = match &predicate {
                Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, predicate, &schema, &self.execution.expressions()).await?),
                None => None,
            };
            let mut types = rtdb_columnar::TextTypes::default();
            for row in 0..batch.len {
                if selection.as_ref().is_some_and(|selection| !selection.contains(row)) { continue; }
                let PutText::Utf8(text) = types.text(&batch.columns[position], row)? else { continue; };
                let _scratch = memory.reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                let score = scorer.bm25_text(text);
                selected_rows += 1;
                let lease = Arc::get_mut(&mut reservation).expect("Verification owns its output reservation");
                lease.grow_to(256usize.saturating_add(selected_rows.saturating_mul(48)))?;
                let iid = iids.get(row)?;
                selected.append_value(iid.0).map_err(|error| invalid("verifier-iid", error))?;
                scores.append_value(score);
                if let Some((position, ids)) = id_position.zip(ranked_ids.as_mut()) {
                    ids.append_option(ranked_key(&batch.columns[position], row, score)?.and_then(rtdb_query_scan::rank_cutoff::RankKey::integer_id));
                }
            }
        }
        Ok(rtdb_query_scan::CandidateScores::new(selected.finish(), scores.finish(), reservation)
            .with_ids(ranked_ids.map(|mut ids| ids.finish())))
    }

    pub(crate) async fn gather_search_rows(&self, scan: &Scan, rows: &[crate::ResolvedSearchRow], reuse: Option<&RankedGather<'_>>,
        point_pages: Option<&PointPages>)
        -> Result<rtdb_columnar::ColumnBatch> {
        use crate::SearchRowLocation;
        use futures::TryStreamExt;

        let table = &scan.table.name.table;
        let memory = &self.execution.context.memory;
        let _scratch = memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(768)))?;
        let reused_position = |id| reuse.and_then(|reuse| reuse.position(id));
        if let Some(reuse) = reuse
            && let Some(positions) = scan.columns.iter().map(|field| reuse.position(field.id)).collect::<Option<Vec<_>>>() {
            self.execution.context.check_cancelled()?;
            return gather_rows(reuse.batches, reuse.rows, &positions, GatherCustody::Compact, memory);
        }
        let mut inputs = BTreeMap::<_, BTreeSet<u32>>::new();
        for row in rows {
            if let SearchRowLocation::Persisted { trie, page, .. } = &row.location {
                inputs.entry(trie.clone()).or_default().insert(*page);
            }
        }
        if let Some(point_pages) = point_pages { point_pages.keep_selected(&inputs); }
        let put_columns: Vec<_> = scan.columns.iter().filter(|field| reused_position(field.id).is_none()).map(|field| field.name.clone())
            .chain(scan.access.matches().iter().filter(|matched| reused_position(matched.id).is_none()).map(|matched| matched.column.clone())).collect();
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
            if reused_position(evaluated.id).is_some() { continue; }
            let query = self.constants.search_query(&evaluated.query, evaluated.analyzer).await?;
            matches.insert(evaluated.id, (&evaluated.column, query));
        }
        let result = gather_with_funded_columns(&resolved, &sources, &scan.columns, memory, |position| {
            let id = scan.columns[position].id;
            if let Some(reuse) = reuse && let Some(position) = reuse.position(id) {
                let (column, charge) = rtdb_columnar::gather_column_rows(|index| &reuse.batches[index], reuse.rows, position, memory)?;
                return Ok(Some((column, Some(charge))));
            }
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

