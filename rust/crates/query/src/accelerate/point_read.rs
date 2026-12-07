use std::collections::BTreeSet;

use rtdb_plan::{Expr, Schema};
use rtdb_columnar::ColumnBatch;
use rtdb_query_scan::PointPages;
use rtdb_value::{error::{AnomalyKind, Result}, id::Iid, time::TemporalBounds};

use crate::{DatabaseSnapshot, IndexAsk, Narrowing, RowNarrowing};

use super::verifier::ScanVerifier;

pub(crate) struct PointRead<'a> {
    pub(crate) verifier: &'a ScanVerifier<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

pub(crate) enum PointOutcome {
    Declined,
    Empty,
    Batch(ColumnBatch),
}

impl PointRead<'_> {
    pub(crate) async fn read(&self, bounds: TemporalBounds, iids: &BTreeSet<Iid>) -> Result<PointOutcome> {
        self.resolve_point_batch(bounds, iids).await
    }

    async fn resolve_point_batch(&self, bounds: TemporalBounds, iids: &BTreeSet<Iid>) -> Result<PointOutcome> {
        let scan = self.verifier.scan;
        let execution = self.verifier.execution;
        let request = crate::ScanRequest { database: &scan.table.name.database, scan, candidate_iids: None, snapshot: self.verifier.partition, storage: self.verifier.storage,
            bounds, memory: &execution.context.memory, current_time: execution.context.current_time,
            cancellation: &execution.context.cancellation, constants: self.verifier.constants,
            verifier: self.verifier, read: self.database };
        let pages = (iids.len() == 1 && !self.verifier.storage.shares_reads())
            .then(|| PointPages::new(scan));
        let mut resolved = crate::entity_history::table_point_rows_with_pages(&request, iids, pages.as_ref()).await?;
        if resolved.is_none() {
            if let Some(pages) = &pages { pages.clear(); }
            let indexes = execution.context.indexes_for(request.database, request.snapshot)?;
            if let Some(Narrowing::Rows(RowNarrowing::Points(rows))) = indexes.narrow(request, &IndexAsk::Points(iids)).await? {
                resolved = Some(rows);
            }
        }
        let Some(mut rows) = resolved else { return Ok(PointOutcome::Declined); };
        if rows.iter().any(|row| self.verifier.maybe_revoked(row)) { return Ok(PointOutcome::Declined); }
        // Every version older than a visible erased one is erased too, so a visible version at or below its iid's `t_e`
        // leaves the entity absent at this cut, whichever path resolved it.
        rows.retain(|row| !self.verifier.erased(row));
        if rows.is_empty() { return Ok(PointOutcome::Empty); }
        let mut batch = match self.verifier.gather_search_rows(scan, &rows, None, pages.as_ref()).await {
            Err(error) if error.is(AnomalyKind::ResourceExhausted) && pages.is_some() => {
                pages.as_ref().expect("point reuse is active").clear();
                self.verifier.gather_search_rows(scan, &rows, None, None).await?
            }
            result => result?,
        };
        if let Some(predicate) = scan.predicates.iter().cloned().reduce(|a, b| Expr::binary(rtdb_plan::BinaryOp::And, a, b)) {
            let schema = Schema::new(scan.columns.clone())?;
            let selection = rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &schema, &execution.expressions()).await?;
            batch = batch.select_predicate(&selection, &execution.context.memory)?;
        }
        Ok(if batch.len == 0 { PointOutcome::Empty } else { PointOutcome::Batch(batch) })
    }
}

