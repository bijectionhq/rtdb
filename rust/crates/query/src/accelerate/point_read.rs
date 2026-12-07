use std::collections::BTreeSet;

use rtdb_observe::storage_trace::{self, QueryStage, StorageTrace};
use rtdb_plan::{Expr, Schema};
use rtdb_columnar::ColumnBatch;
use rtdb_query_scan::PointPages;
use rtdb_value::{error::{AnomalyKind, Result}, id::Iid, time::TemporalBounds};

use crate::{DatabaseSnapshot, IndexAsk, Narrowing, RowNarrowing, point_trace::{self, PointSample}};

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
        let context = &self.verifier.execution.context;
        let trace = storage_trace::trace();
        let point_observer = trace.filter(|trace| {
            iids.len() == 1 && trace.point_selects_application(context.tracing.application_name.as_ref().map(|(name, _)| name.as_ref()))
        });
        let sample = point_observer.map(PointSample::start);
        let point = self.resolve_point_batch(bounds, iids, point_observer);
        let result = if let Some(trace) = trace.filter(|trace| trace.authority_enabled()) {
            let started_ns = trace.point_now_ns();
            let (result, execution_wait_ns) = point_trace::observe_scheduling(Arc::clone(self.verifier.storage.monotonic()), point).await;
            trace.point_execution(started_ns, trace.point_now_ns(), execution_wait_ns);
            result
        } else {
            point.await
        };
        if let Some(sample) = sample { sample.finish(QueryStage::Point); }
        result
    }

    async fn resolve_point_batch(&self, bounds: TemporalBounds, iids: &BTreeSet<Iid>,
        trace: Option<&'static dyn StorageTrace>) -> Result<PointOutcome> {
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
        let gather = trace.map(PointSample::start);
        let mut batch = match self.verifier.gather_search_rows(scan, &rows, None, pages.as_ref()).await {
            Err(error) if error.is(AnomalyKind::ResourceExhausted) && pages.is_some() => {
                pages.as_ref().expect("point reuse is active").clear();
                self.verifier.gather_search_rows(scan, &rows, None, None).await?
            }
            result => result?,
        };
        if let Some(gather) = gather { gather.finish(QueryStage::Gather); }
        if let Some(predicate) = scan.predicates.iter().cloned().reduce(|a, b| Expr::binary(rtdb_plan::BinaryOp::And, a, b)) {
            let schema = Schema::new(scan.columns.clone())?;
            let selection = rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &schema, &execution.expressions()).await?;
            batch = batch.select_predicate(&selection, &execution.context.memory)?;
        }
        Ok(if batch.len == 0 { PointOutcome::Empty } else { PointOutcome::Batch(batch) })
    }
}

