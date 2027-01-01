#[path = "trace_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trace_step;

mod cursor_metrics;

pub(crate) use self::cursor_metrics::CursorPull;
use self::cursor_metrics::CursorTiming;
use crate::operators::trace::OperatorCounter;
use std::sync::Arc;
use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{JoinPlanEvidence, PhysicalNode, PhysicalOperator};
use rtdb_observe::{SpanContext, TraceSpan, TraceValue, Tracer};
use rtdb_value::error::Result;
use crate::{QueryContext, analysis::AnalysisNode, context::operator_evidence_enabled};

pub(crate) struct QueryTrace {
    span: Box<dyn TraceSpan>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    spill: Arc<crate::operators::spill::SpillRegion>,
}
impl QueryTrace {
    /// A span names no statement text: its literals are row values, and an exported span outlives every erasure.
    pub fn start(context: &Arc<QueryContext>) -> Option<Self> {
        let tracer = context.tracing.query_tracer()?;
        let mut span = tracer.start(context.tracing.parent, "rtdb.query", &[])?;
        if let Some((name, _)) = &context.tracing.application_name { span.attribute("application.name", TraceValue::Text(name)); }
        Some(Self { span, memory: Arc::clone(&context.memory), spill: Arc::clone(&context.spill) })
    }
    pub fn context(&self) -> SpanContext { self.span.context() }
}
impl Drop for QueryTrace {
    fn drop(&mut self) {
        self.span.attribute("query.peak_memory_bytes", TraceValue::Unsigned(trace_step::peak(self.memory.peak_bytes())));
        self.span.attribute("query.spill_region_peak_bytes", TraceValue::Unsigned(self.spill.peak_bytes()));
    }
}

pub(crate) struct CursorTrace {
    tracer: Arc<dyn Tracer>, parent: SpanContext, name: String, kind: &'static str,
    span: Option<Box<dyn TraceSpan>>, started: bool, timing: CursorTiming,
    pages: bool, operator_memory: Option<Arc<rtdb_budget::memory::MemoryBudget>>, _reservation: Arc<MemoryReservation>,
    join_evidence: Option<JoinPlanEvidence>,
}
impl CursorTrace {
    pub fn new(context: &Arc<QueryContext>, kind: &'static str, name: &str, pages: bool) -> Option<Self> {
        let tracer = context.tracing.query_tracer()?.clone();
        let parent = context.tracing.parent?;
        let reservation = context.memory.reserve(trace_step::cursor_bytes(name.len())?).ok()?;
        Some(Self { tracer, parent, name: name.into(), kind, span: None, started: false, timing: CursorTiming::new(Arc::clone(context.catalog.monotonic())), pages,
            operator_memory: trace_step::operator_budget(context.operator_root.as_ref()).then(|| Arc::clone(&context.memory)), _reservation: reservation, join_evidence: None })
    }
    pub fn start(&mut self) {
        let (started, open) = trace_step::start_span(self.started);
        self.started = started;
        if open {
            self.span = self.tracer.start(Some(self.parent), &self.name, &[("cursor.type", TraceValue::Text(self.kind))]);
            if let Some((span, evidence)) = trace_step::attribute_target(self.span.as_mut(), self.join_evidence) {
                let side = trace_step::build_side(evidence.build_left, "left", "right");
                span.attribute("cursor.join.build_side", TraceValue::Text(side));
                span.attribute("cursor.join.build_reason", TraceValue::Text(evidence.reason.as_str()));
                let estimates = trace_step::estimates(evidence.build_rows, evidence.probe_rows);
                let keys = ["cursor.join.estimated_build_rows", "cursor.join.estimated_probe_rows"];
                for (key, estimate) in keys.into_iter().zip(estimates) {
                    if let Some(rows) = estimate { span.attribute(key, TraceValue::Unsigned(rows)); }
                }
            }
        }
    }
    pub fn pull(&self) -> CursorPull {
        self.timing.pull()
    }

    pub fn completed(&mut self, pull: CursorPull, rows: Option<usize>) {
        self.timing.completed(pull, rows);
    }
}
impl Drop for CursorTrace {
    fn drop(&mut self) {
        if let Some(span) = &mut self.span {
            self.timing.record_attributes(span.as_mut(), self.pages);
            if let Some(memory) = &self.operator_memory {
                OperatorCounter::PeakMemoryBytes.record(span.as_mut(), trace_step::peak(memory.peak_bytes()));
            }
        }
    }
}
pub(crate) fn operator_trace(physical: &PhysicalNode, context: &Arc<QueryContext>) -> Option<CursorTrace> {
    if !operator_evidence_enabled(context) { return None; }
    let kind = physical.operator().name();
    let extra = match physical.operator() { PhysicalOperator::Scan { scan, .. } => trace_step::scan_bytes(scan.table.name.table.schema.len(), scan.table.name.table.table.len()), _ => 0 };
    let _name = context.memory.reserve(trace_step::name_bytes(extra)).ok()?;
    let name = match physical.operator() { PhysicalOperator::Scan { scan, .. } => format!("query.cursor.scan.{}.{}", scan.table.name.table.schema, scan.table.name.table.table), _ => format!("query.cursor.{kind}") };
    let mut trace = CursorTrace::new(context, kind, &name, true)?;
    if let PhysicalOperator::Join { evidence, .. } = physical.operator() { trace.join_evidence = evidence; }
    Some(trace)
}
pub(crate) fn wrap_batches(
    input: rtdb_columnar::BoxBatchCursor,
    node: Option<Arc<AnalysisNode>>,
    physical: &PhysicalNode,
    context: &Arc<QueryContext>,
) -> rtdb_columnar::BoxBatchCursor {
    match operator_trace(physical, context) {
        Some(trace) => Box::new(TracedBatches { input: Some(input), node, trace }),
        None => input,
    }
}
struct TracedBatches {
    input: Option<rtdb_columnar::BoxBatchCursor>,
    node: Option<Arc<AnalysisNode>>,
    trace: CursorTrace,
}

impl TracedBatches {
    #[allow(clippy::expect_used, reason = "Only `drop` takes the input.")]
    fn input(&mut self) -> &mut rtdb_columnar::BoxBatchCursor {
        self.input.as_mut().expect("open traced cursor owns input")
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for TracedBatches {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        self.trace.start();
        let started = self.trace.pull();
        let result = self.input().next_batch().await;
        let rows = result.as_ref().map(|batch| batch.as_ref().map(|batch| batch.len));
        if let Some(rows) = trace_step::pull_rows(rows) { self.trace.completed(started, rows); }
        result
    }
    fn request_prefix(&mut self, rows: std::num::NonZeroUsize) { self.input().request_prefix(rows); }
    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.input().skip_complete_pages(rows)
    }
    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        self.input.as_ref().and_then(|input| input.remaining())
    }
}
impl Drop for TracedBatches {
    fn drop(&mut self) {
        self.input = None;
        if let Some((span, node)) = trace_step::attribute_target(self.trace.span.as_mut(), self.node.as_ref()) {
            node.write_trace_attributes(span.as_mut());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, ScalarId, Schema};
    use rtdb_observe::{SpanContext, Tracer};
    use rtdb_unit_store::cache::BufferPool;
    use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::timestamp::Timestamp};
    use tokio_util::sync::CancellationToken;
    use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};
    use rtdb_eval::parameters::BoundParameters;
    use rtdb_columnar::BoxBatchCursor;
    use crate::execution::Execution;
    use crate::operators::expression_execution::OuterRows;
    use crate::open_columns::build_columns;
    use crate::operators::EmittedRelation;
    use super::{CursorTrace, QueryTrace, operator_trace};
    use crate::context::operator_evidence_enabled;

    fn query_context() -> Arc<QueryContext> {
        let memory = MemoryBudget::new(1 << 24);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source))])).unwrap();
        QueryContext::new(catalog, memory, Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { list_batch_rows: 3, ..Default::default() }, &CancellationToken::new()).unwrap()
    }

    async fn open(relation: Arc<Relation>, context: Arc<QueryContext>) -> BoxBatchCursor {
        let memory = &context.memory;
        let parameters = Arc::new(BoundParameters::infer(vec![], memory).unwrap());
        let runtime = EmittedRelation::derive(relation, parameters.types(), memory).unwrap();
        let execution = Execution { parameters, outer: OuterRows::empty(memory).unwrap(), context, bindings: None, analysis: None };
        build_columns(runtime, execution).await.unwrap().unwrap()
    }

    fn field(id: u32, name: &str, scalar: ScalarType) -> Field {
        Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(scalar) }
    }

    #[tokio::test]
    async fn tracing_cursor_test_accumulates_only_supplied_pull_durations() {
        let context = query_context();
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(4, true, true).unwrap();
        let parent = tracer.start(None, "rtdb.query", &[]).unwrap();
        let context = context.traced(Some(tracer.clone()), Some(parent.context()));
        let mut trace = CursorTrace::new(&context, "output", "query.cursor.output", true).unwrap();
        trace.start();
        trace.timing.record_duration(Duration::from_millis(7), Some(3));
        trace.timing.record_duration(Duration::from_millis(5), None);
        drop(trace); drop(parent); tracer.close();
        let span = receiver.next().await.unwrap();
        let attributes: BTreeMap<_, _> = span.attributes().collect();
        assert_eq!(attributes["cursor.total_time_ms"], "12");
        assert_eq!(attributes["cursor.time_to_first_page_ms"], "7");
        assert_eq!(attributes["cursor.page_count"], "1"); assert_eq!(attributes["cursor.row_count"], "3");
    }

    #[test]
    fn query_tracing_disabled_with_a_parent_leaves_reservation_peak_at_zero() {
        let parent = SpanContext { trace_id: [1; 16], span_id: [1; 8] };
        let (tracer, _receiver) = rtdb_observe::recording::trace_recording(4, false, true).unwrap();
        let context = query_context().traced(Some(tracer), Some(parent));

        assert!(!operator_evidence_enabled(&context));
        assert!(operator_trace(&rtdb_plan::PhysicalNode::lower(Arc::new(Relation::unit())), &context).is_none());
        assert_eq!(context.memory.peak_bytes(), 0);
    }

    #[tokio::test]
    async fn finite_limit_reaches_the_source_through_tracing_analysis_and_projection() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use crate::operators::{BatchProject, batches::BatchLimit, expressions::retain_batch_state};
        use rtdb_columnar::{BatchCursor, ColumnBatch};

        struct Source(Arc<AtomicUsize>);

        #[async_trait::async_trait]
        impl BatchCursor for Source {
            fn request_prefix(&mut self, rows: std::num::NonZeroUsize) {
                assert_eq!(self.0.swap(rows.get(), Ordering::SeqCst), 0);
            }
            async fn next_batch(&mut self) -> rtdb_value::error::Result<Option<ColumnBatch>> { Ok(None) }
        }

        let (tracer, _receiver) = rtdb_observe::recording::trace_recording(32, true, true).unwrap();
        let context = query_context().traced(Some(tracer.clone()), None);
        let query = QueryTrace::start(&context).unwrap();
        let context = context.traced(Some(tracer.clone()), Some(query.context()));
        let physical = rtdb_plan::PhysicalNode::lower(Arc::new(Relation::unit()));
        let node = crate::analysis::AnalysisNode::new(&physical, &context).unwrap();
        let baseline = context.memory.used_bytes();
        for (offset, fetch, expected) in [(2, Some(4), 6), (0, Some(0), 0), (3, Some(0), 3), (2, None, 0), (u64::MAX, Some(1), 0)] {
            let request = Arc::new(AtomicUsize::new(0));
            let source = Box::new(Source(Arc::clone(&request)));
            let measured = crate::analysis::wrap_batches(source, Some(Arc::clone(&node)), &context);
            let traced = super::wrap_batches(measured, Some(Arc::clone(&node)), &physical, &context);
            let input = retain_batch_state(traced, context.memory.reserve(64).unwrap());
            let project = BatchProject::new(input, vec![0], Arc::clone(&context.memory));
            let mut cursor = BatchLimit::new(Box::new(project), offset, fetch, context.clone());
            assert_eq!(request.load(Ordering::SeqCst), expected);
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(cursor);
            assert_eq!(context.memory.used_bytes(), baseline);
        }
        drop(query);
        tracer.close();
    }

    #[tokio::test]
    async fn trace_preserves_skipping_whole_series_pages() {
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(8, true, false).unwrap();
        let context = query_context().traced(Some(tracer.clone()), None);
        let query = QueryTrace::start(&context).unwrap();
        let context = context.traced(Some(tracer.clone()), Some(query.context()));
        let int = |value| Expr::Literal(Value::I64(value));
        let args = vec![int(1), int(10), int(1), Expr::Literal(Value::Bool(false))];
        let expr = Expr::call(ScalarId::GenerateSeries, args).unwrap();
        let element = field(0, "n", ScalarType::I64);
        let list = Arc::new(Relation::new(Schema::new(vec![element.clone()]).unwrap(), RelationNode::List { expr, element, page_rows: None }).unwrap());
        let limit = Arc::new(list.limit(Some(int(4)), Some(int(1))).unwrap());
        let mut cursor = open(limit, context).await;

        let batch = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.len, 1);
        assert_eq!(batch.columns[0].value(0).unwrap(), Value::I64(5));
        drop((cursor, query));
        tracer.close();

        let mut pulled_pages = None;
        while let Some(span) = receiver.next().await {
            if span.name == "query.cursor.list" {
                pulled_pages = span.attributes().find(|(name, _)| *name == "cursor.page_count").map(|(_, value)| value.parse::<u64>().unwrap());
            }
        }
        assert_eq!(pulled_pages, Some(1));
    }

    #[tokio::test]
    async fn query_trace_reports_spill_region_peak_after_files_close() {
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(4, true, false).unwrap();
        let context = query_context().traced(Some(tracer.clone()), None);
        let query = QueryTrace::start(&context).unwrap();
        let mut writer = context.spill.create(&context.memory).await.unwrap();
        writer.write_frame(b"spill".to_vec()).await.unwrap();
        let framed_bytes = writer.plaintext_bytes().unwrap();
        let file = writer.finish().await.unwrap();
        let stored_bytes = context.spill_bytes();
        assert!(stored_bytes > framed_bytes);
        drop(file);
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        drop(query);
        tracer.close();

        let span = receiver.next().await.unwrap();
        let attributes: BTreeMap<_, _> = span.attributes().collect();
        assert_eq!(attributes["query.spill_region_peak_bytes"].parse::<u64>().unwrap(), stored_bytes);
    }

    #[tokio::test]
    async fn plain_explain_retains_its_report_and_its_span_names_no_statement_text() {
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(8, true, false).unwrap();
        let context = query_context().traced(Some(tracer.clone()), None);
        let mut cursor = {
            let relation = Arc::new(Relation::unit()).project(vec![
                NamedExpr { field: field(0, "n", ScalarType::I64), expr: Expr::Literal(Value::I64(1)) },
            ]).unwrap();
            let prepared = rtdb_plan::PreparedStatement {
                statement: rtdb_plan::Statement::Explain { relation: Arc::new(relation), mode: rtdb_plan::ExplainMode::Plan },
                parameter_types: BTreeMap::new(),
                source: "EXPLAIN SELECT 1 AS n /* prepared */".into(),
                notices: Vec::new(),
                settings: Default::default(),
            };
            let query = crate::PreparedQuery::from_prepared(prepared, &context.memory).unwrap();
            query.execute(Arc::clone(&context), vec![]).await.unwrap()
        };
        assert!(cursor.next_batch().await.unwrap().is_some());
        drop(cursor);
        tracer.close();

        let span = receiver.next().await.unwrap();
        assert_eq!(span.name, "rtdb.query");
        let attributes: BTreeMap<_, _> = span.attributes().collect();
        assert!(attributes.values().all(|value| !value.contains("SELECT")), "{attributes:?}");
        assert!(receiver.next().await.is_none());
        assert_eq!(context.memory.used_bytes(), 0);
    }
}
