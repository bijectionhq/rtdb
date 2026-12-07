use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::Duration};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_effects::Monotonic;
use rtdb_observe::{TraceSpan, TraceValue};
use rtdb_plan::{PhysicalNode, PhysicalOperator, ScanPath, TableSource};
use rtdb_query_operators::trace::{OperatorCounter, OperatorFlag, OperatorObservation};
use rtdb_query_scan::{JoinFilterBuild, JoinFilterHeaders, JoinFilterObservation, OrderedScanCounts, OrderedScanMode, ScanCounts, ScanObservation};
use rtdb_value::{error::Result, id::Keyword, logical::TimeUnit, ordered::StructFields, value::Value};

use crate::{QueryContext, invalid};

#[derive(Clone, Copy, Default)]
enum OpenedScanPath {
    #[default]
    Unopened,
    Path(ScanPath),
    Mixed,
}

impl OpenedScanPath {
    fn record(&mut self, path: ScanPath) {
        *self = match *self {
            Self::Unopened => Self::Path(path),
            Self::Path(previous) if previous == path => Self::Path(path),
            Self::Path(_) | Self::Mixed => Self::Mixed,
        };
    }

    fn value(self) -> Value {
        match self {
            Self::Unopened => Value::Null,
            Self::Path(path) => Value::Utf8(path.name().into()),
            Self::Mixed => Value::Utf8("mixed".into()),
        }
    }
}

struct MeasuredPushdowns {
    value: Value,
    _reservation: Arc<MemoryReservation>,
}

struct JoinFilterTotals {
    build: JoinFilterBuild,
    headers: JoinFilterHeaders,
}

struct ScanState {
    database: String,
    source: String,
    counts: ScanCounts,
    scan_path: OpenedScanPath,
    restoring_indexes: u64,
    ordered: Option<OrderedScanCounts>,
    join_filter: Option<JoinFilterTotals>,
}

impl ScanState {
    fn new(database: String, source: String) -> Self {
        Self {
            database,
            source,
            counts: ScanCounts::default(),
            scan_path: OpenedScanPath::Unopened,
            restoring_indexes: 0,
            ordered: None,
            join_filter: None,
        }
    }
}

#[derive(Default)]
struct OperatorState {
    counters: BTreeMap<OperatorCounter, u64>,
    flags: BTreeMap<OperatorFlag, bool>,
}

enum NodeKind {
    Scan(ScanState),
    Operator(OperatorState),
}

struct Counts {
    peak_memory: usize,
    total: Duration,
    first: Option<Duration>,
    pages: i32,
    rows: i64,
    pushdowns: Option<MeasuredPushdowns>,
    kind: NodeKind,
}

impl Counts {
    fn new(kind: NodeKind) -> Self {
        Self {
            peak_memory: 0,
            total: Duration::ZERO,
            first: None,
            pages: 0,
            rows: 0,
            pushdowns: None,
            kind,
        }
    }
}

/// Per-node Monitor Object implementing [`ScanObservation`] and [`OperatorObservation`], rendering
/// `EXPLAIN ANALYZE` rows and writing node [`TraceSpan`] attributes at node end.
pub(crate) struct AnalysisNode {
    op: &'static str,
    observe_trace: bool,
    counts: Arc<Mutex<Counts>>,
    children: Vec<Arc<Self>>,
    _reservation: Arc<MemoryReservation>,
}

struct NodeJoinFilterObservation {
    counts: Arc<Mutex<Counts>>,
}

impl JoinFilterObservation for NodeJoinFilterObservation {
    fn record_headers(&self, delta: JoinFilterHeaders) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Scan(scan) = &mut counts.kind
            && let Some(totals) = &mut scan.join_filter
        {
            totals.headers.add(delta);
        }
    }
}

impl AnalysisNode {
    fn observe(&self, elapsed: Duration, rows: Option<usize>, peak_memory: usize) -> Result<()> {
        let mut counts = self.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?;
        counts.peak_memory = counts.peak_memory.max(peak_memory);
        counts.total = counts.total.saturating_add(elapsed);
        if let Some(rows) = rows {
            counts.first.get_or_insert(elapsed);
            counts.pages = counts.pages.wrapping_add(1);
            counts.rows = counts.rows.wrapping_add(rows as i64);
        }
        Ok(())
    }

    /// Records one call of a filter fused into the operator above it. A fused stage holds no memory of its own apart
    /// from its operator's, so it reports no peak rather than the query's.
    pub fn observe_stage(&self, elapsed: Duration, rows: Option<usize>) -> Result<()> {
        self.observe(elapsed, rows, 0)
    }

    pub fn new(physical: &PhysicalNode, context: &Arc<QueryContext>) -> Result<Arc<Self>> {
        let observe_trace = crate::trace::operator_evidence_enabled(context);
        let reservation = context.memory.reserve(bound(physical)?)?;
        Self::build(physical, observe_trace, &reservation)
    }

    /// Creates a standalone node for a single operator/scan when invoked outside `PreparedQuery`.
    pub fn single(physical: &PhysicalNode, context: &Arc<QueryContext>) -> Result<Arc<Self>> {
        let observe_trace = crate::trace::operator_evidence_enabled(context);
        let reservation = context.memory.reserve(node_bound(physical)?)?;
        let kind = node_kind(physical);
        Ok(Arc::new(Self {
            op: physical.operator().name(),
            observe_trace,
            counts: Arc::new(Mutex::new(Counts::new(kind))),
            children: Vec::new(),
            _reservation: reservation,
        }))
    }

    #[cfg(test)]
    pub(crate) fn scan_for_test(database: &str, source: &str, observe_trace: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<Self> {
        let reservation = memory.reserve(0).expect("zero reservation for test observation");
        Arc::new(Self {
            op: "scan",
            observe_trace,
            counts: Arc::new(Mutex::new(Counts::new(NodeKind::Scan(ScanState::new(database.into(), source.into()))))),
            children: Vec::new(),
            _reservation: reservation,
        })
    }

    #[cfg(test)]
    pub(crate) fn scan_counts(&self) -> ScanCounts {
        let counts = self.counts.lock().expect("analysis lock");
        match &counts.kind {
            NodeKind::Scan(scan) => scan.counts,
            NodeKind::Operator(_) => ScanCounts::default(),
        }
    }

    fn build(physical: &PhysicalNode, observe_trace: bool, reservation: &Arc<MemoryReservation>) -> Result<Arc<Self>> {
        let kind = node_kind(physical);
        let children = physical.children().iter().map(|child| Self::build(child, observe_trace, reservation)).collect::<Result<_>>()?;
        Ok(Arc::new(Self {
            op: physical.operator().name(),
            observe_trace,
            counts: Arc::new(Mutex::new(Counts::new(kind))),
            children,
            _reservation: Arc::clone(reservation),
        }))
    }

    pub fn child(&self, index: usize) -> Option<Arc<Self>> {
        self.children.get(index).cloned()
    }

    pub(crate) fn record_scan_path(&self, path: ScanPath) -> Result<()> {
        let mut counts = self.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?;
        if let NodeKind::Scan(scan) = &mut counts.kind {
            scan.scan_path.record(path);
        }
        Ok(())
    }

    pub fn set_pushdowns(&self, pushdowns: &rtdb_query_operators::join_filters::Pushdowns, fields: &[rtdb_plan::Field], canonical_entity_iids: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        let reservation = memory.reserve(pushdowns.description_bound(fields)?)?;
        let value = pushdowns.describe(fields, canonical_entity_iids)?;
        self.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?.pushdowns = Some(MeasuredPushdowns { value, _reservation: reservation });
        Ok(())
    }

    pub(crate) fn write_trace_attributes(&self, span: &mut dyn TraceSpan) {
        let Ok(counts) = self.counts.lock() else { return };
        match &counts.kind {
            NodeKind::Scan(scan) => {
                if let Some(ordered) = scan.ordered
                    && ordered.seek
                {
                    span.attribute("scan_ordered_seek", TraceValue::Boolean(true));
                    match ordered.mode {
                        Some(OrderedScanMode::Covered) => {
                            span.attribute("scan_ordered_covered", TraceValue::Boolean(true));
                            span.attribute("scan_ordered_sliced_rows", TraceValue::Unsigned(ordered.sliced_rows));
                            span.attribute("scan_ordered_gathered_rows", TraceValue::Unsigned(ordered.gathered_rows));
                        }
                        Some(OrderedScanMode::PayloadBatches) => {
                            span.attribute("scan_ordered_payload_batches", TraceValue::Boolean(true));
                        }
                        None => {}
                    }
                    return;
                }
                span.attribute("scan_db", TraceValue::Text(&scan.database));
                span.attribute("scan_source", TraceValue::Text(&scan.source));
                if scan.restoring_indexes != 0 {
                    span.attribute("scan_restoring_indexes", TraceValue::Unsigned(scan.restoring_indexes));
                }
                if self.observe_trace {
                    span.attribute("cursor.scan.decoded_bytes", TraceValue::Unsigned(scan.counts.decoded_bytes));
                    span.attribute("cursor.scan.gathered_bytes", TraceValue::Unsigned(scan.counts.gathered_bytes));
                    span.attribute("cursor.scan.selected_rows", TraceValue::Unsigned(scan.counts.selected_rows));
                }
                for (name, value) in [
                    ("scan_files_pruned", scan.counts.files_pruned),
                    ("scan_files_used", scan.counts.files_used),
                    ("scan_pages_pruned", scan.counts.pages_pruned),
                    ("scan_pages_used", scan.counts.pages_used),
                    ("scan_rows_read", scan.counts.rows_read),
                ] {
                    span.attribute(name, TraceValue::Unsigned(value));
                }
                if let Some(totals) = &scan.join_filter {
                    span.attribute("cursor.join_filter.build_distinct_keys", TraceValue::Unsigned(totals.build.distinct_keys));
                    span.attribute("cursor.join_filter.build_distinct_keys_complete", TraceValue::Unsigned(u64::from(totals.build.complete)));
                    span.attribute("cursor.join_filter.admitted_iids", TraceValue::Unsigned(totals.build.admitted));
                    if totals.build.admitted != 0 {
                        span.attribute("cursor.join_filter.checked_headers", TraceValue::Unsigned(totals.headers.checked));
                        span.attribute("cursor.join_filter.rejected_headers", TraceValue::Unsigned(totals.headers.rejected));
                    }
                }
            }
            NodeKind::Operator(op) => {
                for (&counter, &value) in &op.counters {
                    counter.record(span, value);
                }
                for (&flag, &value) in &op.flags {
                    flag.record(span, value);
                }
            }
        }
    }

    pub fn rows(&self, peak: usize) -> Result<Vec<Vec<Value>>> {
        let mut rows = Vec::new();
        self.append_rows(0, peak, &mut rows)?;
        Ok(rows)
    }

    fn append_rows(&self, depth: usize, peak: usize, rows: &mut Vec<Vec<Value>>) -> Result<()> {
        let mut counts = self.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?;
        let child_time = self.children.iter().try_fold(0i64, |sum, child| {
            let counts = child.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?;
            Ok::<_, rtdb_value::error::Anomaly>(sum.saturating_add(micros(counts.total)))
        })?;
        let attributes = match &counts.kind {
            NodeKind::Operator(_) => Value::Null,
            NodeKind::Scan(scan) => Value::Struct(StructFields::from([
                ("scan_db".into(), Value::Utf8(scan.database.clone())),
                ("scan_source".into(), Value::Utf8(scan.source.clone())),
                ("scan_access_path".into(), scan.scan_path.value()),
                ("scan_files_pruned".into(), integer(scan.counts.files_pruned)),
                ("scan_files_used".into(), integer(scan.counts.files_used)),
                ("scan_pages_pruned".into(), integer(scan.counts.pages_pruned)),
                ("scan_pages_used".into(), integer(scan.counts.pages_used)),
                ("scan_rows_read".into(), integer(scan.counts.rows_read)),
            ])),
        };
        rows.push(vec![
            Value::Utf8(format!("{}->", "  ".repeat(depth))),
            Value::Keyword(Keyword::from_name(self.op)),
            attributes,
            duration(micros(counts.total)),
            duration(micros(counts.total).saturating_sub(child_time)),
            counts.first.map_or(Value::Null, |time| duration(micros(time))),
            Value::I64(i64::from(counts.pages)),
            Value::I64(counts.rows),
            counts.pushdowns.take().map_or(Value::Null, |pushdowns| pushdowns.value),
            integer(counts.peak_memory as u64),
            integer(peak as u64),
        ]);
        drop(counts);
        for child in &self.children {
            child.append_rows(depth + 1, peak, rows)?;
        }
        Ok(())
    }

    pub fn output_bound(&self) -> Result<usize> {
        self.output_bound_at(0)
    }

    fn output_bound_at(&self, depth: usize) -> Result<usize> {
        let counts = self.counts.lock().map_err(|_| invalid("analysis-state", "Analysis counters were poisoned"))?;
        let own = match &counts.kind {
            NodeKind::Operator(_) => 8192,
            NodeKind::Scan(scan) => 8192usize
                .checked_add(scan.database.len())
                .and_then(|n| n.checked_add(scan.source.len()))
                .ok_or_else(size_error)?,
        };
        let pushdowns = counts.pushdowns.as_ref().map(|value| value.value.retained_bytes()).transpose()?.unwrap_or(0);
        drop(counts);
        let own = own
            .checked_add(depth.checked_mul(4).ok_or_else(size_error)?)
            .and_then(|bytes| bytes.checked_add(pushdowns))
            .ok_or_else(size_error)?;
        self.children.iter().try_fold(own, |bytes, child| {
            bytes.checked_add(child.output_bound_at(depth.checked_add(1).ok_or_else(size_error)?)?).ok_or_else(size_error)
        })
    }
}

impl ScanObservation for AnalysisNode {
    fn observes_projection(&self) -> bool {
        self.observe_trace
    }

    fn record_scan(&self, delta: ScanCounts) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Scan(scan) = &mut counts.kind {
            scan.counts.add(delta);
        }
    }

    fn record_join_filter_build(&self, build: JoinFilterBuild) -> Option<Arc<dyn JoinFilterObservation>> {
        let Ok(mut counts) = self.counts.lock() else { return None };
        let NodeKind::Scan(scan) = &mut counts.kind else { return None };
        match &mut scan.join_filter {
            Some(totals) => totals.build.add(build),
            None => scan.join_filter = Some(JoinFilterTotals { build, headers: JoinFilterHeaders::default() }),
        }
        drop(counts);
        (build.admitted != 0).then(|| Arc::new(NodeJoinFilterObservation { counts: Arc::clone(&self.counts) }) as Arc<dyn JoinFilterObservation>)
    }

    fn record_restoring_indexes(&self, count: u64) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Scan(scan) = &mut counts.kind {
            scan.restoring_indexes = scan.restoring_indexes.saturating_add(count);
        }
    }

    fn record_ordered(&self, delta: OrderedScanCounts) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Scan(scan) = &mut counts.kind {
            scan.ordered.get_or_insert_with(OrderedScanCounts::default).add(delta);
        }
    }
}

impl OperatorObservation for AnalysisNode {
    fn observe_stage(&self, elapsed: Duration, rows: Option<usize>) -> Result<()> {
        AnalysisNode::observe_stage(self, elapsed, rows)
    }

    fn add_counter(&self, counter: OperatorCounter, delta: u64) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Operator(op) = &mut counts.kind {
            let entry = op.counters.entry(counter).or_insert(0);
            *entry = entry.saturating_add(delta);
        }
    }

    fn set_max_counter(&self, counter: OperatorCounter, value: u64) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Operator(op) = &mut counts.kind {
            let entry = op.counters.entry(counter).or_insert(0);
            *entry = (*entry).max(value);
        }
    }

    fn set_value(&self, counter: OperatorCounter, value: u64) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Operator(op) = &mut counts.kind {
            op.counters.insert(counter, value);
        }
    }

    fn set_flag(&self, flag: OperatorFlag, value: bool) {
        let Ok(mut counts) = self.counts.lock() else { return };
        if let NodeKind::Operator(op) = &mut counts.kind {
            let entry = op.flags.entry(flag).or_insert(false);
            *entry |= value;
        }
    }
}

fn node_kind(physical: &PhysicalNode) -> NodeKind {
    match physical.operator() {
        PhysicalOperator::Scan { scan, source, .. }
            if matches!(source, TableSource::Stored | TableSource::Transactions) =>
        {
            NodeKind::Scan(ScanState::new(
                scan.table.name.database.clone(),
                format!("{}.{}", scan.table.name.table.schema, scan.table.name.table.table),
            ))
        }
        _ => NodeKind::Operator(OperatorState::default()),
    }
}

fn node_bound(physical: &PhysicalNode) -> Result<usize> {
    match physical.operator() {
        PhysicalOperator::Scan { scan, .. } => 4096usize
            .checked_add(scan.table.name.database.len())
            .and_then(|n| n.checked_add(scan.table.name.table.schema.len()))
            .and_then(|n| n.checked_add(scan.table.name.table.table.len()))
            .ok_or_else(size_error),
        _ => Ok(4096),
    }
}

fn bound(physical: &PhysicalNode) -> Result<usize> {
    let own = node_bound(physical)?;
    physical.children().iter().try_fold(own, |bytes, child| bytes.checked_add(bound(child)?).ok_or_else(size_error))
}

fn size_error() -> rtdb_value::error::Anomaly { invalid("analysis-size", "Analysis metadata exceeds addressable memory") }
fn micros(value: Duration) -> i64 { value.as_micros().min(i64::MAX as u128) as i64 }
fn integer(value: u64) -> Value { Value::I64(value.min(i64::MAX as u64) as i64) }
fn duration(value: i64) -> Value { Value::Duration { value, unit: TimeUnit::Microsecond } }

pub(crate) fn wrap_batches(input: rtdb_columnar::BoxBatchCursor, node: Option<Arc<AnalysisNode>>, context: &QueryContext) -> rtdb_columnar::BoxBatchCursor {
    match node {
        Some(node) => Box::new(MeasuredBatches { input, node, memory: Arc::clone(&context.memory), monotonic: Arc::clone(context.catalog.monotonic()) }),
        None => input,
    }
}

struct MeasuredBatches {
    input: rtdb_columnar::BoxBatchCursor,
    node: Arc<AnalysisNode>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    monotonic: Arc<dyn Monotonic>,
}

#[async_trait]
impl rtdb_columnar::BatchCursor for MeasuredBatches {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let started = self.monotonic.now();
        let result = self.input.next_batch().await;
        self.node.observe(
            self.monotonic.now().saturating_duration_since(started),
            result.as_ref().ok().and_then(|batch| batch.as_ref()).map(|batch| batch.len),
            self.memory.peak_bytes(),
        )?;
        result
    }
    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.input.skip_complete_pages(rows)
    }
    fn remaining(&self) -> Option<rtdb_value::order::OrderBound> {
        self.input.remaining()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_observe::SpanContext;

    #[derive(Default)]
    struct RecordingSpan(BTreeMap<String, String>);

    impl TraceSpan for RecordingSpan {
        fn context(&self) -> SpanContext { SpanContext { trace_id: [0; 16], span_id: [0; 8] } }
        fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
            let rendered = match value {
                TraceValue::Text(v) => v.to_owned(),
                TraceValue::Unsigned(v) => v.to_string(),
                TraceValue::Boolean(v) => v.to_string(),
            };
            self.0.insert(name.to_owned(), rendered);
        }
    }

    #[test]
    fn scan_analysis_node_sums_deltas_and_folds_join_filter_across_opens() {
        let memory = MemoryBudget::new(1 << 20);
        let node = AnalysisNode::scan_for_test("xtdb", "public.docs", true, &memory);

        // First open under Apply: build admits 0 iids -> no JoinFilterObservation handle returned.
        assert!(node.record_join_filter_build(JoinFilterBuild { distinct_keys: 4, complete: true, admitted: 0 }).is_none());
        node.record_scan(ScanCounts { files_used: 1, pages_used: 2, rows_read: 5, decoded_bytes: 100, ..Default::default() });

        let mut span_before = RecordingSpan::default();
        node.write_trace_attributes(&mut span_before);
        assert_eq!(span_before.0["cursor.join_filter.build_distinct_keys"], "4");
        assert_eq!(span_before.0["cursor.join_filter.build_distinct_keys_complete"], "1");
        assert_eq!(span_before.0["cursor.join_filter.admitted_iids"], "0");
        assert!(!span_before.0.contains_key("cursor.join_filter.checked_headers"));
        assert!(!span_before.0.contains_key("cursor.join_filter.rejected_headers"));

        // Second open under Apply: build admits 2 iids, incomplete -> handle returned and headers folded.
        let handle = node.record_join_filter_build(JoinFilterBuild { distinct_keys: 3, complete: false, admitted: 2 })
            .expect("admitted > 0 returns header handle");
        handle.record_headers(JoinFilterHeaders { checked: 10, rejected: 7 });
        handle.record_headers(JoinFilterHeaders { checked: 4, rejected: 1 });
        node.record_scan(ScanCounts { files_used: 1, pages_pruned: 3, pages_used: 1, rows_read: 6, gathered_bytes: 50, selected_rows: 2, ..Default::default() });

        let mut span = RecordingSpan::default();
        node.write_trace_attributes(&mut span);
        assert_eq!(span.0["scan_files_used"], "2");
        assert_eq!(span.0["scan_pages_pruned"], "3");
        assert_eq!(span.0["scan_pages_used"], "3");
        assert_eq!(span.0["scan_rows_read"], "11");
        assert_eq!(span.0["cursor.scan.decoded_bytes"], "100");
        assert_eq!(span.0["cursor.scan.gathered_bytes"], "50");
        assert_eq!(span.0["cursor.scan.selected_rows"], "2");
        assert_eq!(span.0["cursor.join_filter.build_distinct_keys"], "7");
        assert_eq!(span.0["cursor.join_filter.build_distinct_keys_complete"], "0");
        assert_eq!(span.0["cursor.join_filter.admitted_iids"], "2");
        assert_eq!(span.0["cursor.join_filter.checked_headers"], "14");
        assert_eq!(span.0["cursor.join_filter.rejected_headers"], "8");
    }
}
