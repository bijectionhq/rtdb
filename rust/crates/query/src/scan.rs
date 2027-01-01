use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch};
use rtdb_eval::Parameters;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{BinaryOp, Expr, Scan, Schema, TemporalFilter, UnaryOp};
use crate::operators::{Predicates, expressions::{BatchFilter, admitted_predicate_selection}};
use rtdb_query_scan::{
    PartitionFilter, TextPredicate, PartitionNarrowing, PartitionRead, PartitionScan,
    ScanEvaluator, ScanFragment, ScanParts, ScanPolicy,
    basis::ScanBasis,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::Result, time::TemporalBounds, timestamp::Timestamp}, rtdb_storage_encoding::{logical::TimeUnit, value::Value}};

use crate::{QueryContext, execution::Execution, invalid};

pub(crate) mod open;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_step;

use filter_step::{
    Pushable, Term, after, filter_bytes, goes_unfiltered, is_open_bound, is_testable, is_total_instant, may_push, narrows, unseen, with_file,
};

#[cfg(test)]
use rtdb_query_scan::ScanPart;

pub(crate) struct ScanFilter {
    schema: Schema,
    compiled: rtdb_eval::Program,
    text: Option<TextPredicate>,
    _reservation: Arc<MemoryReservation>,
}

impl ScanFilter {
    fn new(
        input: &Schema, predicate: &Expr, legacy_range: bool, parameters: Parameters<'_>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if rtdb_buggify::buggify!("query.scan.disable_filter_pushdown", 120_000) {
            return Ok(None);
        }
        let held = Self::pushable(input, predicate, legacy_range, parameters);
        let text = TextPredicate::bind(predicate);
        if !may_push(held, text.is_some()) { return Ok(None); }
        let Some(schema) = Self::tested_columns(input, predicate, held)? else { return Ok(None); };
        Self::reserved(schema, predicate, text, held, memory)
    }

    /// The reasons to push the predicate down that all its terms leave.
    fn pushable(input: &Schema, predicate: &Expr, takes_ranges: bool, parameters: Parameters<'_>) -> Pushable {
        let mut held = unseen(takes_ranges, matches!(predicate, Expr::Binary { .. } | Expr::Between { .. }));
        predicate.visit(&mut |expr| held = after(held, Self::term(input, expr, parameters)));
        held
    }

    /// Admission must never force decoding a parameter that no row may ask for.
    fn known_operand<'a>(expr: &'a Expr, parameters: Parameters<'a>) -> Option<&'a Value> {
        match expr {
            Expr::Literal(value) => Some(value),
            Expr::Parameter { index, .. } => parameters.known(*index),
            _ => None,
        }
    }

    fn term(input: &Schema, expr: &Expr, parameters: Parameters<'_>) -> Term {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
        match expr {
            Expr::Between { symmetric: false, .. }
                | Expr::Binary { op: BinaryOp::And | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq, .. } => Term::Ranges,
            Expr::Column { data_type, .. } => Term::Operand { typed: true, total: Self::total_scalar(data_type) },
            Expr::Literal(value) => Term::Operand { typed: true, total: Self::total_literal(value) },
            Expr::Parameter { data_type, .. } =>
                Term::Operand { typed: *data_type != LogicalType::Nothing, total: Self::total_scalar(data_type) },
            Expr::In { expr, values, .. } if matches!(expr.as_ref(), Expr::Column { .. })
                && values.iter().all(|item| Self::known_operand(item, parameters).is_some_and(Self::total_literal)) => Term::Decides,
            Expr::Like { expr, pattern, escape: None, .. } if matches!(Self::known_operand(pattern, parameters), Some(Value::Utf8(_)))
                && expr.direct_column_id().and_then(|id| input.get(id)).is_some_and(|field| {
                    matches!(crate::operators::without_nullability(&field.data_type), LogicalType::Scalar(ScalarType::Utf8))
                }) => Term::Decides,
            Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Or, .. }
                | Expr::Unary { op: UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull, .. } => Term::Decides,
            _ => Term::Other,
        }
    }

    /// The columns that the predicate reads, or none where it reads all of them, none, or one that it cannot be tested on.
    fn tested_columns(input: &Schema, predicate: &Expr, held: Pushable) -> Result<Option<Schema>> {
        let referenced = predicate.referenced_columns();
        if !narrows(referenced.len(), input.len()) { return Ok(None); }
        let schema = Schema::new(input.fields().iter()
            .filter(|field| referenced.contains(&field.id)).cloned().collect())?;
        let total = schema.fields().iter().all(|field| Self::total_scalar(&field.data_type));
        Ok(is_testable(schema.len(), referenced.len(), held.ranged, total).then_some(schema))
    }

    /// The filter with its memory. Without memory a filter outside of a range is left out.
    fn reserved(
        schema: Schema, predicate: &Expr, text: Option<TextPredicate>, held: Pushable, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let compiled = rtdb_eval::Program::bind_builtin(predicate, &schema)?;
        let expression = rtdb_plan::expression_allocation_bound(predicate)?;
        let bytes = filter_bytes(rtdb_plan::schema_allocation_bound(&schema)?, compiled.retained_bytes()?, expression, size_of::<Self>())
            .ok_or_else(|| invalid(crate::errors::SCAN_FILTER_SIZE, "Scan predicate exceeds addressable memory"))?;
        let reservation = match memory.reserve(bytes) {
            Err(error) if goes_unfiltered(held.ranged, error.is_memory_exhausted()) => return Ok(None),
            result => result?,
        };
        Ok(Some(Self { schema, compiled, text, _reservation: reservation }))
    }

    /// Whether no comparison with the literal can fail.
    fn total_literal(value: &Value) -> bool {
        match value {
            Value::Null | Value::Bool(_) | Value::Utf8(_) | Value::I8(_) | Value::I16(_)
                | Value::I32(_) | Value::I64(_) | Value::F16(_) | Value::F32(_) | Value::F64(_) => true,
            Value::Timestamp { unit, timezone, .. } =>
                is_total_instant(*unit == TimeUnit::Microsecond, timezone.as_deref() == Some("UTC")),
            _ => false,
        }
    }

    fn total_scalar(data_type: &rtdb_storage_encoding::logical::LogicalType) -> bool {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
        match data_type {
            LogicalType::Null => true,
            LogicalType::Maybe(inner) => Self::total_scalar(inner),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) =>
                is_total_instant(*unit == TimeUnit::Microsecond, timezone.as_deref() == Some("UTC")),
            LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::Bool | ScalarType::Utf8
                | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                | ScalarType::F16 | ScalarType::F32 | ScalarType::F64),
            _ => false,
        }
    }
}

/// The bytes of persisted tries the snapshot's database holds across its tables.
fn persisted_bytes(snapshot: &Snapshot) -> u64 {
    let catalog = snapshot.trie_catalog();
    catalog.tables().flat_map(|table| catalog.iter_tries(table))
        .fold(0, |total, trie| with_file(total, trie.data_file_size))
}

/// `fragmenter` is held until the first pull dispatches the fragments.
pub(crate) struct ScanCursor {
    parts: ScanParts<Execution>,
    _reservation: Arc<MemoryReservation>,
    _scan_permit: Option<rtdb_budget::traffic_lane::LanePermit>,
}
pub(crate) fn bind_partition(snapshot: Snapshot, storage: Arc<BufferPool>, scan: Scan, execution: Execution,
    bounds: TemporalBounds) -> Result<PartitionRead<Execution>> {
    let context = &execution.context;
    let database = &scan.table.name.database;
    let basis = context.catalog.database(database)?.for_window(bounds.system_time.upper())?;
    let policy = ScanPolicy {
        basis,
        range_event_positions: false,
        bypass_temporal_pruning: context.options.bypass_temporal_pruning,
    };
    let source = context.catalog.database(database)?.source_for(&storage);
    let visibility = context.visibility().clone();
    visibility.admit_table()?;
    let confined = context.scan_iid_range;
    Ok(PartitionRead { snapshot, storage, scan, evaluator: execution, source, policy, bounds,
        pushdowns: None, canonical_entity_iids: false, visibility, confined, asked: Arc::default() })
}

/// The scan another node asked this one for: its fragment's rows within the bounds that node evaluated.
pub(crate) fn open_fragment(snapshot: Snapshot, storage: Arc<BufferPool>, fragment: &ScanFragment, execution: Execution) -> Result<BoxBatchCursor> {
    let observation = execution.scan_observation();
    let mut read = bind_partition(snapshot, storage, fragment.scan.clone(), execution.clone(), fragment.bounds)?;
    read.confined = Some(fragment.prefix.range()?);
    let mut scan = PartitionScan::new(read, observation);
    let schema = Arc::new(Schema::new(fragment.scan.columns.clone())?);
    let Some(predicates) = Predicates::conjunction(Arc::clone(&schema), &fragment.scan.predicates)? else {
        return Ok(Box::new(scan));
    };
    if scan.can_filter_before_gather()
        && let [predicate] = predicates.stages.as_ref()
        && let Some(filter) = ScanFilter::new(&schema, predicate, false, execution.parameters.as_parameters(), &execution.context.memory)?
    {
        scan.set_filter(Arc::new(filter));
        return Ok(Box::new(scan));
    }
    Ok(Box::new(BatchFilter::admitted(Box::new(scan), &predicates, execution.expressions())))
}

/// Evaluates a delegated scan at the coordinator's exact captured transaction head. The answer stays charged until the caller
/// has sent it and drops it.
pub async fn evaluate_fragment(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<rtdb_ipc::fragment::FragmentBytes> {
    let cancellation = context.cancellation.clone();
    let owner = context.owner_cancellation.clone();
    let work = async {
        let database = context.catalog.database(fragment.database())?.clone();
        let [partition] = database.partitions() else {
            return Err(crate::invalid(crate::errors::FRAGMENT_PARTITIONS, "A fragment reads a database of one partition"));
        };
        let memory = Arc::clone(&context.memory);
        let mut arguments = rtdb_eval::parameters::BoundParameters::new(Vec::new(), Vec::new(), &memory)?;
        arguments.use_execution_budget(&memory);
        let execution = Execution {
            parameters: Arc::new(arguments),
            outer: crate::operators::expression_execution::OuterRows::empty(&memory)?,
            context: Arc::clone(&context),
            bindings: None,
            analysis: None,
        };
        rtdb_query_scan::evaluate_fragment_batches(
            partition.snapshot(),
            &database.storage,
            fragment,
            &memory,
            &context.cancellation,
            || open_fragment(partition.snapshot().clone(), Arc::clone(&database.storage), fragment, execution),
        )
        .await
    };
    let work = owner.run_until_cancelled(cancellation.run_until_cancelled(work));
    context.reading(async { work.await.flatten().ok_or_else(crate::operators::expression_execution::cancelled)? }).await
}

impl ScanCursor {
    pub(crate) fn counting_rows(mut self) -> Self {
        self.parts.request_count();
        self
    }

    pub(crate) fn filtered(mut self, predicates: &Predicates, execution: Execution) -> Result<BoxBatchCursor> {
        if let [predicate] = predicates.stages.as_ref()
            && self.parts.try_filter(|memory| ScanFilter::new(&predicates.schema, predicate, true, execution.parameters.as_parameters(), memory))?
        {
            return Ok(Box::new(self));
        }
        Ok(Box::new(BatchFilter::admitted(Box::new(self), predicates, execution.expressions())))
    }

    pub(crate) async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.parts.next_batch().await
    }
}

#[cfg(test)]
struct TestRow {
    values: Vec<Value>,
}

#[cfg(test)]
struct TestPage {
    rows: Vec<TestRow>,
}

#[cfg(test)]
impl TestPage {
    fn from_batch(batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let rows = batch.to_rows(memory)?.into_iter().map(|values| TestRow { values }).collect();
        Ok(Self { rows })
    }

    fn rows(&self) -> &[TestRow] {
        &self.rows
    }
}

#[cfg(test)]
impl ScanCursor {
    async fn next_page(&mut self) -> Result<Option<TestPage>> {
        self.next_batch().await?.map(|batch| TestPage::from_batch(&batch, self.parts.memory())).transpose()
    }

    fn front_partition(&self) -> Option<&PartitionScan<Execution>> {
        self.parts.front().and_then(ScanPart::partition)
    }

    fn front_partition_mut(&mut self) -> Option<&mut PartitionScan<Execution>> {
        self.parts.front_mut().and_then(ScanPart::partition_mut)
    }
}

#[async_trait]
impl BatchCursor for ScanCursor {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> { ScanCursor::next_batch(self).await }
    fn request_prefix(&mut self, rows: std::num::NonZeroUsize) { self.parts.request_prefix(rows); }
    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> { self.parts.remaining() }
}


#[derive(Clone)]
pub(crate) struct PushdownFilters(pub(crate) Arc<crate::operators::join_filters::Pushdowns>);

impl PartitionNarrowing for PushdownFilters {
    fn path_matches(&self, schema: &[rtdb_plan::Field], lower: Iid, upper: Iid, canonical: bool) -> bool {
        self.0.path_matches(schema, lower, upper, canonical)
    }

    fn page_matches(&self, schema: &[rtdb_plan::Field], columns: &rtdb_format::metadata::LeafStatistics<'_>, seed: rtdb_storage_encoding::id::StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool> {
        self.0.page_matches(schema, columns, seed, memory)
    }

    fn sorted_iid_probe(&self, schema: &[rtdb_plan::Field], canonical: bool, lower: Iid) -> Option<rtdb_format::SelectionWalk<'_>> {
        self.0.sorted_iid_probe(schema, canonical, lower)
    }
}

impl PartitionFilter for ScanFilter {
    fn text_predicate(&self) -> Option<&TextPredicate> { self.text.as_ref() }
    fn schema(&self) -> &Schema { &self.schema }
}

#[async_trait]
impl ScanBasis for Execution {
    fn current_time(&self) -> rtdb_storage_encoding::instant_text::Instant { self.context.current_time }

    fn default_valid_time(&self) -> Option<Timestamp> { self.context.default_valid_time }

    fn default_valid_time_range(&self) -> Option<rtdb_value::time::Interval> { self.context.default_valid_time_range }

    fn system_limit(&self, database: &str, snapshot: &Snapshot) -> Result<Option<Timestamp>> {
        Ok(self.context.catalog.database(database)?.system_limit(snapshot.system_time_cap()))
    }

    async fn selector(&self, filter: &TemporalFilter) -> Result<rtdb_fold_core::temporal::basis::Selector> {
        use rtdb_fold_core::temporal::basis::Selector;

        let scope = self.scope()?;
        async fn value(
            expression: &rtdb_plan::Expr,
            fallback: rtdb_storage_encoding::instant_text::Instant,
            execution: &Execution,
            scope: &rtdb_budget::allocation::AllocationScope,
        ) -> Result<Timestamp> {
            let value = execution
                .evaluate(scope, expression, &Schema::default(), &[])
                .await?;
            if is_open_bound(matches!(value, Value::Null), matches!(value, Value::Undefined)) {
                fallback.as_micros()
            } else {
                rtdb_lang::timestamp_micros(&value, &execution.context.timezone)
            }
        }
        Ok(match filter {
            TemporalFilter::Default => Selector::Default,
            TemporalFilter::All => Selector::All,
            TemporalFilter::At(at) => {
                Selector::At(value(at, self.context.current_time, self, &scope).await?)
            }
            TemporalFilter::FromTo { from, to } => Selector::FromTo {
                from: value(from, Timestamp::MIN.into(), self, &scope).await?,
                to: value(to, Timestamp::MAX.into(), self, &scope).await?,
            },
            TemporalFilter::Between { from, to } => Selector::Between {
                from: value(from, Timestamp::MIN.into(), self, &scope).await?,
                to: value(to, Timestamp::MAX.into(), self, &scope).await?,
            },
        })
    }
}

#[async_trait]
impl ScanEvaluator for Execution {
    type Narrowing = PushdownFilters;
    type Filter = ScanFilter;

    fn cancellation(&self) -> Option<[&tokio_util::sync::CancellationToken; 2]> {
        Some([&self.context.cancellation, &self.context.owner_cancellation])
    }

    fn zone(&self) -> rtdb_storage_encoding::zone::ZoneId { *self.context.session_env.timezone() }

    async fn evaluate_constant(&self, expression: &Expr) -> Result<Value> {
        self.evaluate(&self.scope()?, expression, &Schema::default(), &[]).await
    }

    async fn select_filter(&self, filter: &ScanFilter, input: &ColumnBatch) -> Result<rtdb_columnar::PredicateSelection> {
        admitted_predicate_selection(input, &self.expressions(), &filter.compiled)
    }
}

#[cfg(test)]
mod tests;
