use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{CatalogTrie, TrieState};
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch};
use rtdb_fold_persisted::{persisted::point_cancelled, snapshot::Snapshot};
use rtdb_format::table_keys::TableSlug;
use rtdb_plan::{BinaryOp, Expr, Scan, Schema, TemporalFilter, UnaryOp, access::IdentityParameters};
use rtdb_query_operators::{Predicates, expressions::{BatchFilter, admitted_predicate_selection}};
use rtdb_query_scan::{
    IidProbe, IidScope, PartitionFilter, PartitionNarrowing, PartitionRead, PartitionScan,
    PointPages, PointRead as PointEventRead, ScanEvaluator, ScanFragment, ScanParts, ScanPolicy,
    basis::ScanBasis,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{BusyKind, Kind, Result}, id::Iid, logical::TimeUnit, time::TemporalBounds,
    timestamp::Timestamp, value::Value,
};

use crate::{QueryContext, context::Execution, invalid};

pub(crate) mod admission;
pub(crate) mod open;

#[cfg(test)]
use rtdb_query_scan::ScanPart;

pub(crate) async fn primary_point_events(
    request: &crate::point_read::ScanRequest<'_>, slug: &TableSlug, trie: &CatalogTrie, keys: Option<IidScope<'_>>, max_rows: usize,
    read_ahead: bool, reuse: Option<&PointPages>,
    mut visit: impl FnMut(crate::point_read::LocatedHistoryEvent<()>, Option<&[u8]>) -> Result<bool> + Send,
) -> Result<Option<usize>> {
    let source = request.read.source_for(request.storage);
    source.point_events(PointEventRead {
        slug, trie, keys, max_rows, read_ahead, reuse, memory: request.memory,
        check_cancelled: &|| if request.cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) },
    }, &mut |event, key| visit(crate::point_read::LocatedHistoryEvent {
        header: event.header, origin: event.origin, witness: None,
        location: crate::point_read::PointRowLocation::Persisted { trie: trie.key.clone(), page: event.page, row: event.row },
    }, key)).await
}

pub(crate) struct ScanFilter {
    schema: Schema,
    compiled: rtdb_eval::Program,
    _reservation: Arc<MemoryReservation>,
}

impl ScanFilter {
    fn new(input: &Schema, predicate: &Expr, legacy_range: bool, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let mut range = legacy_range && matches!(predicate, Expr::Binary { .. } | Expr::Between { .. });
        let mut total = true;
        predicate.visit(&mut |expr| {
            let range_operator = matches!(expr, Expr::Between { symmetric: false, .. }
                | Expr::Binary { op: BinaryOp::And | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq, .. });
            range &= range_operator || match expr {
                Expr::Column { .. } | Expr::Literal(_) => true,
                Expr::Parameter { data_type, .. } => *data_type != rtdb_value::logical::LogicalType::Nothing,
                _ => false,
            };
            total &= range_operator || match expr {
                Expr::Column { data_type, .. } | Expr::Parameter { data_type, .. } => Self::total_scalar(data_type),
                Expr::Literal(Value::Null | Value::Bool(_) | Value::Utf8(_) | Value::I8(_) | Value::I16(_)
                    | Value::I32(_) | Value::I64(_) | Value::F16(_) | Value::F32(_) | Value::F64(_)) => true,
                Expr::Literal(Value::Timestamp { unit: TimeUnit::Microsecond, timezone, .. }) => timezone.as_deref() == Some("UTC"),
                Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Or, .. }
                | Expr::Unary { op: UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull, .. } => true,
                _ => false,
            };
        });
        if !range && !total { return Ok(None); }
        let referenced = predicate.referenced_columns();
        if referenced.is_empty() || referenced.len() >= input.len() { return Ok(None); }
        let schema = Schema::new(input.fields().iter()
            .filter(|field| referenced.contains(&field.id)).cloned().collect())?;
        if schema.len() != referenced.len() { return Ok(None); }
        if !range && schema.fields().iter().any(|field| !Self::total_scalar(&field.data_type)) { return Ok(None); }
        let compiled = rtdb_eval::Program::bind_builtin(predicate, &schema)?;
        let expression = rtdb_plan::expression_allocation_bound(predicate)?;
        let bytes = rtdb_plan::schema_allocation_bound(&schema)?.checked_add(compiled.retained_bytes()?)
            .and_then(|bytes| bytes.checked_add(expression))
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .ok_or_else(|| invalid(crate::errors::SCAN_FILTER_SIZE, "Scan predicate exceeds addressable memory"))?;
        let reservation = match memory.reserve(bytes) {
            Err(error) if !range && error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => return Ok(None),
            result => result?,
        };
        Ok(Some(Self { schema, compiled, _reservation: reservation }))
    }

    fn total_scalar(data_type: &rtdb_value::logical::LogicalType) -> bool {
        use rtdb_value::logical::{LogicalType, ScalarType};
        match data_type {
            LogicalType::Null => true,
            LogicalType::Maybe(inner) => Self::total_scalar(inner),
            LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }) => timezone.as_deref() == Some("UTC"),
            LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::Bool | ScalarType::Utf8
                | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                | ScalarType::F16 | ScalarType::F32 | ScalarType::F64),
            _ => false,
        }
    }
}

/// The IIDs the scan's `_id` predicate selects, under the key of the database the catalog captured for it.
pub(crate) struct ScanParameters<'a>(pub(crate) rtdb_eval::Parameters<'a>);

impl IdentityParameters for ScanParameters<'_> {
    fn known(&self, index: usize) -> Option<&Value> { self.0.known(index) }
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.0.arrow_cell(index) }
}

/// The bytes of persisted tries the snapshot's database holds across its tables.
fn persisted_bytes(snapshot: &Snapshot) -> u64 {
    let catalog = snapshot.trie_catalog();
    catalog.tables().flat_map(|table| catalog.iter_tries(table)).filter(|trie| trie.state == TrieState::Live)
        .map(|trie| u64::try_from(trie.data_file_size).unwrap_or(0)).fold(0, u64::saturating_add)
}

/// `fragmenter` is held until the first pull dispatches the fragments.
pub(crate) struct ScanCursor {
    parts: ScanParts<Execution>,
    _reservation: Arc<MemoryReservation>,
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
    Ok(PartitionRead { snapshot, storage, scan, evaluator: execution, source, policy, bounds,
        pushdowns: None, canonical_entity_iids: false, visibility, confined: None })
}

/// The scan another node asked this one for: its fragment's rows within the bounds that node evaluated.
pub(crate) fn open_fragment(snapshot: Snapshot, storage: Arc<BufferPool>, fragment: &ScanFragment, execution: Execution) -> Result<BoxBatchCursor> {
    let observation = execution.scan_observation();
    let mut read = bind_partition(snapshot, storage, fragment.scan.clone(), execution.clone(), fragment.bounds)?;
    read.confined = Some(fragment.prefix.range());
    let mut scan = PartitionScan::new(read, observation);
    let schema = Arc::new(Schema::new(fragment.scan.columns.clone())?);
    let Some(predicates) = Predicates::conjunction(Arc::clone(&schema), &fragment.scan.predicates)? else {
        return Ok(Box::new(scan));
    };
    if scan.can_filter_before_gather()
        && let [predicate] = predicates.stages.as_ref()
        && let Some(filter) = ScanFilter::new(&schema, predicate, false, &execution.context.memory)?
    {
        scan.set_filter(Arc::new(filter));
        return Ok(Box::new(scan));
    }
    Ok(Box::new(BatchFilter::admitted(Box::new(scan), &predicates, execution.expressions())))
}

/// Evaluates a delegated scan at the coordinator's exact captured transaction head.
pub async fn evaluate_fragment(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<Vec<u8>> {
    Ok(evaluate_fragment_retained(context, fragment).await?.into_bytes())
}

/// Evaluates a fragment and keeps the wire allocation charged while the caller sends it.
pub async fn evaluate_fragment_retained(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<rtdb_format::FragmentBytes> {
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
            outer: rtdb_query_operators::expression_execution::OuterRows::empty(&memory)?,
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
    context.reading(async { work.await.flatten().ok_or_else(crate::context::cancelled)? }).await
}

impl ScanCursor {
    pub(crate) fn filtered(mut self, predicates: &Predicates, execution: Execution) -> Result<BoxBatchCursor> {
        if let [predicate] = predicates.stages.as_ref()
            && self.parts.try_filter(|memory| ScanFilter::new(&predicates.schema, predicate, true, memory))?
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
    fn remaining(&self) -> Option<rtdb_value::order::OrderBound> { self.parts.remaining() }
}


#[derive(Clone)]
pub(crate) struct PushdownFilters(pub(crate) Arc<rtdb_query_operators::join_filters::Pushdowns>);
struct SortedProbe<'a>(rtdb_query_operators::join_filters::SortedIidProbe<'a>);

impl IidProbe for SortedProbe<'_> {
    fn matches(&mut self, iid: Iid) -> bool { self.0.matches(iid) }
}

impl PartitionNarrowing for PushdownFilters {
    fn path_matches(&self, schema: &[rtdb_plan::Field], lower: Iid, upper: Iid, canonical: bool) -> bool {
        self.0.path_matches(schema, lower, upper, canonical)
    }

    fn page_matches(&self, schema: &[rtdb_plan::Field], columns: &rtdb_format::metadata::LeafStatistics<'_>, seed: rtdb_value::id::StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool> {
        self.0.page_matches(schema, columns, seed, memory)
    }

    fn sorted_iid_probe(&self, schema: &[rtdb_plan::Field], canonical: bool, lower: Iid) -> Option<impl IidProbe> {
        self.0.sorted_iid_probe(schema, canonical, lower).map(SortedProbe)
    }
}

impl PartitionFilter for ScanFilter {
    fn schema(&self) -> &Schema { &self.schema }
}

#[async_trait]
impl ScanBasis for Execution {
    fn current_time(&self) -> rtdb_value::instant_text::Instant { self.context.current_time }

    fn system_limit(&self, database: &str, snapshot: &Snapshot) -> Result<Option<Timestamp>> {
        Ok(self.context.catalog.database(database)?.system_limit(snapshot.system_time_cap()))
    }

    async fn selector(&self, filter: &TemporalFilter) -> Result<rtdb_fold_core::temporal::basis::Selector> {
        use rtdb_fold_core::temporal::basis::Selector;

        let scope = self.scope()?;
        async fn value(
            expression: &rtdb_plan::Expr,
            fallback: rtdb_value::instant_text::Instant,
            execution: &Execution,
            scope: &rtdb_budget::allocation::AllocationScope,
        ) -> Result<Timestamp> {
            let value = execution
                .evaluate(scope, expression, &Schema::default(), &[])
                .await?;
            if matches!(value, Value::Null | Value::Undefined) {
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

    async fn evaluate_constant(&self, expression: &Expr) -> Result<Value> {
        self.evaluate(&self.scope()?, expression, &Schema::default(), &[]).await
    }

    async fn select_filter(&self, filter: &ScanFilter, input: &ColumnBatch) -> Result<rtdb_columnar::PredicateSelection> {
        admitted_predicate_selection(input, &self.expressions(), &filter.compiled)
    }
}

#[cfg(test)]
mod tests;
