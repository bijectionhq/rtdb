use rtdb_plan::EmissionMode;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Field as ArrowField};
#[cfg(test)]
use async_trait::async_trait;
use rtdb_columnar::{FundedBatch, FundedColumn, copy_funded_column_refs, copy_nullable_cells, estimate_copy_cell_bytes};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::ExecutionSample;
use rtdb_plan::{Catalog, Expr, PhysicalNode, Relation, RelationNode, Schema};
use rtdb_observe::{ExecutionError, ExecutionTimer};
use rtdb_value::{logical::{ListKind, LogicalType, ScalarType}, error::Result, value::Value};
use rtdb_value::claim::ClaimFootprint;

use crate::{QueryBinding, QueryContext, context::{Execution, cancelled}, invalid, trace::CursorTrace};
use rtdb_query_operators::result::{ResultArrowSchema, cached_column_batch, check_output_width};
use rtdb_eval::parameters::BoundParameters;
use rtdb_query_operators::{CompiledQuery, Fact};
use crate::join_statistics::{JoinStatistics, RecordStatistics};
use rtdb_query_operators::{EmittedRelation, RuntimeSchema, declared_field_types, declared_value_types};

#[derive(Clone)]
pub struct PreparedQuery { physical: Arc<PhysicalNode>, settings: Arc<rtdb_plan::QuerySettings>, output: QueryOutput, required_parameter_count: usize, _plan_reservation: Option<Arc<MemoryReservation>>,
    compiled: Arc<CompiledQuery>, join_statistics: Option<Arc<JoinStatistics>> }
#[derive(Clone)]
enum QueryOutput { Rows, Plan(Arc<rtdb_plan::ExplainPlan>), Analyze(Schema) }

#[cfg(test)]
thread_local! {
    /// Whether `prepare` rewrites applies into joins, so that a test can run one plan both ways.
    static DECORRELATES: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

#[cfg(test)]
fn decorrelates() -> bool { DECORRELATES.with(std::cell::Cell::get) }

#[cfg(not(test))]
fn decorrelates() -> bool { true }

#[cfg(test)]
mod decorrelate_tests;

impl PreparedQuery {
    /// The same plan, its retained bytes charged to `memory` instead.
    /// The copy shares the original plan facts and allocation bound. Each emission is charged to its query.
    pub fn recharged(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if self._plan_reservation.as_ref().is_some_and(|reservation| Arc::ptr_eq(reservation.budget(), memory)) {
            return Ok(self.clone());
        }
        let _plan_reservation = self._plan_reservation.as_ref().map(|reservation| memory.reserve(reservation.bytes())).transpose()?;
        let output = match &self.output {
            QueryOutput::Plan(plan) => QueryOutput::Plan(plan.recharged(memory)?),
            output => output.clone(),
        };
        Ok(Self { output, _plan_reservation, ..self.clone() })
    }
    pub fn new(relation: Arc<Relation>) -> Result<Self> { Self::with_settings(relation, rtdb_plan::QuerySettings::default()) }
    /// Retains a validated relation with its existing operator shape.
    /// The supplied budget holds the plan charge until the last prepared query or cursor drops.
    /// Invalid relations, plan size overflow and budget exhaustion return an error.
    pub fn new_in(relation: Arc<Relation>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut query = Self::new(relation)?;
        let reservation = reserve_plan(query.relation(), &query.settings, memory)?;
        query._plan_reservation = Some(reservation);
        Ok(query)
    }

    pub fn with_settings(relation: Arc<Relation>, settings: rtdb_plan::QuerySettings) -> Result<Self> {
        relation.validate()?;
        let relation = rtdb_plan::prepare(relation, decorrelates())?;
        let required_parameter_count = relation.parameter_count().max(settings.parameter_count());
        Ok(Self { physical: PhysicalNode::lower(relation), settings: Arc::new(settings), output: QueryOutput::Rows, required_parameter_count, _plan_reservation: None, compiled: Arc::new(CompiledQuery::new()), join_statistics: None })
    }
    /// Retains query metadata as well as the relation; SQL callers should use this constructor.
    pub fn from_prepared(prepared: rtdb_plan::PreparedStatement, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::from_prepared_with(prepared, None, memory)
    }
    /// As `from_prepared`, ordering inner joins by the row counts `catalog` holds for the tables they scan.
    pub fn from_prepared_in(prepared: rtdb_plan::PreparedStatement, catalog: &crate::CatalogSnapshot, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::from_prepared_with(prepared, Some(catalog), memory)
    }
    fn from_prepared_with(prepared: rtdb_plan::PreparedStatement, catalog: Option<&crate::CatalogSnapshot>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let lexical_parameters = prepared.parameter_types.keys().next_back().map(|index| index.checked_add(1).ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "Prepared parameter count overflow"))).transpose()?.unwrap_or(0);
        let (relation, mode) = match prepared.statement {
            rtdb_plan::Statement::Query(relation) => (relation, None),
            rtdb_plan::Statement::Explain { relation, mode } => (relation, Some(mode)),
            _ => return Err(invalid(crate::errors::NOT_A_QUERY, "Statement does not produce a query result")),
        };
        let mut plan_reservation = reserve_plan(&relation, &prepared.settings, memory)?;
        let mut join_statistics = JoinStatistics::default();
        let physical = match catalog {
            Some(catalog) => {
                let reservation = Arc::get_mut(&mut plan_reservation).expect("Preparing the plan owns its reservation");
                let path = |scan: &rtdb_plan::Scan| {
                    if matches!(mode, Some(rtdb_plan::ExplainMode::Plan)) {
                        crate::point_read::access_path::AccessPathSelection::planned(scan, catalog)
                    } else {
                        rtdb_plan::ScanPath::planned(&scan.access)
                    }
                };
                rtdb_plan::prepare_with_statistics(relation, decorrelates(),
                    &mut RecordStatistics { catalog, counts: &mut join_statistics, reservation }, path)?
            }
            None => PhysicalNode::lower(rtdb_plan::prepare(relation, decorrelates())?),
        };
        let relation = physical.logical();
        let output = match mode {
            None => QueryOutput::Rows,
            Some(rtdb_plan::ExplainMode::Plan) => QueryOutput::Plan(rtdb_plan::ExplainPlan::new(&physical, memory)?),
            Some(rtdb_plan::ExplainMode::Analyze) => QueryOutput::Analyze(rtdb_plan::explain_analyze_schema()?),
        };
        relation.validate()?;
        let required_parameter_count = lexical_parameters.max(relation.parameter_count()).max(prepared.settings.parameter_count());
        let compiled = Arc::new(CompiledQuery::new());
        Ok(Self { physical, settings: Arc::new(prepared.settings), output, required_parameter_count, _plan_reservation: Some(plan_reservation), compiled,
            join_statistics: join_statistics.into_recorded() })
    }
    pub fn schema(&self) -> &Schema { match &self.output { QueryOutput::Rows => self.physical.schema(), QueryOutput::Plan(plan) => &plan.schema, QueryOutput::Analyze(schema) => schema } }
    pub fn relation(&self) -> &Arc<Relation> { self.physical.logical() }
    pub fn settings(&self) -> &rtdb_plan::QuerySettings { &self.settings }

    /// Checks the table estimates used for join ordering against a candidate bind snapshot.
    pub fn join_statistics_match(&self, catalog: &crate::CatalogSnapshot) -> Result<bool> {
        self.join_statistics.as_ref().map_or(Ok(true), |stats| stats.matches(catalog))
    }

    pub fn claim_footprint(&self, context: &QueryContext, arguments: rtdb_eval::Parameters<'_>) -> ClaimFootprint {
        self.scan_claim_footprint(context, arguments, false)
    }

    /// Computes the plan's transaction read-claim footprint before execution (Pass J §3.1 D9).
    pub fn transaction_claim_footprint(&self, context: &QueryContext, arguments: rtdb_eval::Parameters<'_>) -> ClaimFootprint {
        self.scan_claim_footprint(context, arguments, true)
    }

    /// Computes the plan's transaction read-claim footprint for Arrow arguments before execution.
    pub fn transaction_claim_footprint_arrow(
        &self,
        context: &QueryContext,
        batch: &FundedBatch,
        row: usize,
        types: &[LogicalType],
    ) -> Result<ClaimFootprint> {
        let execution_types = declared_field_types(&self.declared(types.len(), EmissionMode::Execution)?, types, EmissionMode::Execution);
        let parameters = BoundParameters::from_arrow(batch.clone(), row, execution_types, &context.memory)?;
        Ok(self.scan_claim_footprint(context, parameters.as_parameters(), true))
    }

    fn scan_claim_footprint(&self, context: &QueryContext, arguments: rtdb_eval::Parameters<'_>, track_catalog: bool) -> ClaimFootprint {
        let mut pending = vec![self.relation()];
        while let Some(relation) = pending.pop() {
            if matches!(relation.node(), RelationNode::Apply { .. } | RelationNode::Mark { .. })
                || relation.expressions().into_iter().any(|expr| {
                    let mut database_read = false;
                    expr.visit(&mut |expr| {
                        database_read |= match expr {
                            Expr::Call { dispatch, .. } => match dispatch.scalar_id() {
                                rtdb_plan::ScalarId::SearchScore => true,
                                // DML uses the fixed statement clock for its default valid time.
                                rtdb_plan::ScalarId::CurrentTimestamp => false,
                                _ => track_catalog && dispatch.volatility() >= rtdb_lang::Volatility::Stable,
                            },
                            Expr::Cast { plan, .. } => track_catalog && plan.volatility() >= rtdb_lang::Volatility::Stable,
                            _ => false,
                        };
                    });
                    database_read
                })
            {
                return ClaimFootprint::default();
            }
            pending.extend(relation.children());
        }
        let keys = rtdb_plan::access::ScanKeys::of(self.relation(), &crate::scan::ScanParameters(arguments), |name| {
            Ok(Arc::new(context.catalog.database(&name.database)?.row_iids(&name.table)?))
        });
        keys.map_or_else(|_| ClaimFootprint::default(), |keys| keys.claim_footprint(&context.catalog.default_database))
    }
    /// Emits result fields against the pinned catalog using the parameter types in the plan.
    pub fn result_schema(&self, binding: QueryBinding<'_>) -> Result<Arc<RuntimeSchema>> {
        self.emit_result_schema(binding, &[])
    }
    /// This plan emitted for `parameters` and charged to the query budget.
    fn emit(&self, parameters: &[LogicalType], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<EmittedRelation>> {
        self.compiled.emit(&self.physical, parameters, memory, mode)
    }
    fn emit_result_schema(&self, binding: QueryBinding<'_>, parameter_fields: &[LogicalType]) -> Result<Arc<RuntimeSchema>> {
        binding.check_cancelled()?;
        let emitted = self.emit(parameter_fields, binding.memory, EmissionMode::ArrowFields)?;
        match &self.output {
            QueryOutput::Rows => Ok(emitted.output()),
            QueryOutput::Plan(plan) => RuntimeSchema::fixed(&plan.schema, binding.memory),
            QueryOutput::Analyze(schema) => RuntimeSchema::fixed(schema, binding.memory),
        }
    }
    /// Opens referenced materializations before returning; ANALYZE consumes and closes the query first.
    /// Dropping this future releases partially opened cursors and their reservations.
    pub async fn execute(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.execute_with_text(context, parameters, None).await
    }
    pub async fn execute_with_text(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, true).await
    }
    /// Opens the query with one output batch for each column batch where the whole plan runs a column at a time,
    /// keeping each column already in the result's layout rather than copying its cells; otherwise as `execute`.
    pub async fn execute_columns(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.execute_columns_with_text(context, parameters, None).await
    }

    /// Preserves the row client's batch boundaries while using Arrow operators for supported plans.
    pub async fn execute_column_rows(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, true).await
    }

    pub async fn execute_columns_with_text(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, false).await
    }

    /// Opens the query with one row of a bound Arrow batch.
    pub async fn execute_arrow_columns(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType], text: Option<&str>) -> Result<QueryCursor> {
        self.execute_arrow_columns_with_claim(context, batch, row, types, text, None).await
    }

    pub async fn execute_arrow_columns_with_claim(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType],
                                                  text: Option<&str>, claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, text, false, claim))
        });
        measured_open(retention, open).await
    }

    pub async fn execute_arrow_column_rows(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType], text: Option<&str>) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, text, true, None))
        });
        measured_open(retention, open).await
    }

    pub fn is_parameter_projection(&self) -> bool {
        if !matches!(self.output, QueryOutput::Rows) || self.settings.as_ref() != &rtdb_plan::QuerySettings::default()
            || self.required_parameter_count == 0 { return false; }
        let mut relation = self.relation().as_ref();
        loop {
            match relation.node() {
                RelationNode::Values { rows } => return matches!(rows.as_slice(), [row] if row.iter().all(parameter_projection_expression)),
                RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
                    if expressions.iter().all(|expression| parameter_projection_expression(&expression.expr)) => relation = input,
                _ => return false,
            }
        }
    }

    /// Opens a pure parameter projection using the bound arrays when their fields have the emitted layout.
    pub async fn execute_parameter_projection(
        &self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType], text: Option<&str>,
    ) -> Result<Option<QueryCursor>> {
        measured_open(Arc::clone(&context), Box::pin(async { self.open_parameter_projection(context, arguments, types, text) })).await
    }

    fn open_parameter_projection(
        &self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType], text: Option<&str>,
    ) -> Result<Option<QueryCursor>> {
        let batch = arguments.as_record_batch();
        if batch.num_rows() == 0 || batch.num_columns() != types.len() || self.required_parameter_count != types.len()
            || !self.is_parameter_projection() || !types.iter().all(direct_parameter_type) {
            return Ok(None);
        }
        let context = context.execution_child_with_memory(Arc::clone(&context.memory));
        let operator = if context.tracing.query_tracer().is_some() {
            context.operator_scope()
        } else { Arc::clone(&context) };
        let schema = self.emit_result_schema(operator.binding(), types)?;
        let runtime_schema = self.emit(types, &operator.memory, EmissionMode::Execution)?.output();
        let logical = runtime_schema.schema();
        let memory = &operator.memory;
        let computed = if self.compiled.fact(Fact::ProjectionHasComputation, || projection_has_computation(self.relation())) {
            let bytes = self.allocation_bound()?
                .checked_add(rtdb_columnar::ipc::schema_translation_bound(batch.schema_ref())?)
                .ok_or_else(parameter_projection_size)?;
            let scratch = memory.reserve(bytes)?;
            let Some(columns) = project_bound_columns(self.relation(), arguments, &operator)? else { return Ok(None); };
            Some((columns, scratch))
        } else { None };
        let arrow = ResultArrowSchema::new(logical, 0..logical.len(), &|_| false, memory)?;
        let fields = arrow.schema().fields();
        let sources_bytes = fields.len().checked_mul(size_of::<(&ArrayRef, bool)>())
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(parameter_projection_size)?;
        let _sources = memory.reserve(sources_bytes)?;
        let mut sources = Vec::with_capacity(fields.len());
        for (position, field) in fields.iter().enumerate() {
            let (array, source, direct) = if let Some(index) = projected_parameter(self.relation(), position) {
                let Some(array) = batch.columns().get(index) else { return Ok(None); };
                (array, batch.schema_ref().field(index), true)
            } else if let Some((columns, _)) = &computed {
                let Some(rtdb_columnar::Column::Arrow { array, field, .. }) = columns.get(position) else { return Ok(None); };
                (array, field.as_ref(), false)
            } else {
                return Ok(None);
            };
            if field.data_type() != array.data_type() || field.metadata() != source.metadata() {
                return Ok(None);
            }
            sources.push((array, direct));
        }
        let bytes = fields.len().checked_mul(size_of::<FundedColumn>())
            .and_then(|bytes| bytes.checked_add(size_of::<FundedBatch>() + 256)).ok_or_else(parameter_projection_size)?;
        let mut reservation = memory.reserve(bytes)?;
        let page = Arc::get_mut(&mut reservation).expect("Parameter projection owns its page reservation");
        let mut columns = Vec::with_capacity(fields.len());
        for ((array, direct), field) in sources.into_iter().zip(fields) {
            columns.push(project_parameter_array(field, array, direct, arguments, page)?);
        }
        let projected = arrow.funded_batch_with_page_reservation(columns, 1, reservation, memory)?;
        let query_span = crate::trace::QueryTrace::start(&context, text);
        let parent = query_span.as_ref().map(|span| span.context());
        let operator = operator.under_span(parent);
        let operator_trace = crate::trace::operator_trace(&self.physical, &operator);
        let context = Arc::clone(&context).under_span(parent);
        let trace = crate::trace::CursorTrace::new(&context, "output", "query.cursor.output", true);
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        Ok(Some(QueryCursor { schema, runtime_schema, positioned: Some(PositionedInput::new(QueryInput::Projection { batch: Some(projected), trace: operator_trace })), context,
            sample, trace, query_span, plan_reservation: self._plan_reservation.clone() }))
    }

    async fn open(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>, fill_row_batches: bool) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_retained(context, parameters, text, fill_row_batches))
        });
        measured_open(retention, open).await
    }

    async fn open_retained(&self, context: Arc<QueryContext>, mut parameters: Vec<Value>, text: Option<&str>, fill_row_batches: bool) -> Result<QueryCursor> {
        if parameters.len() < self.required_parameter_count { return Err(invalid(crate::errors::MISSING_PARAMETER, "Query has fewer parameters than its prepared plan")); }
        let context = context.open_statement(&dependencies(self.relation())).await?;
        self.check_dependencies(&context)?;
        let bound = parameters.iter().try_fold(self.allocation_bound()?, |bytes, value| {
            bytes.checked_add(value.retained_bytes()?.checked_mul(16).ok_or_else(|| invalid(crate::errors::PARAMETER_SIZE, "Parameter type allocation overflow"))?).ok_or_else(|| invalid(crate::errors::PARAMETER_SIZE, "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let schema = self.emit_result_schema(context.binding(), &declared_value_types(&self.declared(parameters.len(), EmissionMode::ArrowFields)?, &parameters))?;
        parameters.iter_mut().try_for_each(rtdb_columnar::admit_execution_value)?;
        self.open_bound(context, schema, text, fill_row_batches, move |memory| {
            let types = declared_value_types(&self.declared(parameters.len(), EmissionMode::Execution)?, &parameters);
            let result = BoundParameters::new(parameters, types, memory);
            drop(temporary);
            result
        }).await
    }

    async fn open_arrow(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType], text: Option<&str>,
                        fill_row_batches: bool, claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        if types.len() < self.required_parameter_count { return Err(invalid(crate::errors::MISSING_PARAMETER, "Query has fewer parameters than its prepared plan")); }
        let bound = types.iter().try_fold(self.allocation_bound()?, |bytes, ty| {
            ty.retained_bytes()?.checked_mul(8).and_then(|size| bytes.checked_add(size))
                .ok_or_else(|| invalid(crate::errors::PARAMETER_SIZE, "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let execution_types = declared_field_types(&self.declared(types.len(), EmissionMode::Execution)?, types, EmissionMode::Execution);
        let mut parameters = BoundParameters::from_arrow(batch, row, execution_types, &context.memory)?;
        let context = context.open_statement(&dependencies(self.relation())).await?;
        if let Some(claim) = claim { *claim = self.claim_footprint(&context, parameters.as_parameters()); }
        self.check_dependencies(&context)?;
        let schema = self.emit_result_schema(context.binding(), &declared_field_types(&self.declared(types.len(), EmissionMode::ArrowFields)?, types, EmissionMode::ArrowFields))?;
        drop(temporary);
        parameters.use_execution_budget(&context.memory);
        self.open_bound(context, schema, text, fill_row_batches, |_| Ok(parameters)).await
    }

    fn declared(&self, width: usize, mode: EmissionMode) -> Result<Arc<[Option<LogicalType>]>> { self.compiled.declared(self.relation(), width, mode) }

    fn allocation_bound(&self) -> Result<usize> { self.compiled.allocation_bound(self.relation()) }

    fn check_dependencies(&self, context: &QueryContext) -> Result<()> {
        for dependency in dependencies(self.relation()) {
            let Some(current) = context.catalog.table(&dependency.name)? else {
                if dependency.oid.is_none() && dependency.columns.is_empty() { continue; }
                return Err(invalid(crate::errors::STALE_PLAN, "Prepared table is no longer present"));
            };
            if current.oid != dependency.oid || current.columns != dependency.columns {
                return Err(invalid(crate::errors::STALE_PLAN, "Prepared table OID or column types changed; prepare against the execution snapshot"));
            }
        }
        Ok(())
    }

    async fn open_bound(&self, context: Arc<QueryContext>, schema: Arc<RuntimeSchema>, text: Option<&str>, fill_row_batches: bool,
        bind: impl FnOnce(&Arc<MemoryBudget>) -> Result<BoundParameters>) -> Result<QueryCursor> {
        let context = context.execution_child_with_memory(Arc::clone(&context.memory));
        let query_span = crate::trace::QueryTrace::start(&context, text);
        let context = match &query_span {
            None if context.tracing.parent.is_none() => context,
            span => Arc::clone(&context).under_span(span.as_ref().map(|span| span.context())),
        };
        if let QueryOutput::Plan(plan) = &self.output {
            let reservation = context.memory.reserve(plan.copy_bound()?)?;
            let mut cursor = QueryCursor::from_report_rows(&plan.schema, ReportRows::Plan { plan: Arc::clone(plan), _reservation: reservation }, context, None)?;
            cursor.query_span = query_span;
            cursor.plan_reservation = self._plan_reservation.clone();
            return Ok(cursor);
        }
        let parameters = Arc::new(bind(&context.memory)?);
        let runtime_schema = if !context.side_indexes().is_empty() {
            let declarations = collect_index_declarations(&context.catalog);
            let providers = context.side_indexes().claim_providers();
            let claimed = rtdb_plan::attach_claims(Arc::clone(self.relation()), &providers, &declarations)?;
            if Arc::ptr_eq(&claimed, self.relation()) {
                self.emit(parameters.types(), &context.memory, EmissionMode::Execution)?
            } else {
                EmittedRelation::derive(claimed, parameters.types(), &context.memory)?
            }
        } else {
            self.emit(parameters.types(), &context.memory, EmissionMode::Execution)?
        };
        let analysis = if matches!(&self.output, QueryOutput::Analyze(_)) || crate::trace::operator_evidence_enabled(&context) {
            Some(crate::analysis::AnalysisNode::new(runtime_schema.physical(), &context)?)
        } else { None };
        let mut execution = Execution { context: Arc::clone(&context), parameters, outer: rtdb_query_operators::expression_execution::OuterRows::empty(&context.memory)?, bindings: None, analysis: analysis.clone() };
        let mut context = context;
        if let Some(bindings) = crate::text_scores::TextBindings::open(runtime_schema.relation(), &execution).await? {
            Arc::make_mut(&mut context).text_bindings = Some(Arc::new(bindings));
            execution.context = Arc::clone(&context);
        }
        let cancellation = context.cancellation.clone();
        let owner = context.owner_cancellation.clone();
        let operators = Arc::clone(&runtime_schema);
        let input = owner.run_until_cancelled(cancellation.run_until_cancelled(async {
            match crate::operators::build_columns(Arc::clone(&operators), execution.clone()).await? {
                Some(input) => {
                    if fill_row_batches || self.compiled.fact(Fact::FillsRowBatches, || fills_row_batches(operators.relation())) {
                        let input = Box::new(RowBatchedColumns { input, pending: None, context: Arc::clone(&context) });
                        return Ok(QueryInput::Columns(ColumnOutput { input, limit: usize::MAX, pending: None }));
                    }
                    let limit = if self.compiled.fact(Fact::UsesRowBatchLimit, || uses_row_batch_limit(operators.relation())) {
                        context.options.batch_rows
                    } else {
                        usize::MAX
                    };
                    Ok(QueryInput::Columns(ColumnOutput { input, limit, pending: None }))
                }
                None => Err(invalid(crate::errors::COLUMN_PLAN, "Query could not open as Arrow")),
            }
        })).await.flatten().ok_or_else(cancelled)??;
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        if let (QueryOutput::Analyze(schema), Some(analysis)) = (&self.output, analysis) {
            match input {
                QueryInput::Columns(ColumnOutput { mut input, .. }) => {
                    while owner.run_until_cancelled(cancellation.run_until_cancelled(input.next_batch())).await.flatten().ok_or_else(cancelled)??.is_some() {
                        context.check_cancelled()?;
                    }
                }
                QueryInput::Rows { .. } | QueryInput::TypedRows(_) | QueryInput::Projection { .. } => return Err(invalid(crate::errors::ANALYSIS_INPUT, "Query analysis requires an execution cursor")),
            }
            let peak = context.memory.peak_bytes();
            let reservation = context.memory.reserve(analysis.output_bound()?)?;
            let rows = analysis.rows(peak)?;
            let mut cursor = QueryCursor::from_rows_with_sample(schema.clone(), rows, context, reservation, sample)?;
            cursor.query_span = query_span;
            cursor.plan_reservation = self._plan_reservation.clone();
            return Ok(cursor);
        }
        let trace = crate::trace::CursorTrace::new(&context, "output", "query.cursor.output", true);
        Ok(QueryCursor { schema, runtime_schema: runtime_schema.output(), positioned: Some(PositionedInput::new(input)), context, sample, trace, query_span, plan_reservation: self._plan_reservation.clone() })
    }
}

async fn measured_open<T>(context: Arc<QueryContext>, mut open: std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + '_>>) -> Result<T> {
    let counter = context.query_cpu.clone();
    let mut task = std::pin::pin!(context.reading(async {
        match counter {
            Some(counter) => crate::query_cpu::measure(counter, std::pin::Pin::new(&mut open)).await,
            None => open.await,
        }
    }));
    std::future::poll_fn(|context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || task.as_mut().poll(context))
    }).await
}

fn projected_parameter(mut relation: &Relation, mut position: usize) -> Option<usize> {
    loop {
        match relation.node() {
            RelationNode::Values { rows } => return match rows.first()?.get(position)? {
                Expr::Parameter { index, .. } => Some(*index),
                _ => None,
            },
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                match &expressions.get(position)?.expr {
                    Expr::Parameter { index, .. } => return Some(*index),
                    Expr::Column { id, .. } => position = input.schema().position(*id)?,
                    _ => return None,
                }
                relation = input;
            }
            _ => return None,
        }
    }
}

fn parameter_projection_size() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::PARAMETER_SIZE, "Projected parameters exceed addressable memory")
}

const PARAMETER_PROJECTION_RETENTION_SLACK: usize = 4096;

fn project_parameter_array(
    field: &ArrowField, array: &ArrayRef, direct: bool, arguments: &FundedBatch,
    page: &mut MemoryReservation,
) -> Result<FundedColumn> {
    if array.nulls().is_none() && array.data_type() != &DataType::Boolean
        && !rtdb_columnar::nested_layout(array.data_type())
    {
        let backing = parameter_projection_backing(array, direct, arguments);
        let retained = page.bytes();
        if array.len() != 1 || array.data_type() == &DataType::Null {
            let descriptors = array.get_array_memory_size().checked_sub(array.get_buffer_memory_size())
                .and_then(|bytes| bytes.checked_add(64)).ok_or_else(parameter_projection_size)?;
            page.grow_to(retained.checked_add(descriptors).ok_or_else(parameter_projection_size)?)?;
        }
        let view = if array.len() == 1 { Arc::clone(array) } else { array.slice(0, 1) };
        let lends_backing = backing <= PARAMETER_PROJECTION_RETENTION_SLACK
            || view.to_data().get_slice_memory_size().is_ok_and(|visible| {
                backing <= visible.saturating_mul(2).saturating_add(PARAMETER_PROJECTION_RETENTION_SLACK)
            });
        if lends_backing
            && let Some(view) = arguments.try_view_column(Arc::clone(&view))
        {
            return Ok(view);
        }
        drop(view);
        page.shrink_to(retained)?;
    }

    let bound = estimate_copy_cell_bytes(field, array.as_ref(), 0)?.checked_mul(2)
        .and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?))
        .and_then(|bytes| bytes.checked_add(512)).ok_or_else(parameter_projection_size)?;
    let scratch = page.budget().reserve(bound)?;
    let copy = copy_nullable_cells(&[array.as_ref()], &[Some((0, 0))])?;
    let (column, residual) = FundedColumn::admit_relayout(copy, scratch, None, &[], None, false)?;
    if let Some(mut residual) = residual {
        page.absorb(Arc::get_mut(&mut residual).expect("parameter projection residual has a single owner"))?;
    }
    Ok(column)
}

fn parameter_projection_backing(array: &ArrayRef, direct: bool, arguments: &FundedBatch) -> usize {
    if array.data_type() == &DataType::Null { return 0; }
    let backing = array.get_buffer_memory_size();
    let charge = arguments.retained_bytes();
    if direct { return backing.max(charge); }

    // A same-type vector cast can return its input view, whose wrapped buffers report only the view's size.
    let data = array.to_data();
    arguments.as_record_batch().columns().iter().filter(|source| source.data_type() == array.data_type())
        .fold(backing, |backing, source| {
            let source_backing = charge.max(source.get_buffer_memory_size());
            if source_backing <= backing.max(PARAMETER_PROJECTION_RETENTION_SLACK) { return backing; }
            let source = source.to_data();
            let shared = data.buffers().iter().any(|buffer| source.buffers().iter().any(|input| {
                (buffer.as_ptr() as usize).checked_sub(input.as_ptr() as usize)
                    .is_some_and(|offset| offset <= input.len())
            }));
            if shared { source_backing } else { backing }
        })
}

fn parameter_projection_expression(expression: &Expr) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match expression {
        Expr::Parameter { .. } | Expr::Column { .. } => true,
        _ => rtdb_eval::is_compute_expr(expression),
    })
}

/// `Relation::dependencies`, borrowed from the plan.
fn dependencies(relation: &Relation) -> Vec<&rtdb_plan::TableBinding> {
    fn visit<'a>(relation: &'a Relation, found: &mut Vec<&'a rtdb_plan::TableBinding>) {
        if let RelationNode::Scan(scan) = relation.node() && !found.contains(&&scan.table) { found.push(&scan.table); }
        for child in relation.children() { visit(child, found); }
    }
    let mut found = Vec::new();
    visit(relation, &mut found);
    found
}

fn projection_has_computation(mut relation: &Relation) -> bool {
    loop {
        if relation.expressions().iter().any(|expr| !matches!(expr, Expr::Column { .. } | Expr::Parameter { .. })) { return true; }
        match relation.node() {
            RelationNode::Project { input, .. } | RelationNode::Rename { input, .. } => relation = input,
            _ => return false,
        }
    }
}

fn project_bound_columns(
    relation: &Relation, arguments: &FundedBatch, context: &QueryContext,
) -> Result<Option<Vec<rtdb_columnar::Column>>> {
    use rtdb_columnar::{Column, ColumnBatch};

    let parameters = ColumnBatch::from_funded(arguments.slice(0, 1)?, &context.memory)?;
    let types = arguments.as_record_batch().schema_ref().fields().iter()
        .map(|field| rtdb_columnar::from_field(field.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let bound_params = BoundParameters::from_arrow(arguments.clone(), 0, types, &context.memory)?;
    let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory)?;
    let cancellation = rtdb_query_operators::expression_execution::TokenCancellation {
        query: &context.cancellation,
        owner: &context.owner_cancellation,
    };
    let names = rtdb_lang::CatalogNamesAdapter {
        catalog: Some(&context.catalog),
        scope: &scope,
    };
    let eval_ctx = context.session_env.eval_context(
        context.statement_instant,
        &context.memory,
        &scope,
        &cancellation,
        &names,
        context.entropy(),
    );
    let bound_column = |expr: &Expr, schema: &Schema, input: &[Column]| -> Result<Option<Column>> {
        if let Expr::Parameter { index, .. } = expr {
            return Ok(parameters.columns.get(*index).map(Column::duplicate));
        }
        if let Expr::Column { id, .. } = expr {
            return Ok(schema.position(*id).and_then(|pos| input.get(pos)).map(Column::duplicate));
        }
        let functions = context.side_indexes().functions();
        let program = rtdb_eval::Program::bind(expr, schema, functions)?;
        let batch = ColumnBatch::settled(
            input.iter().map(Column::duplicate).collect(),
            1,
            context.memory.reserve(0)?,
        )?;
        let mut run = rtdb_eval::ProgramRun::new(&program, functions, &bound_params);
        let (col, _owner) = run.eval_column(&batch, &eval_ctx)?;
        Ok(Some(col))
    };
    let mut layers = Vec::new();
    let mut relation = relation;
    let empty = Schema::default();
    let mut columns = Vec::new();
    let mut schema = loop {
        match relation.node() {
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                layers.push((relation.schema(), expressions));
                relation = input;
            }
            RelationNode::Values { rows } => {
                let [row] = rows.as_slice() else { return Ok(None); };
                for expression in row {
                    let Some(column) = bound_column(expression, &empty, &[])? else { return Ok(None); };
                    columns.push(column);
                }
                break relation.schema();
            }
            _ => return Ok(None),
        }
    };
    for (output, expressions) in layers.into_iter().rev() {
        let mut projected = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let Some(column) = bound_column(&expression.expr, schema, &columns)? else { return Ok(None); };
            projected.push(column);
        }
        (schema, columns) = (output, projected);
    }
    Ok(Some(columns))
}

fn direct_parameter_type(ty: &LogicalType) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match ty {
        LogicalType::Maybe(ty) => direct_parameter_type(ty),
        LogicalType::Struct(fields) => fields.values().all(direct_parameter_type),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => direct_parameter_type(element),
        LogicalType::Union(legs) => legs.iter().all(direct_parameter_type),
        LogicalType::Null | LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 |
            ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Binary | ScalarType::FixedSizeBinary(_) | ScalarType::Uuid
            | ScalarType::DateDay | ScalarType::Timestamp { unit: rtdb_value::logical::TimeUnit::Microsecond, .. }) => true,
        _ => false,
    })
}

fn reserve_plan(relation: &Relation, settings: &rtdb_plan::QuerySettings, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let settings_bytes = settings.retained_bytes()?;
    let bytes = rtdb_plan::relation_allocation_bound(relation)?.checked_mul(2).and_then(|bytes| bytes.checked_add(settings_bytes))
        .ok_or_else(|| invalid(crate::errors::PLAN_SIZE, "Prepared plan allocation overflow"))?;
    memory.reserve(bytes)
}

enum QueryInput {
    Rows { input: ReportRows, offset: usize },
    TypedRows(Box<TypedOutputPage>),
    Columns(ColumnOutput),
    Projection { batch: Option<FundedBatch>, trace: Option<crate::trace::CursorTrace> },
}

type TypedOutputPage = dyn FnMut(&Schema, &mut Option<ResultArrowSchema>, &QueryContext) -> Result<Option<FundedBatch>> + Send;

fn uses_row_batch_limit(relation: &Relation) -> bool {
    use rtdb_plan::{Expr, JoinKind, RelationNode};
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
        let row_batched = match relation.node() {
            RelationNode::ColumnTable { expr: Expr::Parameter { .. }, .. }
            | RelationNode::Join { kind: JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single | JoinKind::Semi | JoinKind::Anti, .. } => true,
            RelationNode::Aggregate { groups, .. } => !groups.is_empty(),
            RelationNode::Sort { order_by, .. } | RelationNode::SortLimit { order_by, .. } => {
                order_by.len() > 1 && order_by.iter().any(|key| !matches!(key.expr, Expr::Column { .. }))
            }
            RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. }
            | RelationNode::Extend { expressions, .. } => expressions.iter().any(|named| {
                !rtdb_eval::is_compute_expr(&named.expr)
            }),
            _ => false,
        };
        row_batched || relation.children().into_iter().any(|child| uses_row_batch_limit(child))
    })
}

fn fills_row_batches(relation: &Relation) -> bool {
    use rtdb_plan::{BinaryOp, JoinKind, RelationNode};

    fn direct_join(left: &Relation, right: &Relation, expr: &Expr) -> bool {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match expr {
            Expr::Binary { op: BinaryOp::And, left: first, right: second } =>
                direct_join(left, right, first) && direct_join(left, right, second),
            Expr::Binary { op: BinaryOp::Eq, left: first, right: second } => {
                let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
                    (first.as_ref(), second.as_ref()) else { return false; };
                rtdb_plan::validate_equality_types(a_type, b_type).is_ok()
                    && ((left.schema().get(*a).is_some() && right.schema().get(*b).is_some())
                        || (right.schema().get(*a).is_some() && left.schema().get(*b).is_some()))
            }
            _ => false,
        })
    }

    fn uses_rows(relation: &Relation, nested: bool) -> bool {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
            let row_batched = match relation.node() {
                RelationNode::Values { .. } | RelationNode::Apply { .. } | RelationNode::Mark { .. } | RelationNode::Aggregate { .. } => true,
                RelationNode::Let { .. } => true,
                RelationNode::Join { left, right, kind, condition: Some(condition) } if *kind != JoinKind::Cross => nested
                    || !matches!(left.node(), RelationNode::Scan(_)) || !matches!(right.node(), RelationNode::Scan(_))
                    || !direct_join(left, right, condition),
                RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
                | RelationNode::Extend { input, expressions } => !matches!(input.node(), RelationNode::Scan(_))
                    && expressions.iter().any(|named| !rtdb_eval::is_compute_expr(&named.expr)),
                _ => false,
            };
            row_batched || relation.children().into_iter().any(|child| uses_rows(child, true))
        })
    }

    uses_rows(relation, false)
}

struct RowBatchedColumns {
    input: rtdb_columnar::BoxBatchCursor,
    pending: Option<(Arc<rtdb_columnar::ColumnBatch>, usize)>,
    context: Arc<QueryContext>,
}

#[async_trait::async_trait]
impl rtdb_columnar::BatchCursor for RowBatchedColumns {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        use rtdb_columnar::ColumnBatch;
        let limit = self.context.options.batch_rows;
        let memory = &self.context.memory;
        let mut sources = Vec::new();
        let mut spans = Vec::new();
        let mut rows = 0;
        let mut reservation = memory.reserve(256)?;
        while rows < limit {
            self.context.check_cancelled()?;
            let (batch, offset) = match self.pending.take() {
                Some(pending) => pending,
                None => {
                    let Some(batch) = self.input.next_batch().await? else { break; };
                    if batch.len == 0 { continue; }
                    batch.validate_readable(&self.context)?;
                    if rows == 0 && batch.len == limit { return Ok(Some(batch)); }
                    (Arc::new(batch), 0)
                }
            };
            let count = (batch.len - offset).min(limit - rows);
            if offset + count < batch.len { self.pending = Some((Arc::clone(&batch), offset + count)); }
            let bytes = (sources.len() + 1).checked_mul(256).and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(|| invalid(crate::errors::BATCH_SIZE, "Output batch inventory exceeds addressable memory"))?;
            Arc::get_mut(&mut reservation).expect("The output owns its page inventory").grow_to(bytes)?;
            sources.push(batch);
            spans.push(offset..offset + count);
            rows += count;
        }
        rtdb_columnar::gather::gather_batch_spans(sources, &spans, rows, memory)
    }
}

struct ColumnOutput {
    input: rtdb_columnar::BoxBatchCursor,
    limit: usize,
    pending: Option<(FundedBatch, usize)>,
}

type EmitColumns<'a> = dyn FnMut(&Schema, &ResultArrowSchema, &Arc<MemoryBudget>, rtdb_columnar::ColumnBatch) -> Result<FundedBatch> + Send + 'a;

impl ColumnOutput {
    async fn next(&mut self, schema: &Schema, result_arrow: &mut Option<ResultArrowSchema>, memory: &Arc<MemoryBudget>, emit: &mut EmitColumns<'_>) -> Result<Option<FundedBatch>> {
        let (batch, offset) = match self.pending.take() {
            Some(pending) => pending,
            None => loop {
                let Some(batch) = self.input.next_batch().await? else { return Ok(None); };
                if batch.len != 0 {
                    check_output_width(schema, &batch)?;
                    let arrow = ResultArrowSchema::cached(result_arrow, schema, memory)?;
                    break (emit(schema, arrow, memory, batch)?, 0);
                }
            },
        };
        let count = (batch.num_rows() - offset).min(self.limit);
        if count == batch.num_rows() { return Ok(Some(batch)); }
        let first = u32::try_from(offset).map_err(|_| invalid(crate::errors::BATCH_SIZE, "Arrow transport row offset exceeds 32 bits"))?;
        let end = u32::try_from(offset + count).map_err(|_| invalid(crate::errors::BATCH_SIZE, "Arrow transport row range exceeds 32 bits"))?;
        let _indices = memory.reserve(count.checked_mul(std::mem::size_of::<u32>())
            .ok_or_else(|| invalid(crate::errors::BATCH_SIZE, "Arrow transport selection exceeds addressable memory"))?)?;
        let selection = rtdb_columnar::Selection::Indices((first..end).collect());
        let output = batch.select(&selection, memory)?;
        if offset + count < batch.num_rows() { self.pending = Some((batch, offset + count)); }
        Ok(Some(output))
    }
}

fn row_bytes(values: &[Value], capacity: usize) -> Result<usize> {
    let spare = capacity.saturating_sub(values.len())
        .checked_mul(std::mem::size_of::<Value>())
        .and_then(|bytes| bytes.checked_add(256))
        .ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Retained row capacity overflow"))?;
    values.iter().try_fold(spare, |bytes, value| {
        bytes.checked_add(value.retained_bytes()?).ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Retained row size overflow"))
    })
}

pub struct QueryCursor { schema: Arc<RuntimeSchema>, runtime_schema: Arc<RuntimeSchema>, positioned: Option<PositionedInput>, context: Arc<QueryContext>, sample: Option<ExecutionSample>, trace: Option<crate::trace::CursorTrace>, query_span: Option<crate::trace::QueryTrace>, plan_reservation: Option<Arc<MemoryReservation>> }
impl QueryCursor {
    /// The caller reserves before allocating rows; the reservation must cover their complete retained capacities.
    /// The returned cursor owns the rows and a child cancellation scope; its parent context stays usable after cancellation.
    pub fn from_rows(schema: Schema, rows: Vec<Vec<Value>>, context: Arc<QueryContext>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        Self::from_rows_with_sample(schema, rows, context, reservation, None)
    }
    fn from_rows_with_sample(schema: Schema, rows: Vec<Vec<Value>>, context: Arc<QueryContext>, reservation: Arc<MemoryReservation>, sample: Option<ExecutionSample>) -> Result<Self> {
        let retained = rows.iter().try_fold(rows.capacity().checked_mul(std::mem::size_of::<Vec<Value>>()).ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Row container size overflow"))?, |bytes, row| {
            if row.len() != schema.len() { return Err(invalid(crate::errors::ROW_WIDTH, "Owned row differs from declared schema")); }
            bytes.checked_add(row_bytes(row, row.capacity())?).ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Owned row size overflow"))
        })?;
        if retained > reservation.bytes() { return Err(invalid(crate::errors::ROW_RESERVATION, "Owned rows exceed their memory reservation")); }
        Self::from_report_rows(&schema, ReportRows::Owned { rows: rows.into_iter(), _reservation: reservation }, context, sample)
    }
    fn from_report_rows(schema: &Schema, input: ReportRows, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        Self::from_output(schema, QueryInput::Rows { input, offset: 0 }, context, sample)
    }

    /// Builds funded Arrow pages lazily in input order with up to `context.options.batch_rows` rows per pull.
    /// `write_columns` must return one funded column per schema field with a value for every row of the page.
    /// The row reservation must cover the complete retained capacity and stays charged until the input is released.
    #[doc(hidden)]
    pub fn from_typed_rows<R: Send + 'static>(
        schema: Schema,
        rows: Vec<R>,
        context: Arc<QueryContext>,
        reservation: Arc<MemoryReservation>,
        write_columns: fn(&[R], &Arc<MemoryBudget>) -> Result<Vec<FundedColumn>>,
    ) -> Result<Self> {
        let mut retained = (rows.into_iter(), reservation);
        let input = QueryInput::TypedRows(Box::new(move |schema, cache, context| {
            let (rows, _) = &mut retained;
            let count = rows.len().min(context.options.batch_rows);
            if count == 0 {
                return Ok(None);
            }
            let page = &rows.as_slice()[..count];
            let arrow = ResultArrowSchema::cached(cache, schema, &context.memory)?;
            let columns = write_columns(page, &context.memory)?;
            rows.by_ref().take(count).for_each(drop);
            arrow.funded_batch(columns, count).map(Some)
        }));
        Self::from_output(&schema, input, context, None)
    }

    fn from_output(schema: &Schema, input: QueryInput, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        let runtime_schema = RuntimeSchema::fixed(schema, &context.memory)?;
        let sample = sample.or_else(|| Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query)));
        Ok(Self { schema: Arc::clone(&runtime_schema), runtime_schema, positioned: Some(PositionedInput::new(input)), context: context.execution_child(), sample, trace: None, query_span: None, plan_reservation: None })
    }
    pub fn schema(&self) -> &Schema { self.schema.schema() }
    pub fn context(&self) -> &Arc<QueryContext> { &self.context }

    pub fn text_statistics_footprint(&self) -> Option<crate::TextStatisticsFootprint> {
        self.context.text_bindings.as_deref().map(|bindings| bindings.footprint)
    }
    /// Batch fields derived from this execution's pinned catalog, before any rows are read.
    /// The advertised result fields remain available through `schema`.
    pub fn runtime_schema(&self) -> &Schema { self.runtime_schema.schema() }
    pub fn cancel(&mut self) { self.context.cancellation.cancel(); self.finish_trace(); self.sample = None; }
    /// Encodes one batch before returning to the transport. The encoder must
    /// return detached wire data and must not retain the borrowed Arrow buffers.
    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&FundedBatch) -> T) -> Result<Option<T>> {
        let answer = self.next_batch().await?.as_ref().map(encode);
        self.delivery_grant().await?;
        Ok(answer)
    }

    /// Rechecks the units behind batches retained by a caller after a pull or encoding.
    pub fn delivery_grant(&self) -> impl Future<Output = Result<rtdb_delivery::delivery::PlaintextDelivery>> + Send + use<> {
        let context = Arc::clone(&self.context);
        async move { context.delivery_grant().await }
    }

    pub async fn next_batch(&mut self) -> Result<Option<FundedBatch>> {
        self.next_batch_with(&mut cached_column_batch).await
    }


    async fn next_batch_with(&mut self, emit: &mut EmitColumns<'_>) -> Result<Option<FundedBatch>> {
        if let Err(error) = self.context.check_cancelled() { self.release_input(); self.record_error(); return Err(error); }
        let token = self.context.cancellation.clone();
        let owner = self.context.owner_cancellation.clone();
        if let Some(trace) = &mut self.trace { trace.start(); }
        let started = self.trace.as_ref().map(CursorTrace::pull);
        let retention = self.context.clone();
        let counter = self.context.query_cpu.clone();
        let schema = self.runtime_schema.schema();
        let mut consumed = None;
        let pull = async {
            // From the first consuming poll, this future owns the position until successful settlement.
            let Some(input) = self.positioned.take() else { return Ok(None); };
            let input = consumed.insert(input);
            let mut pull = std::pin::pin!(input.pull(schema, &retention, emit));
            let pulled = match counter {
                Some(counter) => owner.run_until_cancelled(token.run_until_cancelled(crate::query_cpu::measure(counter, pull.as_mut()))).await,
                None => owner.run_until_cancelled(token.run_until_cancelled(pull)).await,
            };
            pulled.flatten().ok_or_else(cancelled)?
        };
        let result = retention.reading(pull).await;
        let result = result.and_then(|batch| {
            self.context.catalog.check_view_lease()?;
            self.context.check_cancelled()?;
            Ok(batch)
        });
        match result {
            Ok(batch) => {
                if let (Some(trace), Some(started)) = (&mut self.trace, started) {
                    trace.completed(started, batch.as_ref().map(|batch| batch.num_rows()));
                }
                if batch.is_some() {
                    self.positioned = consumed;
                }
                Ok(batch)
            }
            Err(error) => { self.release_input(); self.record_error(); Err(error) }
        }
    }
    fn record_error(&self) { if let Some(observer) = &self.context.tracing.observer { observer.record_error(ExecutionError::Query); } }
    /// Records an error while consuming a returned batch, such as row encoding or transport writing.
    /// Do not call this for `next_batch` failures, which the cursor already records.
    pub fn record_consumer_error(&self) { self.record_error(); }
    fn release_input(&mut self) {
        self.positioned = None;
    }
    fn finish_trace(&mut self) {
        self.release_input();
        self.trace = None;
        self.query_span = None;
    }
}

struct PositionedInput {
    input: QueryInput,
    result_arrow: Option<ResultArrowSchema>,
}

impl PositionedInput {
    fn new(input: QueryInput) -> Self {
        Self { input, result_arrow: None }
    }

    async fn pull(&mut self, schema: &Schema, context: &QueryContext, emit: &mut EmitColumns<'_>) -> Result<Option<FundedBatch>> {
        let input = &mut self.input;
        let rows = match input {
            QueryInput::Projection { batch, trace } => {
                let started = trace.as_ref().map(CursorTrace::pull);
                if let Some(trace) = trace { trace.start(); }
                let batch = batch.take();
                if let (Some(trace), Some(started)) = (trace, started) { trace.completed(started, batch.as_ref().map(|batch| batch.num_rows())); }
                return Ok(batch);
            }
            QueryInput::Columns(output) => {
                return output.next(schema, &mut self.result_arrow, &context.memory, emit).await;
            }
            QueryInput::TypedRows(next) => {
                return next(schema, &mut self.result_arrow, context);
            }
            QueryInput::Rows { input, offset } => {
                let limit = context.options.batch_rows;
                match input {
                    ReportRows::Owned { rows, .. } => &rows.as_slice()[..rows.len().min(limit)],
                    ReportRows::Plan { plan, .. } => {
                        let rows = plan.rows();
                        let end = offset.saturating_add(limit).min(rows.len());
                        let page = &rows[*offset..end];
                        *offset = end;
                        page
                    }
                }
            }
        };
        if rows.is_empty() { return Ok(None); }
        let arrow = ResultArrowSchema::cached(&mut self.result_arrow, schema, &context.memory)?;
        let columns: Vec<FundedColumn> = schema.fields().iter().enumerate().map(|(column, field)| {
            copy_funded_column_refs(&field.data_type, &rows.iter().map(|row| &row[column]).collect::<Vec<_>>(), &context.memory)
        }).collect::<Result<_>>()?;
        let count = rows.len();
        if let QueryInput::Rows { input: ReportRows::Owned { rows, .. }, .. } = input {
            rows.by_ref().take(count).for_each(drop);
        }
        arrow.funded_batch(columns, count).map(Some)
    }
}

enum ReportRows {
    Owned { rows: std::vec::IntoIter<Vec<Value>>, _reservation: Arc<MemoryReservation> },
    Plan { plan: Arc<rtdb_plan::ExplainPlan>, _reservation: Arc<MemoryReservation> },
}
impl Drop for QueryCursor { fn drop(&mut self) { self.context.cancellation.cancel(); self.finish_trace(); } }

fn collect_index_declarations(
    catalog: &crate::CatalogSnapshot,
) -> Vec<rtdb_format::derived::IndexDeclaration> {
    let mut seen = std::collections::BTreeMap::new();
    for (db, database) in catalog.database_snapshots() {
        for declaration in database.index_declarations() {
            seen.entry((db.as_str(), declaration.table.clone(), declaration.name.clone()))
                .or_insert(declaration);
        }
    }
    seen.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_catalog() -> Result<crate::CatalogSnapshot> {
        let database = crate::DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        crate::CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), database)]))
    }

    fn parameter_values() -> Result<Arc<Relation>> {
        let field = rtdb_plan::Field { id: rtdb_plan::ColumnId(0), name: "a".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        Ok(Arc::new(Relation::new(Schema::new(vec![field])?, RelationNode::Values { rows: vec![vec![parameter]] })?))
    }

    #[test]
    fn queries_recharged_from_a_statement_plan_fund_their_own_emissions() -> Result<()> {
        let statement = MemoryBudget::new(1 << 24);
        let kept = PreparedQuery::new_in(parameter_values()?, &statement)?;
        let statement_bytes = statement.used_bytes();
        let integers = [LogicalType::Scalar(ScalarType::I64)];
        let (first_query, second_query) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
        let (first, second) = (kept.recharged(&first_query)?, kept.recharged(&second_query)?);
        assert!(Arc::ptr_eq(&first.compiled, &kept.compiled) && Arc::ptr_eq(&second.compiled, &kept.compiled));
        let plan_bytes = kept._plan_reservation.as_ref().unwrap().bytes();
        assert_eq!((first_query.used_bytes(), second_query.used_bytes()), (plan_bytes, plan_bytes));
        let emitted = first.emit(&integers, &first_query, EmissionMode::Execution)?;
        assert!(first_query.used_bytes() > plan_bytes);
        assert_eq!(second_query.used_bytes(), plan_bytes);
        let again = second.emit(&integers, &second_query, EmissionMode::Execution)?;
        assert!(second_query.used_bytes() > plan_bytes);
        assert_eq!(emitted.schema(), again.schema());
        assert_eq!(statement.used_bytes(), statement_bytes);
        drop((emitted, again));
        assert_eq!((first_query.used_bytes(), second_query.used_bytes()), (plan_bytes, plan_bytes));
        drop((first, second));
        assert_eq!((first_query.used_bytes(), second_query.used_bytes()), (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn an_untraced_query_opens_without_a_trace_parent_and_reads_its_rows() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_value::labels::ReaderScope::Unrestricted,
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let query = PreparedQuery::new_in(parameter_values()?, &memory)?;
        for value in [7, 8] {
            let mut cursor = query.execute(Arc::clone(&context), vec![Value::I64(value)]).await?;
            assert!(cursor.context().tracing.parent.is_none());
            let page = cursor.next_batch().await?.unwrap();
            assert_eq!(rtdb_columnar::read_value(page.as_record_batch().schema_ref().field(0), page.as_record_batch().column(0).as_ref(), 0)?, Value::I64(value));
        }
        Ok(())
    }

    /// `$1` as `a`, extended with `a IS NULL` as `b`, kept where `a` is not null, and projected as `b, a`.
    fn filtered_extension() -> Result<Arc<Relation>> {
        use rtdb_plan::{ColumnId, Field, NamedExpr, UnaryOp};
        let field = |id: u32, name: &str, data_type: LogicalType| Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type };
        let a = field(0, "a", LogicalType::Null);
        let b = field(1, "b", LogicalType::Scalar(ScalarType::Bool));
        let values = Arc::new(Relation::new(Schema::new(vec![a.clone()])?, RelationNode::Values { rows: vec![vec![Expr::Parameter { index: 0, data_type: LogicalType::Null }]] })?);
        let extended = Arc::new(values.extend(vec![NamedExpr { field: b.clone(), expr: Expr::unary(UnaryOp::IsNull, a.expression()) }])?);
        let filtered = Arc::new(extended.filter(Expr::unary(UnaryOp::IsNotNull, a.expression()))?);
        Ok(Arc::new(filtered.project(vec![NamedExpr { field: b.clone(), expr: b.expression() }, NamedExpr { field: a.clone(), expr: a.expression() }])?))
    }

    async fn rows(query: &PreparedQuery, memory: &Arc<MemoryBudget>, value: Value) -> Result<Vec<Vec<Value>>> {
        let context = QueryContext::new(empty_catalog()?, Arc::clone(memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_value::labels::ReaderScope::Unrestricted,
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let mut cursor = query.execute_columns(context, vec![value]).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                rows.push((0..batch.num_columns()).map(|column| rtdb_columnar::read_value(batch.schema_ref().field(column), batch.column(column).as_ref(), row))
                    .collect::<Result<Vec<_>>>()?);
            }
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn a_kept_plan_returns_what_a_fresh_plan_returns_across_snapshots_and_parameter_types() -> Result<()> {
        let statement = MemoryBudget::new(1 << 24);
        let kept = PreparedQuery::new_in(filtered_extension()?, &statement)?;
        let values = [Value::I64(7), Value::Utf8("x".into()), Value::Null, Value::I64(8), Value::Utf8("y".into()), Value::I64(7)];
        let mut charged = Vec::new();
        for value in values {
            let (kept_memory, fresh_memory) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
            let fresh = PreparedQuery::new(filtered_extension()?)?;
            let expected = rows(&fresh, &fresh_memory, value.clone()).await?;
            let copy = kept.recharged(&kept_memory)?;
            assert_eq!(rows(&copy, &kept_memory, value.clone()).await?, expected);
            drop(copy);
            assert_eq!((kept_memory.used_bytes(), fresh_memory.used_bytes()), (0, 0));
            charged.push(statement.used_bytes());
        }
        assert_eq!(charged[3], charged[5], "a signature already compiled is charged once");
        assert_eq!(charged[1], charged[4]);
        Ok(())
    }

    #[test]
    fn queries_of_a_kept_plan_fund_their_own_result_schema() -> Result<()> {
        let statement = MemoryBudget::new(1 << 24);
        let kept = PreparedQuery::new_in(parameter_values()?, &statement)?;
        let statement_bytes = statement.used_bytes();
        let context = |memory: &Arc<MemoryBudget>| QueryContext::new(empty_catalog()?, Arc::clone(memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_value::labels::ReaderScope::Unrestricted,
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new());
        let (first_memory, second_memory) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
        let first = kept.recharged(&first_memory)?.result_schema(context(&first_memory)?.binding())?;
        let second = kept.recharged(&second_memory)?.result_schema(context(&second_memory)?.binding())?;
        assert_eq!(first.schema(), second.schema());
        assert!(first_memory.used_bytes() > 0);
        assert!(second_memory.used_bytes() > 0);
        assert_eq!(statement.used_bytes(), statement_bytes);
        drop((first, second));
        assert_eq!((first_memory.used_bytes(), second_memory.used_bytes()), (0, 0));
        Ok(())
    }

    #[test]
    fn result_schema_binding_observes_request_and_owner_cancellation() -> Result<()> {
        let query = PreparedQuery::new(parameter_values()?)?;
        for cancel_owner in [false, true] {
            let request = tokio_util::sync::CancellationToken::new();
            let owner = tokio_util::sync::CancellationToken::new();
            let memory = MemoryBudget::new(1 << 20);
            let context = QueryContext::hosted(
                empty_catalog()?,
                crate::QueryHost::detached(),
                crate::Observation::unobserved(),
                crate::ReadSettings::at(rtdb_value::timestamp::Timestamp(10), "UTC", rtdb_value::labels::ReaderScope::Unrestricted),
                Arc::clone(&memory),
                crate::QueryOptions::default(),
                &request,
                &owner,
            )?;
            let binding = context.binding();
            if cancel_owner { owner.cancel(); } else { request.cancel(); }
            let error = query.result_schema(binding).err().expect("cancelled binding");
            assert_eq!(error.code.name, "rtdb.query-operators/query-cancelled");
            assert_eq!(memory.peak_bytes(), 0);
        }
        Ok(())
    }

    #[test]
    fn a_plan_decides_its_relation_facts_once_for_every_copy() -> Result<()> {
        let query = PreparedQuery::new(parameter_values()?)?;
        let fresh = rtdb_plan::relation_allocation_bound(query.relation())?;
        assert_eq!(query.allocation_bound()?, fresh);
        let copy = query.recharged(&MemoryBudget::new(1 << 20))?;
        assert!(Arc::ptr_eq(&copy.compiled, &query.compiled));
        assert_eq!(copy.allocation_bound()?, fresh);
        assert_eq!(copy.compiled.fact(Fact::ProjectionHasComputation, || projection_has_computation(copy.relation())),
            projection_has_computation(query.relation()));
        assert_eq!(query.compiled.fact(Fact::ProjectionHasComputation, || !projection_has_computation(query.relation())),
            projection_has_computation(query.relation()));
        Ok(())
    }

    #[test]
    fn a_plan_borrows_its_dependencies_in_first_reference_order() -> Result<()> {
        use rtdb_plan::{ColumnId, Field, JoinKind, QualifiedTable, Scan, TableBinding, TemporalFilter};
        let scan = |table: &str, column: u32| -> Result<Arc<Relation>> {
            let id = Field { id: ColumnId(column), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64) };
            let table = TableBinding::new(QualifiedTable { database: "xtdb".into(), table: rtdb_value::id::TableRef::new("public", table) }, None, Default::default());
            Ok(Arc::new(Relation::scan(Scan { table, columns: vec![id], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
                clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: vec![], nullness: Default::default(), })?))
        };
        let inner = Arc::new(Relation::join(scan("b", 1)?, scan("a", 2)?, JoinKind::Cross, None)?);
        let relation = Relation::join(scan("a", 0)?, inner, JoinKind::Cross, None)?;
        let borrowed = dependencies(&relation).into_iter().cloned().collect::<Vec<_>>();
        assert_eq!(borrowed, relation.dependencies());
        assert_eq!(borrowed.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn an_abandoned_consuming_pull_retires_its_position() -> Result<()> {
        use rtdb_columnar::{BatchCursor, ColumnBatch};
        use rtdb_value::timestamp::Timestamp;
        use tokio::sync::oneshot;

        struct Pages {
            advanced: Option<oneshot::Sender<()>>,
            later_page: Option<ColumnBatch>,
        }

        #[async_trait]
        impl BatchCursor for Pages {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
                if let Some(advanced) = self.advanced.take() {
                    advanced.send(()).unwrap();
                    std::future::pending::<()>().await;
                }
                Ok(self.later_page.take())
            }
        }

        let memory = MemoryBudget::new(1 << 20);
        let parent = tokio_util::sync::CancellationToken::new();
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, crate::QueryOptions::default(), &parent)?;
        let (advanced, reached) = oneshot::channel();
        let later_page = ColumnBatch::settled(vec![], 1, memory.reserve(256)?)?;
        let retained = Arc::downgrade(later_page.reservation());
        let input = QueryInput::Columns(ColumnOutput {
            input: Box::new(Pages { advanced: Some(advanced), later_page: Some(later_page) }),
            limit: usize::MAX,
            pending: None,
        });
        let mut cursor = QueryCursor::from_output(&Schema::default(), input, context, None)?;

        drop(cursor.next_batch());
        let mut pull = Box::pin(cursor.next_batch());
        tokio::select! {
            reached = reached => reached.unwrap(),
            _ = &mut pull => panic!("the first pull was still consuming"),
        }
        assert!(retained.upgrade().is_some());
        drop(pull);
        assert!(retained.upgrade().is_none());
        assert!(cursor.next_batch().await?.is_none());
        assert!(cursor.next_batch().await?.is_none());
        assert!(!parent.is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn columns_and_ordered_pages_share_a_funded_zero_field_schema() -> Result<()> {
        use rtdb_columnar::{BatchCursor, ColumnBatch};
        use std::collections::BTreeMap;
        use rtdb_value::timestamp::Timestamp;

        struct Pages(std::vec::IntoIter<ColumnBatch>);
        #[async_trait]
        impl BatchCursor for Pages {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.next()) }
        }

        let memory = MemoryBudget::new(1 << 20);
        let database = crate::DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        let catalog = crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, crate::QueryOptions::default(),
            &tokio_util::sync::CancellationToken::new())?;
        let runtime = RuntimeSchema::fixed(&Schema::new(vec![])?, &memory)?;
        let pages = [2, 3].into_iter().map(|rows| ColumnBatch::settled(vec![], rows, memory.reserve(256)?))
            .collect::<Result<Vec<_>>>()?;
        let pages = Box::new(Pages(pages.into_iter()));
        let input = QueryInput::Columns(ColumnOutput { input: pages, limit: usize::MAX, pending: None });
        let mut cursor = QueryCursor {
            schema: Arc::clone(&runtime), runtime_schema: runtime, positioned: Some(PositionedInput::new(input)),
            context: context.execution_child(), sample: None, trace: None, query_span: None, plan_reservation: None,
        };
        let first = cursor.next_batch().await?.unwrap();
        let second = cursor.next_batch().await?.unwrap();
        assert_eq!(first.as_record_batch().num_rows(), 2);
        assert_eq!(second.as_record_batch().num_rows(), 3);
        assert_eq!(first.as_record_batch().num_columns(), 0);
        assert!(Arc::ptr_eq(first.as_record_batch().schema_ref(), second.as_record_batch().schema_ref()));
        let charge = Arc::downgrade(cursor.positioned.as_ref().unwrap().result_arrow.as_ref().unwrap().reservation());
        let sliced = second.slice(1, 1)?;
        drop((cursor, first, second));
        assert!(charge.upgrade().is_some());
        assert!(sliced.owns_schema());
        drop(sliced);
        assert!(charge.upgrade().is_none());
        Ok(())
    }
}
