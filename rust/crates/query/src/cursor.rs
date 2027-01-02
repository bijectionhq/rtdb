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
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value}, rtdb_value::error::{Anomaly, Result}};
use rtdb_domain::claim::footprint::ClaimFootprint;

use crate::operators::expression_execution::cancelled;
use crate::{QueryBinding, QueryContext, cursor_step, execution::Execution, invalid, trace::CursorTrace};
use crate::operators::result::{ResultArrowSchema, cached_column_batch, check_output_width};
use rtdb_eval::parameters::BoundParameters;
use crate::operators::{CompiledQuery, ParameterProjection};
use crate::join_statistics::{JoinStatistics, RecordStatistics};
use crate::operators::{EmittedRelation, RuntimeSchema};

#[derive(Clone)]
pub struct PreparedQuery { physical: Arc<PhysicalNode>, settings: Arc<rtdb_plan::QuerySettings>, output: QueryOutput, required_parameter_count: usize, _plan_reservation: Option<Arc<MemoryReservation>>,
    checked_tables: Arc<std::sync::OnceLock<crate::context::DatabaseSnapshotIdentity>>,
    compiled: Arc<CompiledQuery>, join_statistics: Option<Arc<JoinStatistics>>, assumed: Option<Arc<Assumed>> }

/// The constants that a plan assumes to have a value, and the query as it was written.
struct Assumed {
    constants: Vec<Expr>,
    written: Arc<Relation>,
    /// The plan for the executions in which a constant has none. It holds no parameter's value, and no other execution
    /// uses it.
    unassuming: std::sync::OnceLock<PreparedQuery>,
}

impl Assumed {
    fn over(constants: Vec<Expr>, written: Arc<Relation>) -> Option<Arc<Self>> {
        (!constants.is_empty()).then(|| Arc::new(Self { constants, written, unassuming: std::sync::OnceLock::new() }))
    }
}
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
        let rtdb_plan::Assuming { plan, constants } = rtdb_plan::prepare_assuming_constants(Arc::clone(&relation), decorrelates())?;
        let assumed = Assumed::over(constants, relation);
        let relation = plan;
        let required_parameter_count = cursor_step::required_parameter_count(0, relation.parameter_count(), settings.parameter_count());
        Ok(Self { physical: PhysicalNode::lower(relation), settings: Arc::new(settings), output: QueryOutput::Rows, required_parameter_count,
            _plan_reservation: None, checked_tables: Arc::default(), compiled: Arc::new(CompiledQuery::new()), join_statistics: None, assumed })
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
        let lexical_parameters = lexical_parameter_count(&prepared.parameter_types)?;
        let (relation, mode) = prepared_relation_and_mode(prepared.statement)?;
        let mut plan_reservation = reserve_plan(&relation, &prepared.settings, memory)?;
        let mut join_statistics = JoinStatistics::default();
        let rtdb_plan::Assuming { plan, constants } = rtdb_plan::prepare_assuming_constants(Arc::clone(&relation), decorrelates())?;
        let assumed = Assumed::over(constants, relation);
        let physical = lower_prepared_physical(plan, mode, catalog, &mut join_statistics, &mut plan_reservation)?;
        let relation = physical.logical();
        let output = query_output_for(mode, &physical, memory)?;
        relation.validate()?;
        let required_parameter_count = cursor_step::required_parameter_count(
            lexical_parameters, relation.parameter_count(), prepared.settings.parameter_count(),
        );
        let compiled = Arc::new(CompiledQuery::new());
        Ok(Self { physical, settings: Arc::new(prepared.settings), output, required_parameter_count, _plan_reservation: Some(plan_reservation), compiled,
            checked_tables: Arc::default(), join_statistics: join_statistics.into_recorded(), assumed })
    }

    /// The plan for an execution that waits for `parameters`: another one where a constant that this plan assumes to have a
    /// value fails, so that the constant fails the query only if a row asks for it.
    fn for_execution(&self, context: &QueryContext, parameters: rtdb_eval::Parameters<'_>) -> Result<&Self> {
        let Some(assumed) = &self.assumed else { return Ok(self) };
        if matches!(self.output, QueryOutput::Plan(_))
            || crate::operators::expression_execution::constants_have_values(context, parameters, &assumed.constants)?
        {
            return Ok(self);
        }
        if let Some(query) = assumed.unassuming.get() { return Ok(query); }
        let physical = PhysicalNode::lower(rtdb_plan::prepare(Arc::clone(&assumed.written), decorrelates())?);
        let _plan_reservation = self._plan_reservation.as_ref()
            .map(|reservation| reserve_plan(physical.logical(), &self.settings, reservation.budget())).transpose()?;
        let query = Self { physical, _plan_reservation, checked_tables: Arc::default(), compiled: Arc::new(CompiledQuery::new()),
            join_statistics: None, assumed: None, ..self.clone() };
        Ok(assumed.unassuming.get_or_init(|| query))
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
        let declared = self.compiled.declared(self.relation(), types.len());
        let execution_types = declared.declared_field_types(types, EmissionMode::Execution);
        let parameters = BoundParameters::from_arrow(batch.clone(), row, execution_types, &context.memory)?;
        Ok(self.scan_claim_footprint(context, parameters.as_parameters(), true))
    }

    fn scan_claim_footprint(&self, context: &QueryContext, arguments: rtdb_eval::Parameters<'_>, track_catalog: bool) -> ClaimFootprint {
        // The claim is of the plan that the execution runs. Where that is not known, it covers everything.
        match self.for_execution(context, arguments) {
            Ok(query) => query.claimed(context, arguments, track_catalog),
            Err(_) => ClaimFootprint::default(),
        }
    }

    fn claimed(&self, context: &QueryContext, arguments: rtdb_eval::Parameters<'_>, track_catalog: bool) -> ClaimFootprint {
        if self.compiled.reads(&self.physical).reads_database(track_catalog) {
            return ClaimFootprint::default();
        }
        let keys = rtdb_plan::access::ScanKeys::of(self.relation(), &crate::scan_admission::ScanParameters(arguments), |name| {
            Ok(Arc::new(context.catalog.database(&name.database)?.row_iids(&name.table)?))
        });
        let database = &context.catalog.default_database;
        let at_cut = catalog_database_at_cut(context, database);
        keys.map_or_else(|_| ClaimFootprint::default(), |keys| keys.claim_footprint(database, at_cut))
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
        let emitted = self.compiled.emit_schema(&self.physical, parameter_fields, binding.memory, EmissionMode::ArrowFields)?;
        match &self.output {
            QueryOutput::Rows => Ok(emitted),
            QueryOutput::Plan(plan) => RuntimeSchema::fixed(&plan.schema, binding.memory),
            QueryOutput::Analyze(schema) => RuntimeSchema::fixed(schema, binding.memory),
        }
    }
    /// Opens referenced materializations before returning; ANALYZE consumes and closes the query first.
    /// Dropping this future releases partially opened cursors and their reservations.
    pub async fn execute(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.open(context, parameters, true).await
    }
    /// Opens the query with one output batch for each column batch where the whole plan runs a column at a time,
    /// keeping each column already in the result's layout rather than copying its cells; otherwise as `execute`.
    pub async fn execute_columns(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.open(context, parameters, false).await
    }

    /// Preserves the row client's batch boundaries while using Arrow operators for supported plans.
    pub async fn execute_column_rows(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.open(context, parameters, true).await
    }

    /// Opens the query with one row of a bound Arrow batch.
    pub async fn execute_arrow_columns(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType]) -> Result<QueryCursor> {
        self.execute_arrow_columns_with_claim(context, batch, row, types, None).await
    }

    pub async fn execute_arrow_columns_with_claim(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType],
                                                  claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, false, claim))
        });
        measured_open(retention, open).await
    }

    pub async fn execute_arrow_column_rows(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType]) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, true, None))
        });
        measured_open(retention, open).await
    }

    pub fn is_parameter_projection(&self) -> bool {
        self.parameter_projection().is_some()
    }

    fn parameter_projection(&self) -> Option<&ParameterProjection> {
        if !cursor_step::parameter_projection_eligible(
            matches!(self.output, QueryOutput::Rows),
            self.settings.as_ref() == &rtdb_plan::QuerySettings::default(),
            self.required_parameter_count,
        ) {
            return None;
        }
        self.compiled.parameter_projection(self.relation())
    }

    /// Opens a pure parameter projection using the bound arrays when their fields have the emitted layout.
    pub async fn execute_parameter_projection(
        &self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType],
    ) -> Result<Option<QueryCursor>> {
        measured_open(Arc::clone(&context), Box::pin(async { self.open_parameter_projection(context, arguments, types) })).await
    }

    fn open_parameter_projection(
        &self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType],
    ) -> Result<Option<QueryCursor>> {
        let batch = arguments.as_record_batch();
        if !cursor_step::parameter_projection_batch_ready(
            batch.num_rows(), batch.num_columns(), types.len(), self.required_parameter_count,
        ) {
            return Ok(None);
        }
        let Some(projection) = self.parameter_projection() else { return Ok(None); };
        if !types.iter().all(direct_parameter_type) { return Ok(None); }
        let context = context.execution_child_with_memory(Arc::clone(&context.memory));
        let operator = projection_operator_context(&context);
        let schema = self.emit_result_schema(operator.binding(), types)?;
        let runtime_schema = self.compiled.emit_schema(&self.physical, types, &operator.memory, EmissionMode::Execution)?;
        let Some(projected) = self.build_parameter_projection_batch(projection, arguments, &operator, runtime_schema.schema())? else {
            return Ok(None);
        };
        Ok(Some(self.finish_parameter_projection_cursor(schema, runtime_schema, projected, context, operator)))
    }

    fn build_parameter_projection_batch(
        &self, projection: &ParameterProjection, arguments: &FundedBatch, operator: &Arc<QueryContext>, logical: &Schema,
    ) -> Result<Option<FundedBatch>> {
        let memory = &operator.memory;
        let computed = match projection {
            ParameterProjection::Direct(_) => None,
            ParameterProjection::Computed(_) => {
                let Some(columns) = self.compute_projection_columns(arguments, operator)? else { return Ok(None); };
                Some(columns)
            }
        };
        let arrow = ResultArrowSchema::new(logical, 0..logical.len(), &|_| false, memory)?;
        let fields = arrow.schema().fields();
        let sources = fields.iter().enumerate().map(|(position, field)| {
            (field, projection_source_at(projection, arguments, computed.as_ref(), position))
        });
        // Check the whole layout before the first copy can read a cell or refuse its allocation.
        if !sources.clone().all(|(field, source)| source.is_some_and(|(source, actual)| {
            field.data_type() == source.array().data_type() && field.metadata() == actual.metadata()
        })) {
            return Ok(None);
        }
        let bytes = fields.len().checked_mul(size_of::<FundedColumn>())
            .and_then(|bytes| bytes.checked_add(size_of::<FundedBatch>() + 256)).ok_or_else(parameter_projection_size)?;
        let mut reservation = memory.reserve(bytes)?;
        let page = crate::owned_charge(&mut reservation)?;
        let mut columns = Vec::with_capacity(fields.len());
        for (field, source) in sources {
            let Some((source, _)) = source else { return Ok(None); };
            columns.push(project_parameter_array(field, source, arguments, page)?);
        }
        arrow.funded_batch_with_page_reservation(columns, 1, reservation, memory).map(Some)
    }

    fn compute_projection_columns(
        &self, arguments: &FundedBatch, operator: &Arc<QueryContext>,
    ) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let batch = arguments.as_record_batch();
        let bytes = self.allocation_bound()?
            .checked_add(rtdb_columnar::ipc::schema_translation_bound(batch.schema_ref())?)
            .ok_or_else(parameter_projection_size)?;
        let scratch = operator.memory.reserve(bytes)?;
        project_bound_columns(self.relation(), arguments, operator, scratch)
    }

    fn finish_parameter_projection_cursor(
        &self, schema: Arc<RuntimeSchema>, runtime_schema: Arc<RuntimeSchema>,
        projected: FundedBatch, context: Arc<QueryContext>, operator: Arc<QueryContext>,
    ) -> QueryCursor {
        let query_span = crate::trace::QueryTrace::start(&context);
        let parent = query_span.as_ref().map(|span| span.context());
        let operator = operator.under_span(parent);
        let operator_trace = crate::trace::operator_trace(&self.physical, &operator);
        let context = Arc::clone(&context).under_span(parent);
        let trace = crate::trace::CursorTrace::new(&context, "output", "query.cursor.output", true);
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        QueryCursor {
            schema, runtime_schema,
            position: Position::At(PositionedInput::new(QueryInput::Projection { batch: Some(projected), trace: operator_trace })),
            context, sample, trace, query_span, plan_reservation: self._plan_reservation.clone(),
        }
    }

    async fn open(&self, context: Arc<QueryContext>, parameters: Vec<Value>, fill_row_batches: bool) -> Result<QueryCursor> {
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_retained(context, parameters, fill_row_batches))
        });
        measured_open(retention, open).await
    }

    async fn open_retained(&self, context: Arc<QueryContext>, mut parameters: Vec<Value>, fill_row_batches: bool) -> Result<QueryCursor> {
        if !cursor_step::parameters_sufficient(parameters.len(), self.required_parameter_count) {
            return Err(invalid(crate::errors::MISSING_PARAMETER, "Query has fewer parameters than its prepared plan"));
        }
        let deps = self.compiled.reads(&self.physical).tables();
        let context = context.open_statement(deps.as_slice()).await?;
        self.check_dependencies(&context, deps.as_slice())?;
        drop(deps);
        let bound = parameters.iter().try_fold(self.allocation_bound()?, |bytes, value| {
            cursor_step::checked_param_value_bound(bytes, value.retained_bytes()?)
                .ok_or_else(|| invalid(crate::errors::PARAMETER_SIZE, "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let declared = self.compiled.declared(self.relation(), parameters.len());
        let schema = self.emit_result_schema(context.binding(), &declared.declared_value_types(&parameters, EmissionMode::ArrowFields))?;
        parameters.iter_mut().try_for_each(rtdb_columnar::admit_execution_value)?;
        self.open_bound(context, schema, fill_row_batches, move |memory| {
            let types = declared.declared_value_types(&parameters, EmissionMode::Execution);
            let result = BoundParameters::new(parameters, types, memory);
            drop(temporary);
            result
        }).await
    }

    async fn open_arrow(&self, context: Arc<QueryContext>, batch: FundedBatch, row: usize, types: &[LogicalType],
                        fill_row_batches: bool, claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        if !cursor_step::parameters_sufficient(types.len(), self.required_parameter_count) {
            return Err(invalid(crate::errors::MISSING_PARAMETER, "Query has fewer parameters than its prepared plan"));
        }
        let bound = types.iter().try_fold(self.allocation_bound()?, |bytes, ty| {
            cursor_step::checked_param_type_bound(bytes, ty.retained_bytes()?)
                .ok_or_else(|| invalid(crate::errors::PARAMETER_SIZE, "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let declared = self.compiled.declared(self.relation(), types.len());
        let execution_types = declared.declared_field_types(types, EmissionMode::Execution);
        let mut parameters = BoundParameters::from_arrow(batch, row, execution_types, &context.memory)?;
        let deps = self.compiled.reads(&self.physical).tables();
        let context = context.open_statement(deps.as_slice()).await?;
        if let Some(claim) = claim { *claim = self.claim_footprint(&context, parameters.as_parameters()); }
        self.check_dependencies(&context, deps.as_slice())?;
        drop(deps);
        let schema = self.emit_result_schema(context.binding(), &declared.declared_field_types(types, EmissionMode::ArrowFields))?;
        drop(temporary);
        parameters.use_execution_budget(&context.memory);
        self.open_bound(context, schema, fill_row_batches, |_| Ok(parameters)).await
    }

    fn allocation_bound(&self) -> Result<usize> { self.compiled.allocation_bound(self.relation()) }

    fn check_dependencies(&self, context: &QueryContext, deps: &[&rtdb_plan::TableBinding]) -> Result<()> {
        // The statement has already opened its tables. Repeated binds at that same capture
        // can share the schema comparison without retaining a snapshot or any rows.
        let checked = self.checked_tables.get();
        if checked.is_some_and(|source| source.matches_stored_bindings(&context.catalog)) { return Ok(()); }
        let mut stored = checked.is_none() && !deps.is_empty();
        for dependency in deps {
            let current = context.catalog.table(&dependency.name)?;
            stored = stored && dependency.source().is_stored() && current.as_ref().is_some_and(|table| table.source().is_stored());
            let verdict = cursor_step::dependency_verdict(
                current.is_some(),
                dependency.oid.is_none() && dependency.columns.is_empty(),
                current.as_ref().is_some_and(|table| table.reads_as(dependency)),
            );
            match verdict {
                cursor_step::DependencyVerdict::Valid | cursor_step::DependencyVerdict::SkipEmpty => {}
                cursor_step::DependencyVerdict::MissingTable => {
                    return Err(invalid(crate::errors::STALE_PLAN, "Prepared table is no longer present"));
                }
                cursor_step::DependencyVerdict::ChangedSchema => {
                    return Err(invalid(crate::errors::STALE_PLAN, "Prepared table OID or column types changed; prepare against the execution snapshot"));
                }
            }
        }
        if stored { self.checked_tables.get_or_init(|| context.catalog.database_snapshot_identity()); }
        Ok(())
    }

    async fn open_bound(&self, context: Arc<QueryContext>, schema: Arc<RuntimeSchema>, fill_row_batches: bool,
        bind: impl FnOnce(&Arc<MemoryBudget>) -> Result<BoundParameters>) -> Result<QueryCursor> {
        let context = context.execution_child_with_memory(Arc::clone(&context.memory));
        let query_span = crate::trace::QueryTrace::start(&context);
        let context = match &query_span {
            None if context.tracing.parent.is_none() => context,
            span => Arc::clone(&context).under_span(span.as_ref().map(|span| span.context())),
        };
        if let QueryOutput::Plan(prepared) = &self.output {
            let plan = if !self.compiled.reads(&self.physical).has_tables() {
                Arc::clone(prepared)
            } else {
                let claimed = self.claimed_relation(&context)?;
                let access = PhysicalNode::lower_with_scan_paths(claimed, &|scan| {
                    crate::point_read::access_path::AccessPathSelection::planned(scan, &context.catalog)
                });
                rtdb_plan::ExplainPlan::with_access(&self.physical, &access, &context.memory)?
            };
            let reservation = context.memory.reserve(plan.copy_bound()?)?;
            let mut cursor = QueryCursor::from_report_rows(&plan.schema, ReportRows::Plan { plan: Arc::clone(&plan), _reservation: reservation }, context, None)?;
            cursor.query_span = query_span;
            cursor.plan_reservation = self._plan_reservation.clone();
            return Ok(cursor);
        }
        let parameters = Arc::new(bind(&context.memory)?);
        self.for_execution(&context, parameters.as_parameters())?.run(context, schema, fill_row_batches, parameters, query_span).await
    }

    async fn run(&self, context: Arc<QueryContext>, schema: Arc<RuntimeSchema>, fill_row_batches: bool,
        parameters: Arc<BoundParameters>, query_span: Option<crate::trace::QueryTrace>) -> Result<QueryCursor> {
        let runtime_schema = self.emit_runtime_schema(&context, parameters.types())?;
        let analysis = self.maybe_analysis_node(runtime_schema.physical(), &context)?;
        let relation = runtime_schema.relation();
        let scored = if Arc::ptr_eq(relation, self.relation()) {
            self.compiled.reads(&self.physical).has_search_score()
        } else {
            crate::text_score_admission::has_search_score(relation)
        };
        let (context, execution) = open_execution_with_text_scores(
            context, parameters, scored.then_some(relation.as_ref()), analysis.clone(),
        ).await?;
        let input = self.build_column_input(Arc::clone(&runtime_schema), execution, Arc::clone(&context), fill_row_batches).await?;
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        if let (QueryOutput::Analyze(schema), Some(analysis)) = (&self.output, analysis) {
            return finish_analyze_boxed(
                schema.clone(), analysis, input, Arc::clone(&context),
                context.owner_cancellation.clone(), context.cancellation.clone(),
                sample, query_span, self._plan_reservation.clone(),
            ).await;
        }
        let trace = crate::trace::CursorTrace::new(&context, "output", "query.cursor.output", true);
        Ok(QueryCursor { schema, runtime_schema: runtime_schema.output(), position: Position::At(PositionedInput::new(input)), context, sample, trace, query_span, plan_reservation: self._plan_reservation.clone() })
    }

    fn claimed_relation(&self, context: &QueryContext) -> Result<Arc<Relation>> {
        let reads = self.compiled.reads(&self.physical);
        let declarations = if context.side_indexes().is_empty() || context.visibility().restricts_table() {
            std::collections::BTreeMap::new()
        } else {
            collect_index_declarations(&context.catalog, reads.scan_bindings())
        };
        // A claim on any occurrence, including a repeated scan, must be reselected at this cut.
        if declarations.is_empty() && !reads.has_index_claims() { return Ok(Arc::clone(self.relation())); }
        let providers = context.side_indexes().claim_providers();
        rtdb_plan::side_index::attach_claims_where(Arc::clone(self.relation()), &providers, &declarations, &|scan| {
            scan.nullness.is_empty()
                && crate::point_read::access_path::AccessPathSelection::planned(scan, &context.catalog) != rtdb_plan::ScanPath::Points
        })
    }

    fn emit_runtime_schema(&self, context: &QueryContext, types: &[LogicalType]) -> Result<Arc<EmittedRelation>> {
        let claimed = self.claimed_relation(context)?;
        if Arc::ptr_eq(&claimed, self.relation()) {
            self.emit(types, &context.memory, EmissionMode::Execution)
        } else {
            EmittedRelation::derive(claimed, types, &context.memory)
        }
    }

    fn maybe_analysis_node(&self, physical: &PhysicalNode, context: &Arc<QueryContext>) -> Result<Option<Arc<crate::analysis::AnalysisNode>>> {
        if matches!(&self.output, QueryOutput::Analyze(_)) || crate::context::operator_evidence_enabled(context) {
            crate::analysis::AnalysisNode::new(physical, context).map(Some)
        } else {
            Ok(None)
        }
    }

    async fn build_column_input(
        &self, operators: Arc<EmittedRelation>, execution: Execution, context: Arc<QueryContext>, fill_row_batches: bool,
    ) -> Result<QueryInput> {
        let cancellation = context.cancellation.clone();
        let owner = context.owner_cancellation.clone();
        owner.run_until_cancelled(cancellation.run_until_cancelled(async {
            let Some(input) = crate::open_columns::build_columns(Arc::clone(&operators), execution).await? else {
                return Err(invalid(crate::errors::COLUMN_PLAN, "Query could not open as Arrow"));
            };
            let row_batches = self.compiled.row_batches(operators.physical());
            match cursor_step::row_batch_mode(fill_row_batches, row_batches.fill, row_batches.limit, context.options.batch_rows) {
                cursor_step::RowBatchMode::WrapRowBatched => {
                    let input = Box::new(RowBatchedColumns { input, pending: None, context: Arc::clone(&context) });
                    Ok(QueryInput::Columns(ColumnOutput { input, limit: usize::MAX, pending: None }))
                }
                cursor_step::RowBatchMode::Limited(limit) => {
                    Ok(QueryInput::Columns(ColumnOutput { input, limit, pending: None }))
                }
                cursor_step::RowBatchMode::Unbounded => {
                    Ok(QueryInput::Columns(ColumnOutput { input, limit: usize::MAX, pending: None }))
                }
            }
        })).await.flatten().ok_or_else(cancelled)?
    }
}

fn lexical_parameter_count(types: &std::collections::BTreeMap<usize, LogicalType>) -> Result<usize> {
    match types.keys().next_back() {
        Some(index) => index.checked_add(1).ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "Prepared parameter count overflow")),
        None => Ok(0),
    }
}

fn prepared_relation_and_mode(statement: rtdb_plan::Statement) -> Result<(Arc<Relation>, Option<rtdb_plan::ExplainMode>)> {
    match statement {
        rtdb_plan::Statement::Query(relation) => Ok((relation, None)),
        rtdb_plan::Statement::Explain { relation, mode } => Ok((relation, Some(mode))),
        _ => Err(invalid(crate::errors::NOT_A_QUERY, "Statement does not produce a query result")),
    }
}

fn lower_prepared_physical(
    plan: Arc<Relation>, mode: Option<rtdb_plan::ExplainMode>, catalog: Option<&crate::CatalogSnapshot>,
    join_statistics: &mut JoinStatistics, plan_reservation: &mut Arc<MemoryReservation>,
) -> Result<Arc<PhysicalNode>> {
    let Some(catalog) = catalog else { return Ok(PhysicalNode::lower(plan)); };
    let reservation = crate::owned_charge(plan_reservation)?;
    let explain_plan = matches!(mode, Some(rtdb_plan::ExplainMode::Plan));
    let path = |scan: &rtdb_plan::Scan| {
        if explain_plan {
            crate::point_read::access_path::AccessPathSelection::planned(scan, catalog)
        } else {
            rtdb_plan::ScanPath::planned(&scan.access)
        }
    };
    rtdb_plan::order_with_statistics(plan, &mut RecordStatistics { catalog, counts: join_statistics, reservation }, path)
}

fn query_output_for(
    mode: Option<rtdb_plan::ExplainMode>, physical: &PhysicalNode, memory: &Arc<MemoryBudget>,
) -> Result<QueryOutput> {
    match mode {
        None => Ok(QueryOutput::Rows),
        Some(rtdb_plan::ExplainMode::Plan) => rtdb_plan::ExplainPlan::new(physical, memory).map(QueryOutput::Plan),
        Some(rtdb_plan::ExplainMode::Analyze) => rtdb_plan::explain_analyze_schema().map(QueryOutput::Analyze),
    }
}

fn catalog_database_at_cut(context: &QueryContext, database: &str) -> bool {
    // A cap below the cut shows versions that have ended at the cut.
    context.catalog.database(database).is_ok_and(|read| read.snapshots().all(|snapshot| {
        snapshot.system_time_cap().is_none_or(|cap| snapshot.tx_basis().is_some_and(|head| cap >= head.system_time))
    }))
}

fn projection_operator_context(context: &Arc<QueryContext>) -> Arc<QueryContext> {
    if context.tracing.query_tracer().is_some() { context.operator_scope() } else { Arc::clone(context) }
}

#[derive(Clone, Copy)]
enum ProjectionSource<'a> {
    Argument(&'a FundedColumn),
    Computed(&'a ArrayRef),
}

impl<'a> ProjectionSource<'a> {
    fn array(self) -> &'a ArrayRef {
        match self {
            Self::Argument(column) => column.array(),
            Self::Computed(array) => array,
        }
    }
}

fn projection_source_at<'a>(
    projection: &ParameterProjection, arguments: &'a FundedBatch,
    computed: Option<&'a rtdb_columnar::ColumnBatch>, position: usize,
) -> Option<(ProjectionSource<'a>, &'a ArrowField)> {
    if let Some(index) = projection.argument(position) {
        let column = arguments.columns().get(index)?;
        return Some((ProjectionSource::Argument(column), arguments.schema().fields().get(index)?.as_ref()));
    }
    match computed?.columns.get(position) {
        Some(rtdb_columnar::Column::Arrow { array, field, .. }) if array.len() == 1 => {
            Some((ProjectionSource::Computed(array), field.as_ref()))
        }
        _ => None,
    }
}

async fn open_execution_with_text_scores(
    mut context: Arc<QueryContext>, parameters: Arc<BoundParameters>, scored: Option<&Relation>,
    analysis: Option<Arc<crate::analysis::AnalysisNode>>,
) -> Result<(Arc<QueryContext>, Execution)> {
    let outer = crate::operators::expression_execution::OuterRows::empty(&context.memory)?;
    let mut execution = Execution { context: Arc::clone(&context), parameters, outer, bindings: None, analysis };
    if let Some(relation) = scored
        && let Some(bindings) = crate::text_score_admission::open_boxed(relation, &execution).await?
    {
        Arc::make_mut(&mut context).text_bindings = Some(Arc::new(bindings));
        execution.context = Arc::clone(&context);
    }
    Ok((context, execution))
}

#[cold]
#[allow(clippy::too_many_arguments)]
fn finish_analyze_boxed(
    schema: Schema,
    analysis: Arc<crate::analysis::AnalysisNode>,
    input: QueryInput,
    context: Arc<QueryContext>,
    owner: tokio_util::sync::CancellationToken,
    cancellation: tokio_util::sync::CancellationToken,
    sample: Option<ExecutionSample>,
    query_span: Option<crate::trace::QueryTrace>,
    plan_reservation: Option<Arc<MemoryReservation>>,
) -> futures::future::BoxFuture<'static, Result<QueryCursor>> {
    Box::pin(async move {
        match input {
            QueryInput::Columns(ColumnOutput { mut input, .. }) => {
                while owner.run_until_cancelled(cancellation.run_until_cancelled(input.next_batch())).await.flatten().ok_or_else(cancelled)??.is_some() {
                    context.check_cancelled()?;
                }
            }
            QueryInput::Rows { .. } | QueryInput::Projection { .. } => return Err(invalid(crate::errors::ANALYSIS_INPUT, "Query analysis requires an execution cursor")),
        }
        let peak = context.memory.peak_bytes();
        let reservation = context.memory.reserve(analysis.output_bound()?)?;
        let rows = analysis.rows(peak)?;
        let mut cursor = QueryCursor::from_rows_with_sample(schema, rows, context, reservation, sample)?;
        cursor.query_span = query_span;
        cursor.plan_reservation = plan_reservation;
        Ok(cursor)
    })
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

fn parameter_projection_size() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::PARAMETER_SIZE, "Projected parameters exceed addressable memory")
}

fn project_parameter_array(
    field: &ArrowField, source: ProjectionSource<'_>, arguments: &FundedBatch,
    page: &mut MemoryReservation,
) -> Result<FundedColumn> {
    let array = source.array();
    if cursor_step::parameter_view_allowed(
        array.nulls().is_some(),
        array.data_type() == &DataType::Boolean,
        rtdb_columnar::nested_layout(array.data_type()),
    ) && let Some(view) = try_view_parameter_array(source, arguments, page)?
    {
        return Ok(view);
    }
    copy_parameter_cell(field, array, page)
}

fn try_view_parameter_array(
    source: ProjectionSource<'_>, arguments: &FundedBatch, page: &mut MemoryReservation,
) -> Result<Option<FundedColumn>> {
    let array = source.array();
    let retained = page.bytes();
    if array.len() != 1 || array.data_type() == &DataType::Null {
        let descriptors = array.get_array_memory_size().checked_sub(array.get_buffer_memory_size())
            .and_then(|bytes| bytes.checked_add(64)).ok_or_else(parameter_projection_size)?;
        page.extend(descriptors)?;
    }
    if array.data_type() == &DataType::Null {
        return FundedColumn::bufferless(Arc::new(arrow_array::NullArray::new(1))).map(Some);
    }
    let view = match source {
        ProjectionSource::Argument(column) if column.len() == 1 => Some(column.clone()),
        ProjectionSource::Argument(column) => Some(column.slice(0, 1)?),
        ProjectionSource::Computed(array) => arguments.try_view_column(Arc::clone(array)),
    };
    if let Some(view) = view {
        // A transport slice can share a whole upload through its reservation even when its buffers look small.
        let owners = view.owners().iter().map(|owner| owner.reservation());
        let backing = rtdb_columnar::distinct_charges(owners, page.budget())?.max(array.get_buffer_memory_size());
        let visible = if backing <= cursor_step::PARAMETER_PROJECTION_RETENTION_SLACK {
            None
        } else {
            view.array().to_data().get_slice_memory_size().ok()
        };
        if cursor_step::parameter_backing_lends_view(backing, visible) { return Ok(Some(view)); }
    }
    page.settle_to(retained)?;
    Ok(None)
}

fn copy_parameter_cell(
    field: &ArrowField, array: &ArrayRef, page: &mut MemoryReservation,
) -> Result<FundedColumn> {
    let bound = cursor_step::checked_copy_cell_bound(
        estimate_copy_cell_bytes(field, array.as_ref(), 0)?,
        field.size(),
    ).ok_or_else(parameter_projection_size)?;
    let scratch = page.budget().reserve(bound)?;
    let copy = copy_nullable_cells(&[array.as_ref()], &[Some((0, 0))])?;
    let (column, residual) = FundedColumn::admit_relayout(copy, scratch, None, &[], None, false)?;
    if let Some(mut residual) = residual {
        page.absorb(crate::owned_charge(&mut residual)?)?;
    }
    Ok(column)
}

fn project_bound_columns(
    relation: &Relation, arguments: &FundedBatch, context: &QueryContext, scratch: Arc<MemoryReservation>,
) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    let types = arguments.as_record_batch().schema_ref().fields().iter()
        .map(|field| rtdb_columnar::from_field(field.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let bound_params = BoundParameters::from_arrow(arguments.clone(), 0, types, &context.memory)?;
    let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory)?;
    let cancellation = crate::operators::expression_execution::TokenCancellation {
        query: &context.cancellation,
        owner: &context.owner_cancellation,
    };
    let names = rtdb_lang::CatalogNamesAdapter { catalog: Some(&context.catalog), scope: &scope };
    let eval_ctx = context.session_env.eval_context(
        context.statement_instant, &context.memory, &scope, &cancellation, &names, context.entropy(),
    );
    let Some((base_schema, base_row, layers)) = collect_projection_layers(relation) else { return Ok(None); };
    let empty = Schema::default();
    let unit = rtdb_columnar::ColumnBatch::sharing(Vec::new(), 1, scratch);
    let Some(mut columns) = eval_projection_layer(base_row.iter(), &empty, &unit, &bound_params, &eval_ctx, context)? else {
        return Ok(None);
    };
    let mut schema = base_schema;
    for (output, expressions) in layers.into_iter().rev() {
        let expressions = expressions.iter().map(|named| &named.expr);
        let Some(projected) = eval_projection_layer(expressions, schema, &columns, &bound_params, &eval_ctx, context)? else {
            return Ok(None);
        };
        (schema, columns) = (output, projected);
    }
    Ok(Some(columns))
}

type ProjectionLayer<'a> = (&'a Schema, &'a [rtdb_plan::NamedExpr]);

fn collect_projection_layers(mut relation: &Relation) -> Option<(&Schema, &[Expr], Vec<ProjectionLayer<'_>>)> {
    let mut layers = Vec::new();
    loop {
        match relation.node() {
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                layers.push((relation.schema(), expressions.as_slice()));
                relation = input;
            }
            RelationNode::Values { rows } => {
                let [row] = rows.as_slice() else { return None; };
                return Some((relation.schema(), row.as_slice(), layers));
            }
            _ => return None,
        }
    }
}

fn eval_projection_layer<'a>(
    expressions: impl ExactSizeIterator<Item = &'a Expr>, schema: &Schema, input: &rtdb_columnar::ColumnBatch,
    bound_params: &BoundParameters, eval_ctx: &rtdb_lang::EvalContext<'_>, context: &QueryContext,
) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    let mut columns = Vec::with_capacity(expressions.len());
    let mut owners = Vec::with_capacity(expressions.len());
    for expression in expressions {
        let Some((column, owner)) = eval_bound_column(expression, schema, input, bound_params, eval_ctx, context)? else {
            return Ok(None);
        };
        columns.push(column);
        owners.push(owner);
    }
    // The plan and translated argument schema fund layer metadata. Each column keeps its own buffers funded.
    Ok(Some(rtdb_columnar::ColumnBatch::from_funded_parts(columns, 1, Arc::clone(input.reservation()), owners)))
}

fn eval_bound_column(
    expr: &Expr, schema: &Schema, input: &rtdb_columnar::ColumnBatch,
    bound_params: &BoundParameters, eval_ctx: &rtdb_lang::EvalContext<'_>, context: &QueryContext,
) -> Result<Option<(rtdb_columnar::Column, Arc<MemoryReservation>)>> {
    if let Expr::Parameter { index, .. } = expr {
        let Some((batch, row)) = bound_params.arrow_input(*index) else { return Ok(None); };
        let column = batch.column(*index)?;
        let cell = if column.len() == 1 { column.clone() } else { column.slice(row, 1)? };
        let cell = rtdb_columnar::ChargedColumn::from_funded(cell, &context.memory)?;
        let owner = Arc::clone(cell.charge().unwrap_or(input.reservation()));
        let Some(field) = batch.schema().fields().get(*index) else { return Ok(None); };
        let column = rtdb_columnar::Column::Arrow {
            array: cell.into_array(), field: Arc::clone(field), logical: bound_params.types().get(*index).cloned(),
        };
        return Ok(Some((column, owner)));
    }
    if let Expr::Column { id, .. } = expr {
        let Some(slot) = schema.position(*id) else { return Ok(None); };
        return Ok(input.columns.get(slot).map(|column| (column.duplicate(), Arc::clone(input.column_reservation(slot)))));
    }
    let functions = context.side_indexes().functions();
    let program = rtdb_eval::Program::bind(expr, schema, functions)?;
    let mut run = rtdb_eval::ProgramRun::new(&program, functions, bound_params);
    run.eval_column(input, eval_ctx).map(Some)
}

fn direct_parameter_type(ty: &LogicalType) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match ty {
        LogicalType::Maybe(ty) => direct_parameter_type(ty),
        LogicalType::Struct(fields) => fields.values().all(direct_parameter_type),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => direct_parameter_type(element),
        LogicalType::Union(legs) => legs.iter().all(direct_parameter_type),
        LogicalType::Null | LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 |
            ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Binary | ScalarType::FixedSizeBinary(_) | ScalarType::Uuid
            | ScalarType::DateDay | ScalarType::Timestamp { unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, .. }) => true,
        _ => false,
    })
}

fn reserve_plan(relation: &Relation, settings: &rtdb_plan::QuerySettings, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let settings_bytes = settings.retained_bytes()?;
    let bytes = cursor_step::checked_plan_reserve_bytes(rtdb_plan::relation_allocation_bound(relation)?, settings_bytes)
        .ok_or_else(|| invalid(crate::errors::PLAN_SIZE, "Prepared plan allocation overflow"))?;
    memory.reserve(bytes)
}

enum QueryInput {
    Rows { input: ReportRows, offset: usize },
    Columns(ColumnOutput),
    Projection { batch: Option<FundedBatch>, trace: Option<crate::trace::CursorTrace> },
}

struct RowBatchedColumns {
    input: rtdb_columnar::BoxBatchCursor,
    pending: Option<(Arc<rtdb_columnar::ColumnBatch>, usize)>,
    context: Arc<QueryContext>,
}

impl RowBatchedColumns {
    async fn next_readable_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        while let Some(batch) = self.input.next_batch().await? {
            if batch.len == 0 { continue; }
            batch.validate_readable(&self.context)?;
            return Ok(Some(batch));
        }
        Ok(None)
    }
}

#[async_trait::async_trait]
impl rtdb_columnar::BatchCursor for RowBatchedColumns {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let limit = self.context.options.batch_rows;
        let memory = Arc::clone(&self.context.memory);
        let mut sources = Vec::new();
        let mut spans = Vec::new();
        let mut rows = 0;
        let mut reservation = memory.reserve(256)?;
        while rows < limit {
            self.context.check_cancelled()?;
            let (batch, offset) = match self.pending.take() {
                Some(pending) => pending,
                None => {
                    let Some(batch) = self.next_readable_batch().await? else { break; };
                    if cursor_step::row_batch_passthrough(rows, batch.len, limit) { return Ok(Some(batch)); }
                    (Arc::new(batch), 0)
                }
            };
            let slice = cursor_step::batch_slice_step(batch.len, offset, limit, rows);
            if cursor_step::row_batch_passthrough(rows, slice.count, limit) {
                match rtdb_columnar::gather::retain_output_span(&batch, offset..slice.next_offset, &memory) {
                    Ok(Some(output)) => {
                        if slice.has_more { self.pending = Some((batch, slice.next_offset)); }
                        return Ok(Some(output));
                    }
                    Ok(None) => {}
                    Err(error) if error.is_memory_exhausted() => {}
                    Err(error) => return Err(error),
                }
            }
            if slice.has_more { self.pending = Some((Arc::clone(&batch), slice.next_offset)); }
            let bytes = cursor_step::checked_row_inventory_bytes(sources.len())
                .ok_or_else(|| invalid(crate::errors::BATCH_SIZE, "Output batch inventory exceeds addressable memory"))?;
            crate::owned_charge(&mut reservation)?.cover(bytes)?;
            sources.push(batch);
            spans.push(offset..slice.next_offset);
            rows += slice.count;
        }
        rtdb_columnar::gather::gather_batch_spans(sources, &spans, rows, &memory)
    }
}

struct ColumnOutput {
    input: rtdb_columnar::BoxBatchCursor,
    limit: usize,
    pending: Option<(FundedBatch, usize)>,
}

impl ColumnOutput {
    async fn next(
        &mut self, schema: &Schema, result_arrow: &mut Option<ResultArrowSchema>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<FundedBatch>> {
        let (batch, offset, arrow) = match self.pending.take() {
            Some((batch, offset)) => (batch, offset, ResultArrowSchema::cached(result_arrow, schema, memory)?),
            None => loop {
                let Some(batch) = self.input.next_batch().await? else { return Ok(None); };
                if batch.len != 0 {
                    check_output_width(schema, &batch)?;
                    let arrow = ResultArrowSchema::cached(result_arrow, schema, memory)?;
                    break (cached_column_batch(schema, arrow, memory, batch)?, 0, arrow);
                }
            },
        };
        let slice = cursor_step::column_output_slice_step(batch.num_rows(), offset, self.limit);
        if slice.whole_batch { return Ok(Some(batch)); }
        let first = u32::try_from(offset).map_err(|_| invalid(crate::errors::BATCH_SIZE, "Arrow transport row offset exceeds 32 bits"))?;
        let end = u32::try_from(slice.next_offset).map_err(|_| invalid(crate::errors::BATCH_SIZE, "Arrow transport row range exceeds 32 bits"))?;
        let window = match arrow.transport_window(&batch, offset..slice.next_offset, memory) {
            Ok(window) => window,
            Err(error) if error.is_memory_exhausted() => None,
            Err(error) => return Err(error),
        };
        let output = match window {
            Some(output) => output,
            None => {
                let _indices = memory.reserve(slice.count.checked_mul(size_of::<u32>())
                    .ok_or_else(|| invalid(crate::errors::BATCH_SIZE, "Arrow transport selection exceeds addressable memory"))?)?;
                let selection = rtdb_columnar::Selection::Indices((first..end).collect());
                batch.select(&selection, memory)?
            }
        };
        if slice.has_more { self.pending = Some((batch, slice.next_offset)); }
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

pub struct QueryCursor { schema: Arc<RuntimeSchema>, runtime_schema: Arc<RuntimeSchema>, position: Position, context: Arc<QueryContext>, sample: Option<ExecutionSample>, trace: Option<crate::trace::CursorTrace>, query_span: Option<crate::trace::QueryTrace>, plan_reservation: Option<Arc<MemoryReservation>> }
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
        if !cursor_step::owned_rows_fit_reservation(retained, reservation.bytes()) {
            return Err(invalid(crate::errors::ROW_RESERVATION, "Owned rows exceed their memory reservation"));
        }
        Self::from_report_rows(&schema, ReportRows::Owned { rows: rows.into_iter(), _reservation: reservation }, context, sample)
    }
    fn from_report_rows(schema: &Schema, input: ReportRows, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        Self::from_output(schema, QueryInput::Rows { input, offset: 0 }, context, sample)
    }

    fn from_output(schema: &Schema, input: QueryInput, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        let runtime_schema = RuntimeSchema::fixed(schema, &context.memory)?;
        let sample = sample.or_else(|| Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query)));
        Ok(Self { schema: Arc::clone(&runtime_schema), runtime_schema, position: Position::At(PositionedInput::new(input)), context: context.execution_child(), sample, trace: None, query_span: None, plan_reservation: None })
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
        let answer = self.next_batch().await?.as_ref().map(|batch| self.encode(batch, encode));
        self.check_delivery().await?;
        Ok(answer)
    }

    /// Encodes a batch that this cursor gave, on the query's CPU allowance.
    pub fn encode<T>(&self, batch: &FundedBatch, encode: impl FnOnce(&FundedBatch) -> T) -> T {
        match &self.context.query_cpu {
            Some(counter) => counter.count(|| encode(batch)),
            None => encode(batch),
        }
    }

    /// Rechecks the units behind batches retained by a caller after a pull or encoding.
    pub fn check_delivery(&self) -> impl Future<Output = Result<()>> + Send + use<> {
        let context = Arc::clone(&self.context);
        async move { context.check_delivery().await }
    }

    pub async fn next_batch(&mut self) -> Result<Option<FundedBatch>> {
        if let Err(error) = self.context.check_cancelled() { self.release_input(); self.record_error(); return Err(error); }
        if let Some(trace) = &mut self.trace { trace.start(); }
        let started = self.trace.as_ref().map(CursorTrace::pull);
        let retention = self.context.clone();
        let mut consumed = None;
        let result = retention.reading(self.pull_active(&mut consumed, &retention)).await;
        let result = result.and_then(|batch| { self.context.check_cancelled()?; Ok(batch) });
        self.settle_pull(result, consumed, started)
    }

    async fn pull_active(
        &mut self, consumed: &mut Option<PositionedInput>, retention: &Arc<QueryContext>,
    ) -> Result<Option<FundedBatch>> {
        let input = match cursor_step::cursor_pull_begin(self.position.phase()) {
            cursor_step::PullBegin::Consume => match std::mem::replace(&mut self.position, Position::Lost(None)) {
                Position::At(input) => consumed.insert(input),
                Position::Complete => return Ok(None),
                Position::Lost(error) => return Err(error.unwrap_or_else(cancelled)),
            },
            cursor_step::PullBegin::Finished => return Ok(None),
            cursor_step::PullBegin::AlreadyLost => return match &self.position {
                Position::Lost(Some(error)) => Err(error.clone()),
                _ => Err(cancelled()),
            },
        };
        let pull = std::pin::pin!(input.pull(self.runtime_schema.schema(), retention));
        poll_cancellable_cpu(self.context.owner_cancellation.clone(), self.context.cancellation.clone(), self.context.query_cpu.clone(), pull).await
    }

    fn settle_pull(
        &mut self, result: Result<Option<FundedBatch>>, consumed: Option<PositionedInput>,
        started: Option<crate::trace::CursorPull>,
    ) -> Result<Option<FundedBatch>> {
        match result {
            Ok(batch) => {
                if let (Some(trace), Some(started)) = (&mut self.trace, started) {
                    trace.completed(started, batch.as_ref().map(|batch| batch.num_rows()));
                }
                self.position = settled_ok_position(consumed, batch.is_some());
                Ok(batch)
            }
            Err(error) => {
                let error = self.context.ended_by(error);
                self.position = Position::Lost(Some(error.clone()));
                self.record_error();
                Err(error)
            }
        }
    }
    fn record_error(&self) { if let Some(observer) = &self.context.tracing.observer { observer.record_error(ExecutionError::Query); } }
    /// Records an error while consuming a returned batch, such as row encoding or transport writing.
    /// Do not call this for `next_batch` failures, which the cursor already records.
    pub fn record_consumer_error(&self) { self.record_error(); }
    fn release_input(&mut self) {
        if matches!(cursor_step::cursor_release_phase(self.position.phase()), cursor_step::CursorPhase::Lost)
            && matches!(self.position, Position::At(_))
        {
            self.position = Position::Lost(None);
        }
    }
    fn finish_trace(&mut self) {
        self.release_input();
        self.trace = None;
        self.query_span = None;
    }
}

async fn poll_cancellable_cpu<F: Future<Output = Result<Option<FundedBatch>>>>(
    owner: tokio_util::sync::CancellationToken, token: tokio_util::sync::CancellationToken,
    counter: Option<Arc<crate::QueryCpu>>, pull: std::pin::Pin<&mut F>,
) -> Result<Option<FundedBatch>> {
    let pulled = match counter {
        Some(counter) => owner.run_until_cancelled(token.run_until_cancelled(crate::query_cpu::measure(counter, pull))).await,
        None => owner.run_until_cancelled(token.run_until_cancelled(pull)).await,
    };
    pulled.flatten().ok_or_else(cancelled)?
}

/// Where a cursor stands in its result. The end of the rows and the loss of them are told apart, so a caller that asks a
/// failed cursor again never takes the rows it has for all of them.
enum Position {
    At(PositionedInput),
    Complete,
    /// `None` represents a lazily constructed cancellation error so `pull_active`
    /// never allocates an `Anomaly` on the hot non-error path.
    Lost(Option<Anomaly>),
}

impl Position {
    fn phase(&self) -> cursor_step::CursorPhase {
        match self {
            Self::At(_) => cursor_step::CursorPhase::At,
            Self::Complete => cursor_step::CursorPhase::Complete,
            Self::Lost(_) => cursor_step::CursorPhase::Lost,
        }
    }
}

fn settled_ok_position(consumed: Option<PositionedInput>, has_batch: bool) -> Position {
    match cursor_step::cursor_pull_settle(consumed.is_some(), has_batch, true) {
        cursor_step::CursorPhase::At => match consumed { Some(input) => Position::At(input), None => Position::Complete },
        cursor_step::CursorPhase::Complete => Position::Complete,
        cursor_step::CursorPhase::Lost => Position::Lost(None),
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

    async fn pull(&mut self, schema: &Schema, context: &QueryContext) -> Result<Option<FundedBatch>> {
        match &mut self.input {
            QueryInput::Projection { batch, trace } => Ok(pull_projection_batch(batch, trace)),
            QueryInput::Columns(output) => output.next(schema, &mut self.result_arrow, &context.memory).await,
            QueryInput::Rows { input, offset } => pull_report_rows(input, offset, &mut self.result_arrow, schema, context),
        }
    }
}

fn pull_projection_batch(batch: &mut Option<FundedBatch>, trace: &mut Option<CursorTrace>) -> Option<FundedBatch> {
    let started = trace.as_ref().map(CursorTrace::pull);
    if let Some(trace) = trace { trace.start(); }
    let batch = batch.take();
    if let (Some(trace), Some(started)) = (trace, started) { trace.completed(started, batch.as_ref().map(|batch| batch.num_rows())); }
    batch
}

fn pull_report_rows(
    input: &mut ReportRows, offset: &mut usize, result_arrow: &mut Option<ResultArrowSchema>,
    schema: &Schema, context: &QueryContext,
) -> Result<Option<FundedBatch>> {
    let rows = take_report_page(input, offset, context.options.batch_rows);
    if rows.is_empty() { return Ok(None); }
    let arrow = ResultArrowSchema::cached(result_arrow, schema, &context.memory)?;
    let columns = encode_report_columns(schema, rows, &context.memory)?;
    let count = rows.len();
    if let ReportRows::Owned { rows, .. } = input {
        rows.by_ref().take(count).for_each(drop);
    }
    arrow.funded_batch(columns, count).map(Some)
}

fn take_report_page<'a>(input: &'a ReportRows, offset: &mut usize, limit: usize) -> &'a [Vec<Value>] {
    match input {
        ReportRows::Owned { rows, .. } => {
            let slice = rows.as_slice();
            let end = cursor_step::plan_rows_page_end(0, limit, slice.len());
            slice.get(..end).map_or(slice, |page| page)
        }
        ReportRows::Plan { plan, .. } => {
            let rows = plan.rows();
            let end = cursor_step::plan_rows_page_end(*offset, limit, rows.len());
            let page = rows.get(*offset..end).map_or(&[][..], |page| page);
            *offset = end;
            page
        }
    }
}

fn encode_report_columns(schema: &Schema, rows: &[Vec<Value>], memory: &Arc<MemoryBudget>) -> Result<Vec<FundedColumn>> {
    schema.fields().iter().enumerate().map(|(column, field)| {
        let cells = rows.iter().map(|row| row.get(column)).collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid(crate::errors::ROW_WIDTH, "A report row is narrower than its schema"))?;
        copy_funded_column_refs(&field.data_type, &cells, memory)
    }).collect()
}

enum ReportRows {
    Owned { rows: std::vec::IntoIter<Vec<Value>>, _reservation: Arc<MemoryReservation> },
    Plan { plan: Arc<rtdb_plan::ExplainPlan>, _reservation: Arc<MemoryReservation> },
}
impl Drop for QueryCursor { fn drop(&mut self) { self.context.cancellation.cancel(); self.finish_trace(); } }

fn collect_index_declarations<'a>(
    catalog: &crate::CatalogSnapshot, bindings: impl Iterator<Item = &'a rtdb_plan::TableBinding>,
) -> std::collections::BTreeMap<rtdb_plan::QualifiedTable, Vec<rtdb_schema_vocab::index_declaration::IndexDeclaration>> {
    let mut scoped = std::collections::BTreeMap::new();
    for binding in bindings {
        let name = &binding.name;
        if scoped.contains_key(name) { continue; }
        let Ok(database) = catalog.database(&name.database) else { continue; };
        let Some((first, rest)) = database.partitions().split_first() else { continue };
        // One payload serves every partition. Equal local generations can encode different definitions.
        let declarations = first.table_index_declarations(&name.table).filter(|declaration| {
            declaration.table == name.table && rest.iter().all(|partition| {
                partition.declaration(&name.table, &declaration.name).as_ref() == Some(declaration)
            })
        }).collect::<Vec<_>>();
        if !declarations.is_empty() { scoped.insert(name.clone(), declarations); }
    }
    scoped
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

    #[tokio::test]
    async fn a_projected_argument_keeps_its_own_small_buffer_and_detaches_shared_uploads() -> Result<()> {
        use arrow_array::{Int64Array, StringArray};
        let types = [LogicalType::Scalar(ScalarType::Utf8), LogicalType::Scalar(ScalarType::I64)];
        let parameter = Expr::Parameter { index: 1, data_type: types[1].clone() };
        let query = PreparedQuery::new(Arc::new(Relation::new(
            parameter_values()?.schema().clone(), RelationNode::Values { rows: vec![vec![parameter]] },
        )?))?;
        let fields = [rtdb_columnar::to_field("unused", &types[0])?, rtdb_columnar::to_field("used", &types[1])?];
        let schema = Arc::new(arrow_schema::Schema::new(Vec::from(fields)));
        let context = QueryContext::new(empty_catalog()?, MemoryBudget::new(1 << 24), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let source = MemoryBudget::new(1 << 20);
        for (linked, value) in [(false, 7), (true, 23)] {
            let unrelated = FundedColumn::admit_raw(Arc::new(StringArray::from(vec!["x".repeat(65536), "y".into()])), &source)?;
            let backing = if linked {
                source.reserve_with_backing(512, std::iter::once(source.reserve(65536)?))?
            } else {
                source.reserve(512)?
            };
            let input = FundedColumn::admit_transport(Arc::new(Int64Array::from(vec![value, 99])), backing, None)?;
            let selected = Arc::downgrade(&input.owners()[0]);
            let unused = Arc::downgrade(&unrelated.owners()[0]);
            let arguments = FundedBatch::from_columns(Arc::clone(&schema), vec![unrelated, input], 2)?;
            let mut cursor = query.execute_parameter_projection(Arc::clone(&context), &arguments, &types).await?.unwrap();
            drop(arguments);
            assert!(unused.upgrade().is_none());
            assert_eq!(selected.upgrade().is_some(), !linked);
            let page = cursor.next_batch().await?.unwrap();
            let batch = page.as_record_batch();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), 0)?, Value::I64(value));
            drop((page, cursor));
            assert_eq!(source.used_bytes(), 0);
        }
        Ok(())
    }

    #[test]
    fn computed_projections_share_layer_inputs_without_charging_their_buffers_again() -> Result<()> {
        use arrow_array::{Int64Array, StringArray};
        use rtdb_plan::{BinaryOp, ColumnId, Field, NamedExpr};
        let memory = MemoryBudget::new(1 << 20);
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let initial = memory.used_bytes();
        let field = |id, ty| Field {
            id: ColumnId(id), name: format!("f{id}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ty),
        };
        let n = field(0, ScalarType::I64);
        let payload = field(1, ScalarType::Utf8);
        let input = Schema::new(vec![n.clone(), payload.clone()])?;
        let arguments = input.fields().iter().enumerate()
            .map(|(index, field)| Expr::Parameter { index, data_type: field.data_type.clone() }).collect();
        let values = Arc::new(Relation::new(input, RelationNode::Values { rows: vec![arguments] })?);
        let add = |id, delta| NamedExpr {
            field: field(id, ScalarType::I64),
            expr: Expr::Binary { op: BinaryOp::Add, left: Box::new(n.expression()), right: Box::new(Expr::Literal(Value::I64(delta))) },
        };
        let projection = values.project(vec![add(2, 1), add(3, 10)])?;
        let source = MemoryBudget::new(1 << 23);
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            rtdb_columnar::to_field("number", &n.data_type)?, rtdb_columnar::to_field("text", &payload.data_type)?,
        ]));
        let columns = vec![
            FundedColumn::admit_raw(Arc::new(Int64Array::from(vec![4])), &source)?,
            FundedColumn::admit_raw(Arc::new(StringArray::from(vec!["y".repeat(1 << 21)])), &source)?,
        ];
        let arguments = FundedBatch::from_columns(schema, columns, 1)?;
        let bound = rtdb_plan::relation_allocation_bound(&projection)? + rtdb_columnar::ipc::schema_translation_bound(arguments.schema())?;
        let output = project_bound_columns(&projection, &arguments, &context, memory.reserve(bound)?)?.unwrap();
        drop(arguments);
        assert_eq!(source.used_bytes(), 0);
        assert_eq!(output.columns[0].value(0)?, Value::I64(5));
        assert_eq!(output.columns[1].value(0)?, Value::I64(14));
        assert_eq!(output.page_charges().count(), 3);
        drop(output);
        assert_eq!(memory.used_bytes(), initial);
        Ok(())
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
            rtdb_domain::scope::ScopeFilter::Database,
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
            rtdb_domain::scope::ScopeFilter::Database,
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
            rtdb_domain::scope::ScopeFilter::Database,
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
                crate::ReadSettings::at(rtdb_value::timestamp::Timestamp(10), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)),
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
        assert!(query.is_parameter_projection());
        let shape = query.parameter_projection().unwrap();
        assert_eq!(shape, &ParameterProjection::Direct(Box::new([0])));
        assert!(std::ptr::eq(shape, copy.parameter_projection().unwrap()));
        Ok(())
    }

    #[test]
    fn a_plan_borrows_its_dependencies_in_first_reference_order() -> Result<()> {
        use rtdb_plan::{ColumnId, Field, JoinKind, QualifiedTable, Scan, TableBinding, TemporalFilter};
        let scan = |table: &str, column: u32| -> Result<Arc<Relation>> {
            let id = Field { id: ColumnId(column), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64) };
            let table = TableBinding::new(QualifiedTable { database: "xtdb".into(), table: rtdb_storage_encoding::id::TableRef::new("public", table) }, None, Default::default());
            Ok(Arc::new(Relation::scan(Scan { table, columns: vec![id], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
                clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: vec![], nullness: Default::default(), includes_expired: false, })?))
        };
        let inner = Arc::new(Relation::join(scan("b", 1)?, scan("a", 2)?, JoinKind::Cross, None)?);
        let pair = Arc::new(Relation::join(scan("a", 0)?, inner, JoinKind::Cross, None)?);
        let many = Arc::new(Relation::join(Arc::clone(&pair), scan("c", 3)?, JoinKind::Cross, None)?);
        for (relation, names) in [
            (parameter_values()?, vec![]), (scan("d", 0)?, vec!["d"]),
            (pair, vec!["a", "b"]), (many, vec!["a", "b", "c"]),
        ] {
            let physical = PhysicalNode::lower(relation);
            let compiled = CompiledQuery::new();
            let reads = compiled.reads(&physical);
            assert!(std::ptr::eq(reads, compiled.reads(&physical)));
            assert_eq!(reads.has_tables(), !names.is_empty());
            assert!(!reads.has_index_claims());
            let tables = reads.tables();
            let ordered = tables.as_slice().iter().map(|table| table.name.table.table.as_str()).collect::<Vec<_>>();
            assert_eq!(ordered, names);
            let expected = physical.logical().dependencies();
            assert_eq!(tables.as_slice().len(), expected.len());
            assert!(tables.as_slice().iter().zip(expected).all(|(&actual, found)| std::ptr::eq(actual, found)));
        }
        Ok(())
    }

    #[test]
    fn a_claim_on_the_second_scan_of_a_table_is_removed_without_its_provider() -> Result<()> {
        use rtdb_plan::{AccessClaim, ClaimShape, ColumnId, Field, JoinKind, QualifiedTable, Scan, TableBinding, TemporalFilter};
        let scan = |column, claim| -> Result<_> {
            let mut access = rtdb_plan::ScanAccess::default();
            access.set_claim(claim);
            let name = QualifiedTable { database: "xtdb".into(), table: rtdb_storage_encoding::id::TableRef::new("public", "docs") };
            let field = Field { id: ColumnId(column), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64) };
            Ok(Arc::new(Relation::scan(Scan {
                table: TableBinding::new(name, None, Default::default()), columns: vec![field], access, predicates: vec![],
                valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
                clamp_valid_time: false, nullness: Default::default(), includes_expired: false,
            })?))
        };
        let claim = AccessClaim {
            kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, declaration_name: "body".into(), declaration_generation: 1,
            shape: ClaimShape::Narrow, cost: 1, payload: vec![],
        };
        let query = PreparedQuery::new(Arc::new(Relation::join(scan(1, None)?, scan(2, Some(claim))?, JoinKind::Cross, None)?))?;
        let reads = query.compiled.reads(&query.physical);
        assert_eq!(reads.scan_bindings().count(), 1);
        assert!(reads.has_index_claims());
        let context = QueryContext::new(empty_catalog()?, MemoryBudget::new(1 << 24), rtdb_value::timestamp::Timestamp(10), "UTC",
            rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let selected = query.claimed_relation(&context)?;
        assert!(!Arc::ptr_eq(&selected, query.relation()));
        assert!(!CompiledQuery::new().reads(&PhysicalNode::lower(selected)).has_index_claims());
        assert!(reads.has_index_claims());
        Ok(())
    }

    #[test]
    fn scans_select_full_declarations_only_from_their_database_and_all_its_partitions() -> Result<()> {
        use rtdb_fold_persisted::{PartitionState, meta::BranchTable, read::{over_bare_snapshot, read}};
        use rtdb_plan::{QualifiedTable, TableBinding};
        use rtdb_schema_vocab::index_declaration::{IndexDeclaration, SEARCH_KIND};
        use rtdb_storage_encoding::{coord::{Cut, TimedCut}, id::TableRef};
        use rtdb_value::timestamp::Timestamp;

        let table = TableRef::new("public", "docs");
        let binding = |db: &str| TableBinding::new(QualifiedTable { database: db.into(), table: table.clone() }, None, Default::default());
        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let head = over_bare_snapshot(state.value().snapshot()).into_head();
        let cut = TimedCut { basis: Cut::new([0; 16], 1), system_time: Timestamp(10) };
        let partition = |spec: &[u8]| -> Result<_> {
            let search = IndexDeclaration {
                table: table.clone(), name: "body".into(), kind: SEARCH_KIND, columns: vec!["body".into()],
                partition_columns: vec![], generation: 1, spec: spec.to_vec(),
            };
            let definition = BranchTable { side_indexes: [(search.name.clone(), search)].into(), ..Default::default() };
            let meta = head.meta.advance(cut)?.define(table.clone(), definition, Timestamp::MIN)?;
            read(&head.clone().with_meta(Arc::new(meta)), None, cut)
        };
        let pool = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let database = |reads| crate::DatabaseSnapshot::new(reads, Arc::clone(&pool), crate::open_source);
        let catalog = crate::CatalogSnapshot::new("a", [
            ("a".into(), database(vec![partition(b"simple")?, partition(b"simple")?])),
            ("b".into(), database(vec![partition(b"simple")?, partition(b"english")?])),
            ("c".into(), database(vec![partition(b"english")?])),
        ].into())?;
        let (a, b, c) = (binding("a"), binding("b"), binding("c"));
        let scoped = collect_index_declarations(&catalog, [&a, &b, &a].into_iter());
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[&a.name].len(), 1);
        assert_eq!(scoped[&a.name][0].spec.as_slice(), b"simple");
        let other = collect_index_declarations(&catalog, [&c].into_iter());
        assert_eq!(other[&c.name][0].spec.as_slice(), b"english");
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
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(), &parent)?;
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
        for _ in 0..2 {
            assert_eq!(cursor.next_batch().await.err().unwrap().code, cancelled().code, "a cursor without its rows never reads as a finished one");
        }
        assert!(!parent.is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn row_batching_lends_adjacent_windows_and_detaches_small_windows_of_large_buffers() -> Result<()> {
        use arrow_array::Int64Array;
        use rtdb_columnar::{BatchCursor, Column, ColumnBatch};
        for backing in [4, 65_536] {
            let source = MemoryBudget::new(1 << 20);
            let memory = MemoryBudget::new(1 << 16);
            let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(10), "UTC",
                rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions { batch_rows: 2, ..Default::default() },
                &tokio_util::sync::CancellationToken::new())?;
            let array = Int64Array::from_iter_values(0..backing).slice(0, 4);
            let start = array.values().as_ptr() as usize;
            let column = Column::Arrow {
                array: Arc::new(array), field: Arc::new(ArrowField::new("x", DataType::Int64, false)),
                logical: Some(LogicalType::Scalar(ScalarType::I64)),
            };
            let page = ColumnBatch::settled(vec![column], 4, source.reserve(1 << 20)?)?;
            let input = crate::operators::single_batch(Some(page), Arc::clone(&context));
            let mut cursor = RowBatchedColumns { input, pending: None, context };
            let first = cursor.next_batch().await?.unwrap();
            let second = cursor.next_batch().await?.unwrap();
            assert!(cursor.next_batch().await?.is_none());
            drop(cursor);
            assert_eq!(source.used_bytes() > 0, backing == 4);
            for (page, offset) in [(&first, 0), (&second, 2)] {
                let [Column::Arrow { array, .. }] = page.columns.as_slice() else { panic!() };
                let values = array.as_any().downcast_ref::<Int64Array>().unwrap().values();
                assert_eq!(values.as_ref(), &[offset as i64, offset as i64 + 1]);
                assert_eq!(values.as_ptr() as usize == start + offset * size_of::<i64>(), backing == 4);
            }
            drop((first, second));
            assert_eq!((source.used_bytes(), memory.used_bytes()), (0, 0));
        }
        Ok(())
    }

    #[tokio::test]
    async fn transport_splits_converted_pages_with_one_schema_and_bounded_source_retention() -> Result<()> {
        use arrow_array::Int64Array;
        use rtdb_columnar::{Column, ColumnBatch};
        let relation = parameter_values()?;
        for backing in [5, 65_536] {
            let source = MemoryBudget::new(1 << 20);
            let memory = MemoryBudget::new(1 << 16);
            let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(10), "UTC",
                rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(),
                &tokio_util::sync::CancellationToken::new())?;
            let array = Int64Array::from_iter_values(0..backing).slice(0, 5);
            let start = array.values().as_ptr() as usize;
            let column = Column::Arrow {
                array: Arc::new(array), field: Arc::new(ArrowField::new("x", DataType::Int64, false)),
                logical: Some(LogicalType::Scalar(ScalarType::I64)),
            };
            let batch = ColumnBatch::settled(vec![column], 5, source.reserve(1 << 20)?)?;
            let input = crate::operators::single_batch(Some(batch), context);
            let mut cursor = ColumnOutput { input, limit: 2, pending: None };
            let mut schema = None;
            let mut pages = Vec::new();
            while let Some(page) = cursor.next(relation.schema(), &mut schema, &memory).await? {
                pages.push(page);
            }
            drop((cursor, schema));
            assert_eq!(source.used_bytes() > 0, backing == 5);
            assert_eq!(pages.iter().map(FundedBatch::num_rows).collect::<Vec<_>>(), [2, 2, 1]);
            for (page, offset) in pages.iter().zip([0, 2, 4]) {
                assert!(page.owns_schema() && Arc::ptr_eq(page.schema(), pages[0].schema()));
                let values = page.column(0)?.array().as_any().downcast_ref::<Int64Array>().unwrap().values();
                assert_eq!(values.as_ref(), &[0i64, 1, 2, 3, 4][offset..offset + page.num_rows()]);
                assert_eq!(values.as_ptr() as usize == start + offset * size_of::<i64>(), backing == 5);
            }
            drop(pages);
            assert_eq!((source.used_bytes(), memory.used_bytes()), (0, 0));
        }
        Ok(())
    }

    #[test]
    fn a_transport_window_clears_text_hidden_by_nulls_and_counts_rows_without_columns() -> Result<()> {
        use arrow_array::StringArray;
        use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
        let memory = MemoryBudget::new(1 << 16);
        let logical = Schema::new(vec![rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "s".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(),
        }])?;
        let arrow = ResultArrowSchema::new(&logical, 0..1, &|_| false, &memory)?;
        let text = StringArray::new(OffsetBuffer::new(vec![0, 1, 7, 8, 9].into()),
            Buffer::from(b"xSECRETab"), Some(NullBuffer::from(vec![true, false, true, true])));
        let source = FundedColumn::admit_transport(Arc::new(text), memory.reserve(1024)?, None)?;
        let batch = arrow.funded_batch(vec![source], 4)?;
        let window = arrow.transport_window(&batch, 1..3, &memory)?.unwrap();
        let text = window.column(0)?.array().as_any().downcast_ref::<StringArray>().unwrap();
        assert!(text.is_null(0));
        assert_eq!(text.value_data(), b"a");
        let empty = ResultArrowSchema::new(&logical, 0..0, &|_| false, &memory)?;
        let batch = empty.funded_batch(vec![], 5)?;
        let window = empty.transport_window(&batch, 2..5, &memory)?.unwrap();
        assert_eq!((window.num_rows(), window.num_columns()), (3, 0));
        assert!(Arc::ptr_eq(window.schema(), empty.schema()));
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
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(),
            &tokio_util::sync::CancellationToken::new())?;
        let runtime = RuntimeSchema::fixed(&Schema::new(vec![])?, &memory)?;
        let pages = [2, 3].into_iter().map(|rows| ColumnBatch::settled(vec![], rows, memory.reserve(256)?))
            .collect::<Result<Vec<_>>>()?;
        let pages = Box::new(Pages(pages.into_iter()));
        let input = QueryInput::Columns(ColumnOutput { input: pages, limit: usize::MAX, pending: None });
        let mut cursor = QueryCursor {
            schema: Arc::clone(&runtime), runtime_schema: runtime, position: Position::At(PositionedInput::new(input)),
            context: context.execution_child(), sample: None, trace: None, query_span: None, plan_reservation: None,
        };
        let position_of = |cursor: &QueryCursor| match &cursor.position {
            Position::At(input) => input.result_arrow.as_ref().unwrap().reservation().clone(),
            _ => panic!("the cursor has rows left"),
        };
        let first = cursor.next_batch().await?.unwrap();
        let second = cursor.next_batch().await?.unwrap();
        assert_eq!(first.as_record_batch().num_rows(), 2);
        assert_eq!(second.as_record_batch().num_rows(), 3);
        assert_eq!(first.as_record_batch().num_columns(), 0);
        assert!(Arc::ptr_eq(first.as_record_batch().schema_ref(), second.as_record_batch().schema_ref()));
        let charge = Arc::downgrade(&position_of(&cursor));
        let sliced = second.slice(1, 1)?;
        drop((cursor, first, second));
        assert!(charge.upgrade().is_some());
        assert!(sliced.owns_schema());
        drop(sliced);
        assert!(charge.upgrade().is_none());
        Ok(())
    }

    /// A pull that fails, and one that its caller drops, leave rows behind.
    #[tokio::test]
    async fn a_cursor_that_lost_its_rows_never_says_that_it_gave_them_all() -> Result<()> {
        use rtdb_columnar::{BatchCursor, ColumnBatch};
        use rtdb_value::timestamp::Timestamp;

        struct Failing(Option<ColumnBatch>, bool);
        #[async_trait]
        impl BatchCursor for Failing {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
                if let Some(batch) = self.0.take() { return Ok(Some(batch)); }
                if self.1 { return Err(invalid(crate::errors::ROW_WIDTH, "The page is damaged")); }
                std::future::pending().await
            }
        }

        let memory = MemoryBudget::new(1 << 20);
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(),
            &tokio_util::sync::CancellationToken::new())?;
        for fails in [true, false] {
            let runtime = RuntimeSchema::fixed(&Schema::new(vec![])?, &memory)?;
            let page = ColumnBatch::settled(vec![], 2, memory.reserve(256)?)?;
            let input = QueryInput::Columns(ColumnOutput { input: Box::new(Failing(Some(page), fails)), limit: usize::MAX, pending: None });
            let mut cursor = QueryCursor {
                schema: Arc::clone(&runtime), runtime_schema: runtime, position: Position::At(PositionedInput::new(input)),
                context: context.execution_child(), sample: None, trace: None, query_span: None, plan_reservation: None,
            };
            assert_eq!(cursor.next_batch().await?.unwrap().num_rows(), 2);
            let lost = if fails {
                cursor.next_batch().await.unwrap_err().code
            } else {
                assert!(futures::poll!(std::pin::pin!(cursor.next_batch())).is_pending());
                cancelled().code
            };
            for _ in 0..2 { assert_eq!(cursor.next_batch().await.unwrap_err().code, lost); }
        }
        Ok(())
    }

    /// The answer to a client ends for good where no retry can help. The query of a write does not.
    #[tokio::test]
    async fn only_a_read_that_can_never_fit_ends_for_good() -> Result<()> {
        use rtdb_columnar::{BatchCursor, ColumnBatch};
        use rtdb_value::timestamp::Timestamp;

        struct Asks(Arc<MemoryBudget>, usize);
        #[async_trait]
        impl BatchCursor for Asks {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { self.0.reserve(self.1).map(|_| None) }
        }

        let memory = MemoryBudget::new(1 << 20);
        let write = QueryContext::new(empty_catalog()?, Arc::clone(&memory), Timestamp(10), "UTC", rtdb_domain::scope::ScopeFilter::Database, crate::QueryOptions::default(),
            &tokio_util::sync::CancellationToken::new())?;
        let read = Arc::clone(&write).as_one_read();
        let other = memory.reserve(512 << 10)?;
        for (context, bytes, lasts) in [(&write, 2 << 20, false), (&read, 768 << 10, false), (&read, 2 << 20, true)] {
            let runtime = RuntimeSchema::fixed(&Schema::new(vec![])?, &context.memory)?;
            let input = QueryInput::Columns(ColumnOutput { input: Box::new(Asks(Arc::clone(&context.memory), bytes)), limit: usize::MAX, pending: None });
            let mut cursor = QueryCursor {
                schema: Arc::clone(&runtime), runtime_schema: runtime, position: Position::At(PositionedInput::new(input)),
                context: context.execution_child(), sample: None, trace: None, query_span: None, plan_reservation: None,
            };
            let expected = if lasts { rtdb_budget::errors::READ_OVER_MEMORY } else { rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED };
            assert_eq!(cursor.next_batch().await.unwrap_err().code, expected);
        }
        drop(other);
        Ok(())
    }
}
