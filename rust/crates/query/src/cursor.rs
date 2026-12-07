use rtdb_plan::EmissionMode;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field as ArrowField};
#[cfg(test)]
use async_trait::async_trait;
use rtdb_columnar::{OwnedBatch, ResultArrayFunding, copy_array_refs, copy_nullable_cells, estimate_builder_bytes_refs, estimate_copy_cell_bytes, retain_result_array};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::ExecutionSample;
use rtdb_plan::{Catalog, Expr, PhysicalNode, Relation, RelationNode, Schema};
use rtdb_observe::{ExecutionError, ExecutionTimer};
use rtdb_value::{logical::{ListKind, LogicalType, ScalarType}, error::Result, value::Value};
use rtdb_keys::claims::ClaimFootprint;

use crate::{QueryContext, context::{Execution, cancelled}, invalid, trace::CursorTrace};
use rtdb_query_columnar::result::{ResultArrowSchema, cached_column_batch, check_output_width};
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
    /// The copy shares the original's compilations, which stay charged to the budget that held the original plan.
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
        query.compiled = Arc::new(CompiledQuery::kept_by(Some(Arc::clone(reservation.budget()))));
        query._plan_reservation = Some(reservation);
        Ok(query)
    }

    pub fn with_settings(relation: Arc<Relation>, settings: rtdb_plan::QuerySettings) -> Result<Self> {
        relation.validate()?;
        let relation = rtdb_plan::prepare(relation, decorrelates())?;
        let required_parameter_count = relation.parameter_count().max(settings.parameter_count());
        Ok(Self { physical: PhysicalNode::lower(relation), settings: Arc::new(settings), output: QueryOutput::Rows, required_parameter_count, _plan_reservation: None, compiled: Arc::new(CompiledQuery::kept_by(None)), join_statistics: None })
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
        let lexical_parameters = prepared.parameter_types.keys().next_back().map(|index| index.checked_add(1).ok_or_else(|| invalid("parameter-count", "Prepared parameter count overflow"))).transpose()?.unwrap_or(0);
        let (relation, mode) = match prepared.statement {
            rtdb_plan::Statement::Query(relation) => (relation, None),
            rtdb_plan::Statement::Explain { relation, mode } => (relation, Some(mode)),
            _ => return Err(invalid("not-a-query", "Statement does not produce a query result")),
        };
        let mut plan_reservation = reserve_plan(&relation, &prepared.settings, memory)?;
        let mut join_statistics = JoinStatistics::default();
        let relation = match catalog {
            Some(catalog) => {
                let reservation = Arc::get_mut(&mut plan_reservation).expect("Preparing the plan owns its reservation");
                rtdb_plan::prepare_with_statistics(relation, decorrelates(), &mut RecordStatistics { catalog, counts: &mut join_statistics, reservation })?
            }
            None => rtdb_plan::prepare(relation, decorrelates())?,
        };
        let physical = match (mode, catalog) {
            (Some(rtdb_plan::ExplainMode::Plan), Some(catalog)) => {
                PhysicalNode::lower_with_scan_paths(Arc::clone(&relation), &|scan| {
                    crate::accelerate::access_path::AccessPathSelection::planned(scan, catalog)
                })
            }
            _ => PhysicalNode::lower(Arc::clone(&relation)),
        };
        let output = match mode {
            None => QueryOutput::Rows,
            Some(rtdb_plan::ExplainMode::Plan) => QueryOutput::Plan(rtdb_plan::ExplainPlan::new(&physical, memory)?),
            Some(rtdb_plan::ExplainMode::Analyze) => QueryOutput::Analyze(rtdb_plan::explain_analyze_schema()?),
        };
        relation.validate()?;
        let required_parameter_count = lexical_parameters.max(relation.parameter_count()).max(prepared.settings.parameter_count());
        let compiled = Arc::new(CompiledQuery::kept_by(Some(Arc::clone(plan_reservation.budget()))));
        Ok(Self { physical, settings: Arc::new(prepared.settings), output, required_parameter_count, _plan_reservation: Some(plan_reservation), compiled,
            join_statistics: join_statistics.into_recorded() })
    }
    pub fn schema(&self) -> &Schema { match &self.output { QueryOutput::Rows => self.physical.schema(), QueryOutput::Plan(plan) => &plan.schema, QueryOutput::Analyze(schema) => schema } }
    pub fn relation(&self) -> &Arc<Relation> { self.physical.logical() }

    /// Checks the table estimates used for join ordering against a candidate bind snapshot.
    pub fn join_statistics_match(&self, catalog: &crate::CatalogSnapshot) -> bool {
        self.join_statistics.as_ref().is_none_or(|stats| stats.matches(catalog))
    }

    pub fn claim_footprint(&self, context: &QueryContext, arguments: rtdb_expr::Parameters<'_>) -> ClaimFootprint {
        self.scan_claim_footprint(context, arguments, false)
    }

    fn scan_claim_footprint(&self, context: &QueryContext, arguments: rtdb_expr::Parameters<'_>, track_catalog: bool) -> ClaimFootprint {
        let mut pending = vec![self.relation()];
        while let Some(relation) = pending.pop() {
            if matches!(relation.node(), RelationNode::Apply { .. } | RelationNode::Mark { .. })
                || (track_catalog && relation.expressions().into_iter().any(rtdb_expr::requires_pg_catalog))
            {
                return ClaimFootprint::default();
            }
            pending.extend(relation.children());
        }
        let keys = rtdb_plan::access::ScanKeys::of(self.relation(), &crate::scan::ScanParameters(arguments), |name| {
            context.catalog.database(&name.database)?.row_iids(&name.table)
        });
        keys.map_or_else(|_| ClaimFootprint::default(), |keys| keys.claim_footprint(&context.catalog.default_database))
    }

    fn record_claim_reads(&self, context: &QueryContext, arguments: rtdb_expr::Parameters<'_>) {
        if let Some(reads) = &context.claim_reads {
            reads.record(self.scan_claim_footprint(context, arguments, true));
        }
    }
    /// Emits result fields against the pinned catalog using the parameter types in the plan.
    pub fn result_schema(&self, context: &QueryContext) -> Result<Arc<RuntimeSchema>> {
        self.emit_result_schema(context, &[])
    }
    /// This plan compiled for `parameters`, kept with the plan where its charge has a keeper.
    fn emit(&self, parameters: &[LogicalType], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<EmittedRelation>> {
        self.compiled.emit(&self.physical, parameters, memory, mode)
    }
    fn emit_result_schema(&self, context: &QueryContext, parameter_fields: &[LogicalType]) -> Result<Arc<RuntimeSchema>> {
        context.check_cancelled()?;
        let emitted = self.emit(parameter_fields, &context.memory, EmissionMode::ArrowFields)?;
        match &self.output {
            QueryOutput::Rows => Ok(emitted.output()),
            QueryOutput::Plan(plan) => RuntimeSchema::fixed(&plan.schema, &context.memory),
            QueryOutput::Analyze(schema) => RuntimeSchema::fixed(schema, &context.memory),
        }
    }
    /// Opens referenced materializations before returning; ANALYZE consumes and closes the query first.
    /// Dropping this future releases partially opened cursors and their reservations.
    pub async fn execute(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.execute_with_text(context, parameters, None).await
    }
    pub async fn execute_with_text(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, Batching::Rows).await
    }
    /// Opens the query with one output batch for each page delivered by its root operator.
    pub async fn execute_pages(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.open(context, parameters, None, Batching::Pages).await
    }
    /// Opens the query with one output batch for each column batch where the whole plan runs a column at a time,
    /// keeping each column already in the result's layout rather than copying its cells; otherwise as `execute`.
    pub async fn execute_columns(&self, context: Arc<QueryContext>, parameters: Vec<Value>) -> Result<QueryCursor> {
        self.execute_columns_with_text(context, parameters, None).await
    }

    /// Preserves the row client's batch boundaries while using Arrow operators for supported plans.
    pub async fn execute_column_rows(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, Batching::ColumnRows).await
    }

    pub async fn execute_columns_with_text(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>) -> Result<QueryCursor> {
        self.open(context, parameters, text, Batching::Columns).await
    }

    /// Opens the query with one row of a bound Arrow batch.
    pub async fn execute_arrow_columns(&self, context: Arc<QueryContext>, batch: OwnedBatch, row: usize, types: &[LogicalType], text: Option<&str>) -> Result<QueryCursor> {
        self.execute_arrow_columns_with_claim(context, batch, row, types, text, None).await
    }

    pub async fn execute_arrow_columns_with_claim(&self, context: Arc<QueryContext>, batch: OwnedBatch, row: usize, types: &[LogicalType],
                                                  text: Option<&str>, claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        let context = context.with_plaintext();
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, text, Batching::Columns, claim))
        });
        measured_open(retention, open).await
    }

    pub async fn execute_arrow_column_rows(&self, context: Arc<QueryContext>, batch: OwnedBatch, row: usize, types: &[LogicalType], text: Option<&str>) -> Result<QueryCursor> {
        let context = context.with_plaintext();
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, row, types, text, Batching::ColumnRows, None))
        });
        measured_open(retention, open).await
    }

    pub async fn execute_arrow_pages(&self, context: Arc<QueryContext>, batch: OwnedBatch, types: &[LogicalType]) -> Result<QueryCursor> {
        let context = context.with_plaintext();
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_arrow(context, batch, 0, types, None, Batching::Pages, None))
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
        &self, context: Arc<QueryContext>, arguments: &OwnedBatch, types: &[LogicalType], text: Option<&str>,
    ) -> Result<Option<QueryCursor>> {
        let context = context.with_plaintext();
        measured_open(Arc::clone(&context), Box::pin(async { self.open_parameter_projection(context, arguments, types, text) })).await
    }

    fn open_parameter_projection(
        &self, context: Arc<QueryContext>, arguments: &OwnedBatch, types: &[LogicalType], text: Option<&str>,
    ) -> Result<Option<QueryCursor>> {
        let batch = arguments.batch();
        if batch.num_rows() == 0 || batch.num_columns() != types.len() || self.required_parameter_count != types.len()
            || !self.is_parameter_projection() || !types.iter().all(direct_parameter_type) {
            return Ok(None);
        }
        let context = context.apply_settings(&self.settings, rtdb_expr::Parameters::Values(&[]))?;
        let operator = if context.tracing.query_tracer().is_some() {
            context.operator_scope()
        } else { Arc::clone(&context) };
        let schema = self.emit_result_schema(&operator, types)?;
        let runtime_schema = self.emit(types, &operator.memory, EmissionMode::Execution)?.output();
        let logical = runtime_schema.schema();
        let memory = &operator.memory;
        let computed = if self.compiled.fact(Fact::ProjectionHasComputation, || projection_has_computation(self.relation())) {
            let bytes = self.allocation_bound()?
                .checked_add(rtdb_format::ipc::schema_translation_bound(batch.schema_ref())?)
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
                let Some(rtdb_query_columnar::Column::Arrow { array, field, .. }) = columns.get(position) else { return Ok(None); };
                (array, field.as_ref(), false)
            } else {
                return Ok(None);
            };
            if field.data_type() != array.data_type() || field.metadata() != source.metadata() {
                return Ok(None);
            }
            sources.push((array, direct));
        }
        let bytes = fields.len().checked_mul(size_of::<ArrayRef>())
            .and_then(|bytes| bytes.checked_add(size_of::<OwnedBatch>() + 256)).ok_or_else(parameter_projection_size)?;
        let mut reservation = memory.reserve(bytes)?;
        let page = Arc::get_mut(&mut reservation).expect("Parameter projection owns its page reservation");
        let mut arrays = Vec::with_capacity(fields.len());
        for ((array, direct), field) in sources.into_iter().zip(fields) {
            arrays.push(project_parameter_array(field, array, direct, arguments, page, arrow.reservation())?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        let (arrow_schema, schema_reservation) = arrow.into_parts();
        let projected = RecordBatch::try_new_with_options(arrow_schema, arrays, &options)
            .map_err(|error| invalid("output-arrow", error))?;
        let projected = OwnedBatch::with_funded_columns(projected, reservation).with_schema_reservation(schema_reservation);
        let query_span = crate::trace::QueryTrace::start(&context, text);
        let parent = query_span.as_ref().map(|span| span.context());
        let operator = operator.with_tracer(context.tracing.tracer.clone(), parent);
        let operator_trace = crate::trace::operator_trace(&self.physical, &operator);
        let context = Arc::clone(&context).with_tracer(context.tracing.tracer.clone(), parent);
        let trace = crate::trace::CursorTrace::new(&context, "output", "query.cursor.output", true);
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        Ok(Some(QueryCursor { schema, runtime_schema, result_arrow: None, input: Some(QueryInput::Projection { batch: Some(projected), trace: operator_trace }), context,
            sample, trace, query_span, plan_reservation: self._plan_reservation.clone() }))
    }

    async fn open(&self, context: Arc<QueryContext>, parameters: Vec<Value>, text: Option<&str>, batching: Batching) -> Result<QueryCursor> {
        let context = context.with_plaintext();
        let retention = Arc::clone(&context);
        let open = stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || {
            Box::pin(self.open_retained(context, parameters, text, batching))
        });
        measured_open(retention, open).await
    }

    async fn open_retained(&self, context: Arc<QueryContext>, mut parameters: Vec<Value>, text: Option<&str>, batching: Batching) -> Result<QueryCursor> {
        if parameters.len() < self.required_parameter_count { return Err(invalid("missing-parameter", "Query has fewer parameters than its prepared plan")); }
        let context = context.reopen_sql_snapshot(&self.settings, rtdb_expr::Parameters::Values(&parameters)).await?;
        let context = context.resident_for(&dependencies(self.relation())).await?;
        self.check_dependencies(&context)?;
        let bound = parameters.iter().try_fold(self.allocation_bound()?, |bytes, value| {
            bytes.checked_add(value.retained_bytes()?.checked_mul(16).ok_or_else(|| invalid("parameter-size", "Parameter type allocation overflow"))?).ok_or_else(|| invalid("parameter-size", "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let schema = self.emit_result_schema(&context, &declared_value_types(&self.declared(parameters.len(), EmissionMode::ArrowFields)?, &parameters))?;
        parameters.iter_mut().try_for_each(rtdb_columnar::admit_execution_value)?;
        let arguments = rtdb_expr::Parameters::Values(&parameters);
        let context = self.expose_snapshot_token(context.apply_settings(&self.settings, arguments)?)?;
        self.record_claim_reads(&context, arguments);
        self.open_bound(context, schema, text, batching, move |memory| {
            let types = declared_value_types(&self.declared(parameters.len(), EmissionMode::Execution)?, &parameters);
            let result = BoundParameters::new(parameters, types, memory);
            drop(temporary);
            result
        }).await
    }

    async fn open_arrow(&self, context: Arc<QueryContext>, batch: OwnedBatch, row: usize, types: &[LogicalType], text: Option<&str>,
                        batching: Batching, claim: Option<&mut ClaimFootprint>) -> Result<QueryCursor> {
        if types.len() < self.required_parameter_count { return Err(invalid("missing-parameter", "Query has fewer parameters than its prepared plan")); }
        let bound = types.iter().try_fold(self.allocation_bound()?, |bytes, ty| {
            ty.retained_bytes()?.checked_mul(8).and_then(|size| bytes.checked_add(size))
                .ok_or_else(|| invalid("parameter-size", "Parameter type allocation overflow"))
        })?;
        let temporary = context.memory.reserve(bound)?;
        let execution_types = declared_field_types(&self.declared(types.len(), EmissionMode::Execution)?, types, EmissionMode::Execution);
        let mut parameters = BoundParameters::from_arrow(batch, row, execution_types, &context.memory)?;
        let context = {
            let params = rtdb_query_operators::expression_execution::ExprParameters(&parameters);
            context.reopen_sql_snapshot(&self.settings, params.as_parameters()).await?
        };
        let context = context.resident_for(&dependencies(self.relation())).await?;
        {
            let params = rtdb_query_operators::expression_execution::ExprParameters(&parameters);
            if let Some(claim) = claim { *claim = self.claim_footprint(&context, params.as_parameters()); }
        }
        self.check_dependencies(&context)?;
        let schema = self.emit_result_schema(&context, &declared_field_types(&self.declared(types.len(), EmissionMode::ArrowFields)?, types, EmissionMode::ArrowFields))?;
        drop(temporary);
        let context = {
            let params = rtdb_query_operators::expression_execution::ExprParameters(&parameters);
            let context = self.expose_snapshot_token(context.apply_settings(&self.settings, params.as_parameters())?)?;
            self.record_claim_reads(&context, params.as_parameters());
            context
        };
        parameters.use_execution_budget(&context.memory);
        self.open_bound(context, schema, text, batching, |_| Ok(parameters)).await
    }

    fn expose_snapshot_token(&self, context: Arc<QueryContext>) -> Result<Arc<QueryContext>> {
        fn requests_token(relation: &Relation) -> bool {
            relation.expressions().into_iter().any(|expression| {
                let mut found = false;
                expression.visit(&mut |expression| {
                    found |= matches!(expression, Expr::Call { name, .. } if name.is(rtdb_plan::BuiltinFunction::SnapshotToken));
                });
                found
            }) || relation.children().into_iter().any(|child| requests_token(child))
        }
        if context.snapshot_token().is_none() && context.snapshot_tokens.is_some() && self.compiled.fact(Fact::RequestsToken, || requests_token(self.relation()))
            && let Some(token) = context.issue_snapshot_token()?
        {
            return context.with_exact_snapshot_token(token);
        }
        Ok(context)
    }

    fn declared(&self, width: usize, mode: EmissionMode) -> Result<Arc<[Option<LogicalType>]>> { self.compiled.declared(self.relation(), width, mode) }

    fn allocation_bound(&self) -> Result<usize> { self.compiled.allocation_bound(self.relation()) }

    fn check_dependencies(&self, context: &QueryContext) -> Result<()> {
        for dependency in dependencies(self.relation()) {
            let Some(current) = context.catalog.table(&dependency.name)? else {
                if dependency.oid.is_none() && dependency.columns.is_empty() { continue; }
                return Err(invalid("stale-plan", "Prepared table is no longer present"));
            };
            if current.oid != dependency.oid || current.columns != dependency.columns {
                return Err(invalid("stale-plan", "Prepared table OID or column types changed; prepare against the execution snapshot"));
            }
        }
        Ok(())
    }

    async fn open_bound(&self, context: Arc<QueryContext>, schema: Arc<RuntimeSchema>, text: Option<&str>, batching: Batching,
        bind: impl FnOnce(&Arc<MemoryBudget>) -> Result<BoundParameters>) -> Result<QueryCursor> {
        let query_span = crate::trace::QueryTrace::start(&context, text);
        let context = match &query_span {
            None if context.tracing.parent.is_none() => context,
            span => Arc::clone(&context).with_tracer(context.tracing.tracer.clone(), span.as_ref().map(|span| span.context())),
        };
        if let QueryOutput::Plan(plan) = &self.output {
            let reservation = context.memory.reserve(plan.copy_bound()?)?;
            let mut cursor = QueryCursor::from_report_rows(&plan.schema, ReportRows::Plan { plan: Arc::clone(plan), _reservation: reservation }, context, None)?;
            cursor.query_span = query_span;
            cursor.plan_reservation = self._plan_reservation.clone();
            return Ok(cursor);
        }
        let parameters = Arc::new(bind(&context.memory)?);
        let runtime_schema = self.emit(parameters.types(), &context.memory, EmissionMode::Execution)?;
        let analysis = if matches!(&self.output, QueryOutput::Analyze(_)) || crate::trace::operator_evidence_enabled(&context) {
            Some(crate::analysis::AnalysisNode::new(&self.physical, &context)?)
        } else { None };
        let execution = Execution { context: Arc::clone(&context), parameters, outer: rtdb_query_operators::expression_execution::OuterRows::empty(&context.memory)?, bindings: None, analysis: analysis.clone() };
        let cancellation = context.cancellation.clone();
        let owner = context.owner_cancellation.clone();
        let operators = Arc::clone(&runtime_schema);
        let input = owner.run_until_cancelled(cancellation.run_until_cancelled(async {
            if !context.indexes.is_empty() && !matches!(batching, Batching::Pages)
                && let Some(batches) = crate::operators::build_ordered_columns(
                    Arc::clone(&operators), execution.clone(), (0..operators.schema().len()).collect(),
                ).await?
            {
                return Ok(QueryInput::Ordered(batches));
            }
            match batching {
                Batching::Pages => {
                    if let Some(batches) = crate::operators::build_column_pages(Arc::clone(&operators), execution.clone()).await? {
                        return Ok(QueryInput::ColumnPages(batches));
                    }
                    Err(invalid("column-plan", "Semantic-page query could not open as Arrow"))
                }
                Batching::Rows | Batching::Columns | Batching::ColumnRows => match crate::operators::build_columns(Arc::clone(&operators), execution.clone()).await? {
                    Some(input) => {
                        if matches!(batching, Batching::Rows | Batching::ColumnRows) || self.compiled.fact(Fact::FillsRowBatches, || fills_row_batches(operators.relation())) {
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
                    None => Err(invalid("column-plan", "Query could not open as Arrow")),
                },
            }
        })).await.flatten().ok_or_else(cancelled)??;
        let sample = Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query));
        if let (QueryOutput::Analyze(schema), Some(analysis)) = (&self.output, analysis) {
            match input {
                QueryInput::Columns(ColumnOutput { mut input, .. }) | QueryInput::ColumnPages(mut input) | QueryInput::Ordered(mut input) => {
                    while owner.run_until_cancelled(cancellation.run_until_cancelled(input.next_batch())).await.flatten().ok_or_else(cancelled)??.is_some() {
                        context.check_cancelled()?;
                    }
                }
                QueryInput::Rows { .. } | QueryInput::TypedRows(_) | QueryInput::Projection { .. } => return Err(invalid("analysis-input", "Query analysis requires an execution cursor")),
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
        Ok(QueryCursor { schema, runtime_schema: runtime_schema.output(), result_arrow: None, input: Some(input), context, sample, trace, query_span, plan_reservation: self._plan_reservation.clone() })
    }
}

async fn measured_open<T>(context: Arc<QueryContext>, mut open: std::pin::Pin<Box<impl std::future::Future<Output = Result<T>>>>) -> Result<T> {
    let counter = context.query_cpu.clone();
    let mut task = std::pin::pin!(context.reading(async {
        match counter {
            Some(counter) => crate::query_cpu::measure(counter, open.as_mut()).await,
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
    invalid("parameter-size", "Projected parameters exceed addressable memory")
}

const PARAMETER_PROJECTION_RETENTION_SLACK: usize = 4096;

fn project_parameter_array(
    field: &ArrowField, array: &ArrayRef, direct: bool, arguments: &OwnedBatch,
    page: &mut MemoryReservation, schema: &Arc<MemoryReservation>,
) -> Result<ArrayRef> {
    if array.nulls().is_none() && array.data_type() != &DataType::Boolean
        && !rtdb_query_columnar::nested_layout(array.data_type())
    {
        let backing = parameter_projection_backing(array, direct, arguments);
        let retained = page.bytes();
        if array.len() != 1 || array.data_type() == &DataType::Null {
            let descriptors = array.get_array_memory_size().checked_sub(array.get_buffer_memory_size())
                .and_then(|bytes| bytes.checked_add(64)).ok_or_else(parameter_projection_size)?;
            page.grow_to(retained.checked_add(descriptors).ok_or_else(parameter_projection_size)?)?;
        }
        let view = if array.len() == 1 { Arc::clone(array) } else { array.slice(0, 1) };
        if backing <= PARAMETER_PROJECTION_RETENTION_SLACK
            || rtdb_columnar::visible_buffer_bytes(std::slice::from_ref(&view)).is_some_and(|visible| {
                backing <= visible.saturating_mul(2).saturating_add(PARAMETER_PROJECTION_RETENTION_SLACK)
            })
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
    retain_result_array(copy, scratch, ResultArrayFunding::Copy, page, schema)
}

fn parameter_projection_backing(array: &ArrayRef, direct: bool, arguments: &OwnedBatch) -> usize {
    if array.data_type() == &DataType::Null { return 0; }
    let backing = array.get_buffer_memory_size();
    let charge = arguments.reservation().bytes();
    if direct { return backing.max(charge); }

    // A same-type vector cast can return its input view, whose wrapped buffers report only the view's size.
    let data = array.to_data();
    arguments.batch().columns().iter().filter(|source| source.data_type() == array.data_type())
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
    relation: &Relation, arguments: &OwnedBatch, context: &QueryContext,
) -> Result<Option<Vec<rtdb_query_columnar::Column>>> {
    use rtdb_query_columnar::{Column, ColumnBatch};

    let parameters = ColumnBatch::from_owned(arguments.slice(0, 1)?)?;
    let types = arguments.batch().schema_ref().fields().iter()
        .map(|field| rtdb_columnar::from_field(field.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let bound_params = BoundParameters::from_arrow(arguments.clone(), 0, types, &context.memory)?;
    let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory)?;
    let cancellation = rtdb_query_operators::expression_execution::TokenCancellation {
        query: &context.cancellation,
        owner: &context.owner_cancellation,
    };
    let names = rtdb_query_operators::expression_execution::CatalogNamesAdapter {
        catalog: Some(&context.catalog),
        scope: &scope,
    };
    static NO_ENTROPY: rtdb_lang::UnsupportedEntropy = rtdb_lang::UnsupportedEntropy;
    let instant = if context.statement_instant.is_pinned() {
        rtdb_lang::StatementInstant::pinned(context.statement_instant.as_instant())
    } else {
        rtdb_lang::StatementInstant::observed_instant(context.statement_instant.as_instant(), None)
    };
    let eval_ctx = rtdb_lang::EvalContext {
        timezone: context.session_env.timezone().clone(),
        statement_instant: instant,
        entropy: context.entropy().unwrap_or(&NO_ENTROPY),
        budget: &context.memory,
        allocation: &scope,
        cancellation: &cancellation,
        names: &names,
        principal: context.session_env.principal(),
        database: context.session_env.database(),
        search_path: context.session_env.search_path(),
        server_version: &context.session_env.server_identity().version,
    };
    let bound_column = |expr: &Expr, schema: &Schema, input: &[Column]| -> Result<Option<Column>> {
        if let Expr::Parameter { index, .. } = expr {
            return Ok(parameters.columns.get(*index).map(Column::duplicate));
        }
        if let Expr::Column { id, .. } = expr {
            return Ok(schema.position(*id).and_then(|pos| input.get(pos)).map(Column::duplicate));
        }
        let Ok(program) = rtdb_eval::Program::bind_builtin(expr, schema) else {
            return Ok(None);
        };
        let batch = ColumnBatch::settled(
            input.iter().map(Column::duplicate).collect(),
            1,
            context.memory.reserve(0)?,
        )?;
        let mut run = rtdb_eval::ProgramRun::with_builtins(&program, &bound_params);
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
        .ok_or_else(|| invalid("plan-size", "Prepared plan allocation overflow"))?;
    memory.reserve(bytes)
}

enum QueryInput {
    Rows { input: ReportRows, offset: usize },
    TypedRows(Box<TypedOutputPage>),
    Columns(ColumnOutput),
    ColumnPages(rtdb_query_columnar::BoxBatchCursor),
    Ordered(rtdb_query_columnar::BoxBatchCursor),
    Projection { batch: Option<OwnedBatch>, trace: Option<crate::trace::CursorTrace> },
}

type TypedOutputPage = dyn FnMut(&Schema, &mut Option<ResultArrowSchema>, &QueryContext) -> Result<Option<OwnedBatch>> + Send;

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
    input: rtdb_query_columnar::BoxBatchCursor,
    pending: Option<(Arc<rtdb_query_columnar::ColumnBatch>, usize)>,
    context: Arc<QueryContext>,
}

#[async_trait::async_trait]
impl rtdb_query_columnar::BatchCursor for RowBatchedColumns {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        use rtdb_query_columnar::ColumnBatch;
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
                .ok_or_else(|| invalid("batch-size", "Output batch inventory exceeds addressable memory"))?;
            Arc::get_mut(&mut reservation).expect("The output owns its page inventory").grow_to(bytes)?;
            sources.push(batch);
            spans.push(offset..offset + count);
            rows += count;
        }
        rtdb_query_columnar::gather::gather_batch_spans(sources, &spans, rows, memory)
    }
}

struct ColumnOutput {
    input: rtdb_query_columnar::BoxBatchCursor,
    limit: usize,
    pending: Option<(OwnedBatch, usize)>,
}

type EmitColumns<'a> = dyn FnMut(&Schema, &ResultArrowSchema, &Arc<MemoryBudget>, rtdb_query_columnar::ColumnBatch) -> Result<OwnedBatch> + Send + 'a;

impl ColumnOutput {
    async fn next(&mut self, schema: &Schema, result_arrow: &mut Option<ResultArrowSchema>, memory: &Arc<MemoryBudget>, emit: &mut EmitColumns<'_>) -> Result<Option<OwnedBatch>> {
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
        let count = (batch.batch().num_rows() - offset).min(self.limit);
        if count == batch.batch().num_rows() { return Ok(Some(batch)); }
        let first = u32::try_from(offset).map_err(|_| invalid("batch-size", "Arrow transport row offset exceeds 32 bits"))?;
        let end = u32::try_from(offset + count).map_err(|_| invalid("batch-size", "Arrow transport row range exceeds 32 bits"))?;
        let _indices = memory.reserve(count.checked_mul(std::mem::size_of::<u32>())
            .ok_or_else(|| invalid("batch-size", "Arrow transport selection exceeds addressable memory"))?)?;
        let selection = rtdb_columnar::Selection::Indices((first..end).collect());
        let output = batch.select(&selection)?;
        if offset + count < batch.batch().num_rows() { self.pending = Some((batch, offset + count)); }
        Ok(Some(output))
    }
}

#[derive(Clone, Copy)]
enum Batching { Rows, Pages, Columns, ColumnRows }

fn row_bytes(values: &[Value], capacity: usize) -> Result<usize> {
    let spare = capacity.saturating_sub(values.len())
        .checked_mul(std::mem::size_of::<Value>())
        .and_then(|bytes| bytes.checked_add(256))
        .ok_or_else(|| invalid("row-size", "Retained row capacity overflow"))?;
    values.iter().try_fold(spare, |bytes, value| {
        bytes.checked_add(value.retained_bytes()?).ok_or_else(|| invalid("row-size", "Retained row size overflow"))
    })
}

pub struct QueryCursor { schema: Arc<RuntimeSchema>, runtime_schema: Arc<RuntimeSchema>, result_arrow: Option<ResultArrowSchema>, input: Option<QueryInput>, context: Arc<QueryContext>, sample: Option<ExecutionSample>, trace: Option<crate::trace::CursorTrace>, query_span: Option<crate::trace::QueryTrace>, plan_reservation: Option<Arc<MemoryReservation>> }
impl QueryCursor {
    /// The caller reserves before allocating rows; the reservation must cover their complete retained capacities.
    /// The returned cursor owns the rows and a child cancellation scope; its parent context stays usable after cancellation.
    pub fn from_rows(schema: Schema, rows: Vec<Vec<Value>>, context: Arc<QueryContext>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        Self::from_rows_with_sample(schema, rows, context, reservation, None)
    }
    fn from_rows_with_sample(schema: Schema, rows: Vec<Vec<Value>>, context: Arc<QueryContext>, reservation: Arc<MemoryReservation>, sample: Option<ExecutionSample>) -> Result<Self> {
        let retained = rows.iter().try_fold(rows.capacity().checked_mul(std::mem::size_of::<Vec<Value>>()).ok_or_else(|| invalid("row-size", "Row container size overflow"))?, |bytes, row| {
            if row.len() != schema.len() { return Err(invalid("row-width", "Owned row differs from declared schema")); }
            bytes.checked_add(row_bytes(row, row.capacity())?).ok_or_else(|| invalid("row-size", "Owned row size overflow"))
        })?;
        if retained > reservation.bytes() { return Err(invalid("row-reservation", "Owned rows exceed their memory reservation")); }
        Self::from_report_rows(&schema, ReportRows::Owned { rows: rows.into_iter(), _reservation: reservation }, context, sample)
    }
    fn from_report_rows(schema: &Schema, input: ReportRows, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        Self::from_output(schema, QueryInput::Rows { input, offset: 0 }, context, sample)
    }

    /// Builds Arrow pages lazily in input order with up to `context.options.batch_rows` rows per pull.
    /// `write_columns` must return one array per schema field with a value for every row of the page.
    /// `column_bound` must cover each column's allocations before `write_columns` runs for a page.
    /// The row reservation must cover the complete retained capacity and stays charged until the input is released.
    #[doc(hidden)]
    pub fn from_typed_rows<R: Send + 'static>(
        schema: Schema,
        rows: Vec<R>,
        context: Arc<QueryContext>,
        reservation: Arc<MemoryReservation>,
        column_bound: fn(usize, &LogicalType, &[R]) -> Result<usize>,
        write_columns: fn(&[R]) -> Vec<ArrayRef>,
    ) -> Result<Self> {
        let mut retained = (rows.into_iter(), reservation);
        let input = QueryInput::TypedRows(Box::new(move |schema, cache, context| {
            let (rows, _) = &mut retained;
            let count = rows.len().min(context.options.batch_rows);
            if count == 0 {
                return Ok(None);
            }
            let page = &rows.as_slice()[..count];
            let mut bound = 4096usize;
            for (column, field) in schema.fields().iter().enumerate() {
                bound = bound
                    .checked_add(column_bound(column, &field.data_type, page)?)
                    .ok_or_else(|| {
                        invalid("batch-size", "Output batch allocation bound overflow")
                    })?;
            }
            let reservation = context.memory.reserve(bound)?;
            let arrow = ResultArrowSchema::cached(cache, schema, &context.memory)?;
            let arrays = write_columns(page);
            rows.by_ref().take(count).for_each(drop);
            arrow.own_batch(arrays, count, reservation).map(Some)
        }));
        Self::from_output(&schema, input, context, None)
    }

    fn from_output(schema: &Schema, input: QueryInput, context: Arc<QueryContext>, sample: Option<ExecutionSample>) -> Result<Self> {
        let runtime_schema = RuntimeSchema::fixed(schema, &context.memory)?;
        let sample = sample.or_else(|| Some(ExecutionSample::new(context.tracing.observer.clone(), ExecutionTimer::Query)));
        Ok(Self { schema: Arc::clone(&runtime_schema), runtime_schema, result_arrow: None, input: Some(input), context: context.execution_child().with_plaintext(), sample, trace: None, query_span: None, plan_reservation: None })
    }
    pub fn schema(&self) -> &Schema { self.schema.schema() }
    pub fn context(&self) -> &Arc<QueryContext> { &self.context }
    /// Batch fields derived from this execution's pinned catalog, before any rows are read.
    /// The advertised result fields remain available through `schema`.
    pub fn runtime_schema(&self) -> &Schema { self.runtime_schema.schema() }
    pub fn cancel(&mut self) { self.context.cancellation.cancel(); self.finish_trace(); self.sample = None; }
    /// Encodes one batch before returning to the transport. The encoder must
    /// return detached wire data and must not retain the borrowed Arrow buffers.
    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&OwnedBatch) -> T) -> Result<Option<T>> {
        let answer = self.next_batch().await?.as_ref().map(encode);
        self.delivery_grant().await?;
        Ok(answer)
    }

    /// Rechecks the units behind batches retained by a caller after a pull or encoding.
    pub fn delivery_grant(&self) -> impl Future<Output = Result<rtdb_unit_store::sealing::PlaintextDelivery>> + Send + use<> {
        let context = Arc::clone(&self.context);
        async move { context.delivery_grant().await }
    }

    pub async fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        self.next_batch_with(&mut cached_column_batch).await
    }


    async fn next_batch_with(&mut self, emit: &mut EmitColumns<'_>) -> Result<Option<OwnedBatch>> {
        if let Err(error) = self.context.check_cancelled() { self.release_input(); self.record_error(); return Err(error); }
        let token = self.context.cancellation.clone();
        let owner = self.context.owner_cancellation.clone();
        if let Some(trace) = &mut self.trace { trace.start(); }
        let started = self.trace.as_ref().map(CursorTrace::pull);
        let retention = self.context.clone();
        let counter = self.context.query_cpu.clone();
        let pull = async {
            let mut pull = std::pin::pin!(self.pull_batch(emit));
            match counter {
                Some(counter) => owner.run_until_cancelled(token.run_until_cancelled(crate::query_cpu::measure(counter, pull.as_mut()))).await,
                None => owner.run_until_cancelled(token.run_until_cancelled(pull)).await,
            }
        };
        let result = retention.reading(async { pull.await.flatten().ok_or_else(cancelled)? }).await;
        let result = result.and_then(|batch| {
            self.context.catalog.check_view_lease()?;
            self.context.check_cancelled()?;
            Ok(batch)
        });
        match result {
            Ok(batch) => { if let (Some(trace), Some(started)) = (&mut self.trace, started) { trace.completed(started, batch.as_ref().map(|batch| batch.batch().num_rows())); } if batch.is_none() { self.release_input(); } Ok(batch) }
            Err(error) => { self.release_input(); self.record_error(); Err(error) }
        }
    }
    fn record_error(&self) { if let Some(observer) = &self.context.tracing.observer { observer.record_error(ExecutionError::Query); } }
    /// Records an error while consuming a returned batch, such as row encoding or transport writing.
    /// Do not call this for `next_batch` failures, which the cursor already records.
    pub fn record_consumer_error(&self) { self.record_error(); }
    fn release_input(&mut self) {
        self.input = None;
        self.result_arrow = None;
    }
    fn finish_trace(&mut self) {
        self.release_input();
        self.trace = None;
        self.query_span = None;
    }
    async fn pull_batch(&mut self, emit: &mut EmitColumns<'_>) -> Result<Option<OwnedBatch>> {
        let Some(input) = &mut self.input else { return Ok(None); };
        let rows = match input {
            QueryInput::Projection { batch, trace } => {
                let started = trace.as_ref().map(CursorTrace::pull);
                if let Some(trace) = trace { trace.start(); }
                let batch = batch.take();
                if let (Some(trace), Some(started)) = (trace, started) { trace.completed(started, batch.as_ref().map(|batch| batch.batch().num_rows())); }
                return Ok(batch);
            }
            QueryInput::ColumnPages(input) => {
                let Some(batch) = input.next_batch().await? else { return Ok(None); };
                batch.validate_readable(&self.context)?;
                let schema = self.runtime_schema.schema();
                check_output_width(schema, &batch)?;
                let arrow = ResultArrowSchema::cached(&mut self.result_arrow, schema, &self.context.memory)?;
                return cached_column_batch(schema, arrow, &self.context.memory, batch).map(Some);
            }
            QueryInput::Columns(output) => {
                return output.next(self.runtime_schema.schema(), &mut self.result_arrow, &self.context.memory, emit).await;
            }
            QueryInput::Ordered(input) => loop {
                let Some(batch) = input.next_batch().await? else { return Ok(None); };
                if batch.len != 0 {
                    let schema = self.runtime_schema.schema();
                    check_output_width(schema, &batch)?;
                    let arrow = ResultArrowSchema::cached(&mut self.result_arrow, schema, &self.context.memory)?;
                    return cached_column_batch(schema, arrow, &self.context.memory, batch).map(Some);
                }
            },
            QueryInput::TypedRows(next) => {
                return next(self.runtime_schema.schema(), &mut self.result_arrow, &self.context);
            }
            QueryInput::Rows { input, offset } => {
                let limit = self.context.options.batch_rows;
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
        let schema = self.runtime_schema.schema();
        let mut bound = 4096usize;
        for (column, field) in schema.fields().iter().enumerate() {
            bound = bound.checked_add(estimate_builder_bytes_refs(&field.data_type, rows.iter().map(|row| &row[column]))?).ok_or_else(|| invalid("batch-size", "Output batch allocation bound overflow"))?;
        }
        let reservation = self.context.memory.reserve(bound)?;
        let arrow = ResultArrowSchema::cached(&mut self.result_arrow, schema, &self.context.memory)?;
        let arrays: Vec<ArrayRef> = schema.fields().iter().enumerate().map(|(column, field)| {
            copy_array_refs(&field.data_type, &rows.iter().map(|row| &row[column]).collect::<Vec<_>>())
        }).collect::<Result<_>>()?;
        let count = rows.len();
        if let QueryInput::Rows { input: ReportRows::Owned { rows, .. }, .. } = input {
            rows.by_ref().take(count).for_each(drop);
        }
        arrow.own_batch(arrays, count, reservation).map(Some)
    }
}

enum ReportRows {
    Owned { rows: std::vec::IntoIter<Vec<Value>>, _reservation: Arc<MemoryReservation> },
    Plan { plan: Arc<rtdb_plan::ExplainPlan>, _reservation: Arc<MemoryReservation> },
}
impl Drop for QueryCursor { fn drop(&mut self) { self.context.cancellation.cancel(); self.finish_trace(); } }

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_catalog() -> Result<crate::CatalogSnapshot> {
        let database = crate::DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        crate::CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), database)]), false)
    }

    fn parameter_values() -> Result<Arc<Relation>> {
        let field = rtdb_plan::Field { id: rtdb_plan::ColumnId(0), name: "a".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        Ok(Arc::new(Relation::new(Schema::new(vec![field])?, RelationNode::Values { rows: vec![vec![parameter]] })?))
    }

    #[test]
    fn queries_recharged_from_a_statement_plan_emit_once_into_the_statement_budget() -> Result<()> {
        let statement = MemoryBudget::new(1 << 24);
        let kept = PreparedQuery::new_in(parameter_values()?, &statement)?;
        let catalog = empty_catalog()?;
        let integers = [LogicalType::Scalar(ScalarType::I64)];
        let (first_query, second_query) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
        let (first, second) = (kept.recharged(&first_query)?, kept.recharged(&second_query)?);
        assert!(Arc::ptr_eq(&first.compiled, &kept.compiled) && Arc::ptr_eq(&second.compiled, &kept.compiled));
        let emitted = first.emit(&integers, &first_query, EmissionMode::Execution)?;
        let statement_bytes = statement.used_bytes();
        let again = second.emit(&integers, &second_query, EmissionMode::Execution)?;
        assert!(Arc::ptr_eq(&emitted, &again));
        assert_eq!(statement.used_bytes(), statement_bytes);
        let plan_bytes = kept._plan_reservation.as_ref().unwrap().bytes();
        assert_eq!((first_query.used_bytes(), second_query.used_bytes()), (plan_bytes, plan_bytes));
        let fresh = EmittedRelation::emit(Arc::clone(kept.physical()), &integers, &MemoryBudget::new(1 << 24), EmissionMode::Execution)?;
        assert_eq!(emitted.schema(), fresh.schema());
        drop((first, second, emitted, again));
        assert_eq!((first_query.used_bytes(), second_query.used_bytes()), (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn an_untraced_query_opens_without_a_trace_parent_and_reads_its_rows() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(empty_catalog()?, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let query = PreparedQuery::new_in(parameter_values()?, &memory)?;
        for value in [7, 8] {
            let mut cursor = query.execute(Arc::clone(&context), vec![Value::I64(value)]).await?;
            assert!(cursor.context().tracing.parent.is_none());
            let page = cursor.next_batch().await?.unwrap();
            assert_eq!(rtdb_columnar::read_value(page.batch().schema_ref().field(0), page.batch().column(0).as_ref(), 0)?, Value::I64(value));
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
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())?;
        let mut cursor = query.execute_columns(context, vec![value]).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.batch();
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
    fn queries_of_a_kept_plan_share_its_result_schema() -> Result<()> {
        let statement = MemoryBudget::new(1 << 24);
        let kept = PreparedQuery::new_in(parameter_values()?, &statement)?;
        let context = |memory: &Arc<MemoryBudget>| QueryContext::new(empty_catalog()?, Arc::clone(memory), rtdb_value::timestamp::Timestamp(10), "UTC",
            crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new());
        let (first_memory, second_memory) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
        let first = kept.recharged(&first_memory)?.result_schema(&*context(&first_memory)?)?;
        let second = kept.recharged(&second_memory)?.result_schema(&*context(&second_memory)?)?;
        assert!(Arc::ptr_eq(&first, &second));
        let unkept = PreparedQuery::new(parameter_values()?)?.result_schema(&*context(&first_memory)?)?;
        assert_eq!(first.schema(), unkept.schema());
        assert_eq!(second_memory.used_bytes(), 0);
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
    async fn columns_and_ordered_pages_share_a_funded_zero_field_schema() -> Result<()> {
        use rtdb_query_columnar::{BatchCursor, ColumnBatch};
        use std::collections::BTreeMap;
        use rtdb_value::timestamp::Timestamp;

        struct Pages(std::vec::IntoIter<ColumnBatch>);
        #[async_trait]
        impl BatchCursor for Pages {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.next()) }
        }

        let memory = MemoryBudget::new(1 << 20);
        let database = crate::DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false)?;
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(10), "UTC", crate::QueryOptions::default(),
            &tokio_util::sync::CancellationToken::new())?;
        for ordered in [false, true] {
            let runtime = RuntimeSchema::fixed(&Schema::new(vec![])?, &memory)?;
            let pages = [2, 3].into_iter().map(|rows| ColumnBatch::settled(vec![], rows, memory.reserve(256)?))
                .collect::<Result<Vec<_>>>()?;
            let pages = Box::new(Pages(pages.into_iter()));
            let input = if ordered { QueryInput::Ordered(pages) }
                else { QueryInput::Columns(ColumnOutput { input: pages, limit: usize::MAX, pending: None }) };
            let mut cursor = QueryCursor {
                schema: Arc::clone(&runtime), runtime_schema: runtime, result_arrow: None, input: Some(input),
                context: context.execution_child(), sample: None, trace: None, query_span: None, plan_reservation: None,
            };
            let first = cursor.next_batch().await?.unwrap();
            let second = cursor.next_batch().await?.unwrap();
            assert_eq!(first.batch().num_rows(), 2);
            assert_eq!(second.batch().num_rows(), 3);
            assert_eq!(first.batch().num_columns(), 0);
            assert!(Arc::ptr_eq(first.batch().schema_ref(), second.batch().schema_ref()));
            let charge = Arc::downgrade(cursor.result_arrow.as_ref().unwrap().reservation());
            let sliced = second.slice(1, 1)?;
            drop((cursor, first, second));
            assert!(charge.upgrade().is_some());
            assert!(sliced.owns_schema());
            drop(sliced);
            assert!(charge.upgrade().is_none());
        }
        Ok(())
    }
}
