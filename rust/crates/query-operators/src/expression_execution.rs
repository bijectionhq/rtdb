use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_eval::{
    ParameterValues, Program, ProgramRun,
    parameters::{ArrowBinding, BoundParameters, OverlayValue},
};
use rtdb_lang::{CatalogNamePort, EvalContext as LangEvalContext, StatementInstant as LangStatementInstant, UnsupportedEntropy};
use rtdb_plan::{ColumnId, Expr, Schema, parameters::ParameterIndex};
use rtdb_query_columnar::{BatchWork, Column, ColumnBatch, PredicateSelection, expression_value};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, instant_text::Instant, value::Value};
use tokio_util::sync::CancellationToken;

use crate::{RuntimeSchema, invalid};

pub trait ExpressionContext: BatchWork + Send {
    fn session_env(&self) -> &rtdb_expr::SessionEnv;
    fn statement_instant(&self) -> rtdb_expr::StatementInstant;
    fn current_time(&self) -> Instant { self.statement_instant().as_instant() }
    fn timezone(&self) -> &str { self.session_env().timezone_str() }
    fn entropy(&self) -> Option<&dyn rtdb_effects::Entropy> { None }
    fn monotonic(&self) -> Option<&dyn rtdb_effects::Monotonic> { None }
    fn catalog(&self) -> Option<&dyn rtdb_expr::PgCatalogLookup>;
    fn snapshot_token(&self) -> Option<&str>;
    fn cancellation(&self) -> &CancellationToken;
    fn owner_cancellation(&self) -> &CancellationToken;
    fn observes_operators(&self) -> bool;
}

#[derive(Clone)]
pub struct ExpressionExecution {
    pub context: Arc<dyn ExpressionContext>,
    pub parameters: Arc<BoundParameters>,
    pub outer: Arc<OuterRows>,
}

/// Bridges `rtdb_eval::parameters::BoundParameters` into `rtdb_expr::ParameterLookup` until `rtdb-expr` is retired.
pub struct ExprParameters<'a>(pub &'a BoundParameters);

impl<'a> ExprParameters<'a> {
    pub fn as_parameters(&'a self) -> rtdb_expr::Parameters<'a> {
        match self.0.row_values() {
            Some(values) => rtdb_expr::Parameters::Values(values),
            None => rtdb_expr::Parameters::Lookup(self),
        }
    }
}

impl rtdb_expr::ParameterLookup for ExprParameters<'_> {
    fn width(&self) -> usize { self.0.width() }
    fn value(&self, index: usize) -> Result<Option<&Value>> { self.0.get(index) }
    fn known_value(&self, index: usize) -> Option<&Value> { self.0.known_value(index) }
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.0.arrow_cell(index) }
    fn arrow_backing(&self, index: usize) -> Option<&Arc<MemoryReservation>> { self.0.arrow_backing(index) }
}

pub struct TokenCancellation<'a> {
    pub query: &'a CancellationToken,
    pub owner: &'a CancellationToken,
}

impl rtdb_lang::Cancellation for TokenCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.query.is_cancelled() || self.owner.is_cancelled()
    }
}

pub struct CatalogNamesAdapter<'a> {
    pub catalog: Option<&'a dyn rtdb_expr::PgCatalogLookup>,
    pub scope: &'a rtdb_budget::allocation::AllocationScope,
}

impl CatalogNamePort for CatalogNamesAdapter<'_> {
    fn resolve_regclass(&self, name: &str, search_path: &[String]) -> Result<Option<i32>> {
        let Some(catalog) = self.catalog else { return Ok(None); };
        if let Some((schema, table)) = name.split_once('.') {
            return catalog.relation_oid(Some(schema), table, self.scope);
        }
        for schema in search_path {
            if let Some(oid) = catalog.relation_oid(Some(schema), name, self.scope)? {
                return Ok(Some(oid));
            }
        }
        catalog.relation_oid(None, name, self.scope)
    }

    fn resolve_regproc(&self, _name: &str, _search_path: &[String]) -> Result<Option<i32>> {
        Ok(None)
    }

    fn format_regclass(&self, oid: i32) -> Result<Option<String>> {
        let Some(catalog) = self.catalog else { return Ok(None); };
        catalog.relation_name(oid, self.scope)
    }

    fn format_regproc(&self, _oid: i32) -> Result<Option<String>> {
        Ok(None)
    }
}

fn to_lang_instant(inst: rtdb_expr::StatementInstant) -> LangStatementInstant {
    if inst.is_pinned() {
        LangStatementInstant::pinned(inst.as_instant())
    } else {
        LangStatementInstant::observed_instant(inst.as_instant(), None)
    }
}

impl ExpressionExecution {
    pub fn lang_eval_context<'a>(
        &'a self,
        scope: &'a rtdb_budget::allocation::AllocationScope,
        cancellation: &'a TokenCancellation<'a>,
        names: &'a CatalogNamesAdapter<'a>,
    ) -> LangEvalContext<'a> {
        let session = self.context.session_env();
        static NO_ENTROPY: UnsupportedEntropy = UnsupportedEntropy;
        LangEvalContext {
            timezone: session.timezone().clone(),
            statement_instant: to_lang_instant(self.context.statement_instant()),
            entropy: self.context.entropy().unwrap_or(&NO_ENTROPY),
            budget: self.context.memory(),
            allocation: scope,
            cancellation,
            names,
            principal: session.principal(),
            database: session.database(),
            search_path: session.search_path(),
            server_version: &session.server_identity().version,
        }
    }

    pub fn eval_program_selection(&self, program: &Program, batch: &ColumnBatch) -> Result<PredicateSelection> {
        let scope = self.scope()?;
        let cancellation = TokenCancellation {
            query: self.context.cancellation(),
            owner: self.context.owner_cancellation(),
        };
        let names = CatalogNamesAdapter {
            catalog: self.context.catalog(),
            scope: &scope,
        };
        let ctx = self.lang_eval_context(&scope, &cancellation, &names);
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let mut run = ProgramRun::with_builtins(program, &inputs);
        run.eval_predicate_selection(batch, &ctx)
    }

    pub fn eval_program_truth(&self, program: &Program, batch: &ColumnBatch) -> Result<Vec<Option<bool>>> {
        let scope = self.scope()?;
        let cancellation = TokenCancellation {
            query: self.context.cancellation(),
            owner: self.context.owner_cancellation(),
        };
        let names = CatalogNamesAdapter {
            catalog: self.context.catalog(),
            scope: &scope,
        };
        let ctx = self.lang_eval_context(&scope, &cancellation, &names);
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let mut run = ProgramRun::with_builtins(program, &inputs);
        run.eval_truth(batch, &ctx)
    }

    pub fn eval_program_column(&self, program: &Program, batch: &ColumnBatch) -> Result<(Column, Arc<MemoryReservation>)> {
        let scope = self.scope()?;
        let cancellation = TokenCancellation {
            query: self.context.cancellation(),
            owner: self.context.owner_cancellation(),
        };
        let names = CatalogNamesAdapter {
            catalog: self.context.catalog(),
            scope: &scope,
        };
        let ctx = self.lang_eval_context(&scope, &cancellation, &names);
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let mut run = ProgramRun::with_builtins(program, &inputs);
        run.eval_column(batch, &ctx)
    }

    pub fn eval_expr_column(&self, expr: &Expr, schema: &Schema, batch: &ColumnBatch) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
        let Ok(program) = Program::bind_builtin(expr, schema) else {
            return Ok(None);
        };
        self.eval_program_column(&program, batch).map(Some)
    }

    fn eval_context<'a>(
        &'a self,
        scope: &'a rtdb_budget::allocation::AllocationScope,
        inputs: &'a ExpressionInputs<'a>,
        outer_rows: &'a [rtdb_expr::OuterRow<'a>],
    ) -> rtdb_expr::EvalContext<'a> {
        let statement = rtdb_expr::StatementEnv::pure(
            self.context.session_env(),
            self.context.statement_instant(),
            scope,
        )
        .with_effects(self.context.entropy(), self.context.monotonic());
        rtdb_expr::EvalContext::new(&statement)
            .with_parameters(rtdb_expr::Parameters::Lookup(inputs))
            .with_parameter_types(Some(self.parameters.types()))
            .with_outer_rows(outer_rows)
            .with_snapshot_token(self.context.snapshot_token())
            .with_catalog(self.context.catalog())
    }

    pub fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(self.context.memory()) }
    pub fn expression_type(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema) -> Result<rtdb_value::logical::LogicalType> {
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        rtdb_expr::expression_type(expression,schema,&context)
    }
    pub async fn evaluate(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, row: &[Value]) -> Result<Value> {
        let invocation = self.prepare_expression(expression,schema,scope)?;
        self.evaluate_invocation(scope,&invocation,row).await
    }
    pub fn prepare_expression<'a>(&self, expression: &'a rtdb_plan::Expr, schema: &'a rtdb_plan::Schema, scope: &rtdb_budget::allocation::AllocationScope) -> Result<rtdb_expr::ExpressionInvocation<'a>> {
        self.context.check_cancelled()?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        rtdb_expr::ExpressionInvocation::prepare(expression,schema,&context)
    }
    pub async fn evaluate_invocation(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>, row: &[Value]) -> Result<Value> {
        self.evaluate_invocation_row(scope, invocation, rtdb_expr::ExpressionRow::Values(row)).await
    }
    pub async fn evaluate_invocation_row(
        &self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>,
        row: rtdb_expr::ExpressionRow<'_>,
    ) -> Result<Value> {
        self.context.check_cancelled()?;
        scope.reserve(4096)?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(
            invocation.evaluate_projection_row_async(row,&context))).await.flatten().ok_or_else(cancelled)?
    }
    pub async fn evaluate_invocation_row_with_text(
        &self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>,
        row: rtdb_expr::ExpressionRow<'_>, write: impl FnOnce(&str) -> Result<()> + Send,
    ) -> Result<Option<Value>> {
        self.context.check_cancelled()?;
        scope.reserve(4096)?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(
            invocation.evaluate_projection_row_with_text(row, &context, write))).await.flatten().ok_or_else(cancelled)?
    }
    pub async fn evaluate_apply_argument(
        &self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>, row: &OuterInput,
    ) -> Result<OverlayValue> {
        use std::ops::ControlFlow;

        self.context.check_cancelled()?;
        scope.reserve(4096)?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        let value = invocation.evaluate_projection_row_with_arrow_list(rtdb_expr::ExpressionRow::Borrowed(row), &context, |cell, backing| {
            match backing {
                Some(backing) => ArrowBinding::from_list_cell(cell, backing, invocation.data_type(), self.context.memory()),
                None => Ok(None),
            }
        });
        match self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(value))
            .await.flatten().ok_or_else(cancelled)??
        {
            ControlFlow::Break(binding) => Ok(OverlayValue::Arrow(binding)),
            ControlFlow::Continue(value) => Ok(OverlayValue::Scalar(value)),
        }
    }
    pub async fn evaluate_list_invocation(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>, row: rtdb_expr::ExpressionRow<'_>) -> Result<rtdb_expr::EvaluatedList> {
        self.context.check_cancelled()?;
        scope.reserve(4096)?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(
            invocation.evaluate_list_row_async(row,&context))).await.flatten().ok_or_else(cancelled)?
    }

    pub async fn append_numeric_list_items(
        &self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>,
        row: rtdb_expr::ExpressionRow<'_>, builder: &mut rtdb_value::list_value::ListBuilder,
    ) -> Result<()> {
        self.context.check_cancelled()?;
        scope.reserve(4096)?;
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = self.eval_context(scope, &inputs, &outer_rows);
        self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(
            invocation.append_numeric_list_items(row, &context, builder))).await.flatten().ok_or_else(cancelled)?
    }
}

pub struct OuterInput { pub batch: Arc<rtdb_query_columnar::ColumnBatch>, pub row: usize }

impl rtdb_expr::RowInput for OuterInput {
    fn value(&self, index: usize, scope: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        self.batch.columns.get(index).map(|column| expression_value(column, self.row, false, scope)).transpose()
    }

    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> {
        self.batch.columns.get(index)?.expression_cell(self.row)
    }

    fn arrow_backing(&self, index: usize) -> Option<&Arc<MemoryReservation>> {
        let column = self.batch.columns.get(index)?;
        Some(column.funded_arrow_cell(self.row, self.batch.column_reservation(index))??.owner)
    }
}

struct OuterFrame {
    schema: Arc<RuntimeSchema>,
    input: OuterInput,
    parent: Arc<OuterRows>,
}

pub struct OuterRows {
    frame: Option<OuterFrame>,
    pub len: usize,
    _reservation: Arc<MemoryReservation>,
}

impl OuterRows {
    fn frames(&self) -> impl Iterator<Item = &OuterFrame> {
        std::iter::successors(self.frame.as_ref(), |&frame| frame.parent.frame.as_ref())
    }

    pub fn expression_rows(&self) -> Vec<rtdb_expr::OuterRow<'_>> {
        let mut rows = Vec::with_capacity(self.len);
        rows.extend(self.schemas().map(|schema| rtdb_expr::OuterRow { schema, values: &[] }));
        rows
    }

    pub fn schemas(&self) -> impl Iterator<Item = &rtdb_plan::Schema> {
        self.frames().map(|frame| frame.schema.schema())
    }

    pub fn empty(memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(256)?;
        Ok(Arc::new(Self { frame: None, len: 0, _reservation: reservation }))
    }

    pub fn prepend(self: &Arc<Self>, schema: &Arc<RuntimeSchema>, input: OuterInput, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let len = self.len.checked_add(1).ok_or_else(|| invalid("outer-size", "Outer row bindings exceed addressable memory"))?;
        let reservation = memory.reserve(256)?;
        let frame = OuterFrame { schema: Arc::clone(schema), input, parent: Arc::clone(self) };
        Ok(Arc::new(Self { frame: Some(frame), len, _reservation: reservation }))
    }
}

pub struct ExpressionInputs<'a> { pub parameters: &'a BoundParameters, pub outer: &'a OuterRows }

impl ParameterValues for ExpressionInputs<'_> {
    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        self.parameters.parameter_value(index)
    }

    fn correlated_value(&self, depth: usize, id: ColumnId) -> Result<Option<Value>> {
        let Some(frame) = self.outer.frames().nth(depth) else { return Ok(None); };
        let Some(position) = frame.schema.schema().position(id) else { return Ok(None); };
        rtdb_expr::RowInput::value(&frame.input, position, None)
    }
}

impl rtdb_expr::ParameterLookup for ExpressionInputs<'_> {
    fn width(&self) -> usize { self.parameters.width() }
    fn value(&self, position: usize) -> Result<Option<&Value>> { self.parameters.get(position) }
    fn known_value(&self, position: usize) -> Option<&Value> { self.parameters.known_value(position) }
    fn arrow_cell(&self, position: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.parameters.arrow_cell(position) }
    fn arrow_backing(&self, position: usize) -> Option<&Arc<MemoryReservation>> {
        self.parameters.arrow_backing(position)
    }

    fn correlated_value(&self, depth: usize, position: usize, scope: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        self.outer.frames().nth(depth).map_or(Ok(None), |frame| rtdb_expr::RowInput::value(&frame.input, position, scope))
    }
}

/// Outer row bindings past addressable memory: a program limit (SQLSTATE 54000), not a malformed query.
pub fn outer_bindings_size() -> Anomaly {
    Anomaly::incorrect("rtdb.query/expression-size", "Outer row bindings exceed addressable memory").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}

pub(crate) fn cancelled() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "xtdb/query-cancelled", "Query execution was cancelled")
}
