use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_eval::{
    ExpressionRow, ParameterValues, Program, ProgramRun, RowInput,
    parameters::{ArrowBinding, BoundParameters, OverlayValue},
};
use rtdb_lang::{
    CatalogNamesAdapter, EvalContext as LangEvalContext, PgCatalogLookup, SessionEnv,
    StatementInstant,
};
use rtdb_plan::{ColumnId, Expr, Schema, parameters::ParameterIndex};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, PredicateSelection, expression_value};
use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, LimitKind, Result},
    instant_text::Instant,
    logical::LogicalType,
    value::Value,
};
use tokio_util::sync::CancellationToken;

use crate::{RuntimeSchema, invalid};

pub trait ExpressionContext: BatchWork + Send {
    fn session_env(&self) -> &SessionEnv;
    fn statement_instant(&self) -> StatementInstant;
    fn current_time(&self) -> Instant { self.statement_instant().as_instant() }
    fn timezone(&self) -> &str { self.session_env().timezone_str() }
    fn entropy(&self) -> Option<&dyn logkeeper_contract::effects::Entropy> { None }
    fn monotonic(&self) -> Option<&dyn logkeeper_contract::effects::Monotonic> { None }
    fn catalog(&self) -> Option<&dyn PgCatalogLookup>;
    fn text_scores(&self) -> Option<&dyn rtdb_lang::context::TextScores> { None }
    fn functions(&self) -> &rtdb_lang::FunctionCatalog { rtdb_lang::FunctionCatalog::shared_builtins() }
    fn snapshot_token(&self) -> Option<&str>;
    fn cancellation(&self) -> &CancellationToken;
    fn owner_cancellation(&self) -> &CancellationToken;
    fn observes_operators(&self) -> bool;
    fn morsel_config(&self) -> crate::morsel::MorselConfig {
        crate::morsel::MorselConfig::default()
    }
}

#[derive(Clone)]
pub struct ExpressionExecution {
    pub context: Arc<dyn ExpressionContext>,
    pub parameters: Arc<BoundParameters>,
    pub outer: Arc<OuterRows>,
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

fn eval_context<'a>(
    context: &'a dyn ExpressionContext,
    scope: &'a rtdb_budget::allocation::AllocationScope,
    cancellation: &'a TokenCancellation<'a>,
    names: &'a CatalogNamesAdapter<'a>,
) -> LangEvalContext<'a> {
    let mut ctx = context.session_env().eval_context(
        context.statement_instant(),
        context.memory(),
        scope,
        cancellation,
        names,
        context.entropy(),
    );
    ctx.text_scores = context.text_scores();
    ctx.snapshot_token = context.snapshot_token();
    ctx
}

/// Whether `error` is of the query, such as memory that runs out, and says nothing of the expression that met it.
pub(crate) fn is_of_the_query(error: &Anomaly) -> bool {
    matches!(error.kind, Kind::Busy(_) | Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)))
}

/// Whether each of `constants`, which read no row, has a value in this execution. Fails only where the query is cancelled or
/// has no memory left, which say nothing of a constant.
pub fn constants_have_values(
    context: &dyn ExpressionContext, parameters: rtdb_eval::Parameters<'_>, constants: &[Expr],
) -> Result<bool> {
    let schema = Schema::default();
    for constant in constants {
        context.check_cancelled()?;
        let value = (|| {
            let scope = rtdb_budget::allocation::AllocationScope::new(context.memory())?;
            let cancellation = TokenCancellation { query: context.cancellation(), owner: context.owner_cancellation() };
            let names = CatalogNamesAdapter { catalog: context.catalog(), scope: &scope };
            let ctx = eval_context(context, &scope, &cancellation, &names);
            let program = Program::bind_builtin(constant, &schema)?;
            ProgramRun::new(&program, context.functions(), &parameters).eval_row(ExpressionRow::Values(&[]), &ctx)
        })();
        if let Err(error) = value {
            context.check_cancelled()?;
            return if is_of_the_query(&error) { Err(error) } else { Ok(false) };
        }
    }
    Ok(true)
}

impl ExpressionExecution {
    pub fn lang_eval_context<'a>(
        &'a self,
        scope: &'a rtdb_budget::allocation::AllocationScope,
        cancellation: &'a TokenCancellation<'a>,
        names: &'a CatalogNamesAdapter<'a>,
    ) -> LangEvalContext<'a> {
        eval_context(self.context.as_ref(), scope, cancellation, names)
    }

    pub fn eval_program_selection(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<PredicateSelection> {
        self.eval_program_selection_with_config(program, batch, self.context.morsel_config())
    }

    pub fn eval_program_selection_with_config(
        &self,
        program: &Program,
        batch: &ColumnBatch,
        config: crate::morsel::MorselConfig,
    ) -> Result<PredicateSelection> {
        if let Some(selection) = crate::vectorized_filter::try_eval_predicate_selection_with_config(
            program, batch, self, config,
        )? {
            return Ok(selection);
        }
        self.eval_program_selection_fallback(program, batch)
    }

    pub fn eval_program_selection_fallback(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<PredicateSelection> {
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
        let mut run = ProgramRun::new(program, self.context.functions(), &inputs);
        run.eval_predicate_selection(batch, &ctx)
    }

    pub fn eval_program_truth(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<Vec<Option<bool>>> {
        self.eval_program_truth_with_config(program, batch, self.context.morsel_config())
    }

    pub fn eval_program_truth_with_config(
        &self,
        program: &Program,
        batch: &ColumnBatch,
        config: crate::morsel::MorselConfig,
    ) -> Result<Vec<Option<bool>>> {
        if let Some(truth) = crate::vectorized_filter::try_eval_truth_with_config(
            program, batch, self, config,
        )? {
            return Ok(truth);
        }
        self.eval_program_truth_fallback(program, batch)
    }

    pub fn eval_program_truth_fallback(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<Vec<Option<bool>>> {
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
        let mut run = ProgramRun::new(program, self.context.functions(), &inputs);
        run.eval_truth(batch, &ctx)
    }

    pub fn eval_program_column(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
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
        let mut run = ProgramRun::new(program, self.context.functions(), &inputs);
        run.eval_column(batch, &ctx)
    }

    pub fn eval_expr_column(
        &self,
        expr: &Expr,
        schema: &Schema,
        batch: &ColumnBatch,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        let program = Program::bind_builtin(expr, schema)?;
        self.eval_program_column(&program, batch)
    }

    pub fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> {
        rtdb_budget::allocation::AllocationScope::new(self.context.memory())
    }

    pub async fn evaluate(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        expression: &Expr,
        schema: &Schema,
        row: &[Value],
    ) -> Result<Value> {
        let program = self.prepare_expression(expression, schema, scope)?;
        self.evaluate_invocation(scope, &program, row).await
    }

    pub fn prepare_expression(
        &self,
        expression: &Expr,
        schema: &Schema,
        _scope: &rtdb_budget::allocation::AllocationScope,
    ) -> Result<Program> {
        self.context.check_cancelled()?;
        Program::bind_builtin(expression, schema)
    }

    pub async fn evaluate_invocation(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: &[Value],
    ) -> Result<Value> {
        self.evaluate_invocation_row(scope, program, ExpressionRow::Values(row))
            .await
    }

    pub async fn evaluate_invocation_row(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: ExpressionRow<'_>,
    ) -> Result<Value> {
        self.with_invocation(scope, program, |run, ctx| run.eval_row(row, ctx))
    }

    /// Whether `program` is true for `row`, as a WHERE and an ON ask it ([`ProgramRun::row_passes`]).
    pub fn passes_invocation_row(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: ExpressionRow<'_>,
    ) -> Result<bool> {
        self.with_invocation(scope, program, |run, ctx| run.row_passes(row, ctx))
    }

    fn with_invocation<T>(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        evaluate: impl FnOnce(&mut ProgramRun<'_>, &LangEvalContext<'_>) -> Result<T>,
    ) -> Result<T> {
        self.context.check_cancelled()?;
        let cancellation = TokenCancellation {
            query: self.context.cancellation(),
            owner: self.context.owner_cancellation(),
        };
        let names = CatalogNamesAdapter {
            catalog: self.context.catalog(),
            scope,
        };
        let ctx = self.lang_eval_context(scope, &cancellation, &names);
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let mut run = ProgramRun::new(program, self.context.functions(), &inputs);
        evaluate(&mut run, &ctx)
    }

    pub async fn evaluate_apply_argument(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: &OuterInput,
    ) -> Result<OverlayValue> {
        self.evaluate_list_capture(scope, program, ExpressionRow::Borrowed(row))
    }

    pub fn evaluate_list_capture(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: ExpressionRow<'_>,
    ) -> Result<OverlayValue> {
        self.with_invocation(scope, program, |run, ctx| run.eval_capture(row, ctx))
    }

    pub async fn append_numeric_list_items(
        &self,
        scope: &rtdb_budget::allocation::AllocationScope,
        program: &Program,
        row: ExpressionRow<'_>,
        builder: &mut rtdb_value::list_value::ListBuilder,
    ) -> Result<()> {
        let value = self.evaluate_invocation_row(scope, program, row).await?;
        match value {
            Value::List(list) | Value::FixedSizeList(list) => {
                for item in list.view().iter() {
                    builder.push(item.into_owned());
                }
                Ok(())
            }
            _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Numeric list constructor requires a list result")),
        }
    }
}

pub struct OuterInput {
    pub batch: Arc<rtdb_columnar::ColumnBatch>,
    pub row: usize,
}

impl RowInput for OuterInput {
    fn value(
        &self,
        index: usize,
        scope: Option<&rtdb_budget::allocation::AllocationScope>,
    ) -> Result<Option<Value>> {
        self.batch
            .columns
            .get(index)
            .map(|column| expression_value(column, self.row, false, scope))
            .transpose()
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

    pub fn schemas(&self) -> impl Iterator<Item = &rtdb_plan::Schema> {
        self.frames().map(|frame| frame.schema.schema())
    }

    pub fn empty(memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(256)?;
        Ok(Arc::new(Self {
            frame: None,
            len: 0,
            _reservation: reservation,
        }))
    }

    pub fn prepend(
        self: &Arc<Self>,
        schema: &Arc<RuntimeSchema>,
        input: OuterInput,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let len = self.len.checked_add(1).ok_or_else(|| {
            invalid(crate::errors::OUTER_SIZE, "Outer row bindings exceed addressable memory")
        })?;
        let reservation = memory.reserve(256)?;
        let frame = OuterFrame {
            schema: Arc::clone(schema),
            input,
            parent: Arc::clone(self),
        };
        Ok(Arc::new(Self {
            frame: Some(frame),
            len,
            _reservation: reservation,
        }))
    }
}

pub struct ExpressionInputs<'a> {
    pub parameters: &'a BoundParameters,
    pub outer: &'a OuterRows,
}

impl ParameterValues for ExpressionInputs<'_> {
    fn parameter_type(&self, index: ParameterIndex) -> Option<rtdb_value::logical::LogicalType> {
        self.parameters.parameter_type(index)
    }

    fn parameter_arrow_cell(&self, index: ParameterIndex) -> Option<(rtdb_columnar::ArrowCell<'_>, &Arc<MemoryReservation>)> {
        self.parameters.parameter_arrow_cell(index)
    }

    fn parameter_value(&self, index: ParameterIndex) -> Result<Value> {
        self.parameters.parameter_value(index)
    }

    fn correlated_value(&self, depth: usize, id: ColumnId) -> Result<Option<Value>> {
        let Some(frame) = self.outer.frames().nth(depth) else {
            return Ok(None);
        };
        let Some(position) = frame.schema.schema().position(id) else {
            return Ok(None);
        };
        RowInput::value(&frame.input, position, None)
    }
}

/// Outer row bindings past addressable memory: a program limit (SQLSTATE 54000), not a malformed query.
pub fn outer_bindings_size() -> Anomaly {
    Anomaly::from_code(crate::errors::EXPRESSION_SIZE, "Outer row bindings exceed addressable memory")
}

pub(crate) fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Query execution was cancelled")
}
