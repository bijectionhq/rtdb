use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_query_columnar::BatchWork;
use rtdb_query_functions::{ProjectionInputs, Session, parameters::{ArrowBinding, BoundParameters, OverlayValue}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, instant_text::Instant, logical::LogicalType, value::Value};
use tokio_util::sync::CancellationToken;

use crate::{RuntimeSchema, invalid};

pub trait ExpressionContext: BatchWork + Send {
    fn current_time(&self) -> Instant;
    fn timezone(&self) -> &str;
    fn catalog(&self) -> Option<&dyn rtdb_expr::PgCatalogLookup>;
    fn snapshot_token(&self) -> Option<&str>;
    fn cancellation(&self) -> &CancellationToken;
    fn owner_cancellation(&self) -> &CancellationToken;
    fn observes_operators(&self) -> bool;

    fn function_session(&self) -> Session<'_> {
        Session::new(self.timezone(), self.current_time())
    }
}

#[derive(Clone)]
pub struct ExpressionExecution {
    pub context: Arc<dyn ExpressionContext>,
    pub parameters: Arc<BoundParameters>,
    pub outer: Arc<OuterRows>,
}

impl ExpressionExecution {
    pub fn projection_inputs(&self) -> ProjectionInputs<'_> {
        ProjectionInputs { parameters: &self.parameters, work: self.context.as_ref(), session: self.context.function_session() }
    }

    pub fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(self.context.memory()) }
    pub fn expression_type(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema) -> Result<rtdb_value::logical::LogicalType> {
        scope.reserve(self.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(outer_bindings_size)?)?;
        let outer_rows = self.outer.expression_rows();
        let inputs = ExpressionInputs { parameters: &self.parameters, outer: &self.outer };
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs),parameter_types: Some(self.parameters.types()),current_time: self.context.current_time(),timezone: self.context.timezone(),outer_rows: &outer_rows,snapshot_token: self.context.snapshot_token(),allocation: Some(scope),catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs),parameter_types: Some(self.parameters.types()),current_time: self.context.current_time(),timezone: self.context.timezone(),outer_rows: &outer_rows,snapshot_token: self.context.snapshot_token(),allocation: Some(scope),catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs), parameter_types: Some(self.parameters.types()), current_time: self.context.current_time(), timezone: self.context.timezone(), outer_rows: &outer_rows, snapshot_token: self.context.snapshot_token(), allocation: Some(scope), catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs), parameter_types: Some(self.parameters.types()), current_time: self.context.current_time(), timezone: self.context.timezone(), outer_rows: &outer_rows, snapshot_token: self.context.snapshot_token(), allocation: Some(scope), catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs), parameter_types: Some(self.parameters.types()), current_time: self.context.current_time(), timezone: self.context.timezone(), outer_rows: &outer_rows, snapshot_token: self.context.snapshot_token(), allocation: Some(scope), catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs), parameter_types: Some(self.parameters.types()), current_time: self.context.current_time(), timezone: self.context.timezone(), outer_rows: &outer_rows, snapshot_token: self.context.snapshot_token(), allocation: Some(scope), catalog: self.context.catalog() };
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
        let context = rtdb_expr::EvalContext { parameters: rtdb_expr::Parameters::Lookup(&inputs), parameter_types: Some(self.parameters.types()), current_time: self.context.current_time(), timezone: self.context.timezone(), outer_rows: &outer_rows, snapshot_token: self.context.snapshot_token(), allocation: Some(scope), catalog: self.context.catalog() };
        self.context.owner_cancellation().run_until_cancelled(self.context.cancellation().run_until_cancelled(
            invocation.append_numeric_list_items(row, &context, builder))).await.flatten().ok_or_else(cancelled)?
    }
}

pub struct OuterInput { pub batch: Arc<rtdb_query_columnar::ColumnBatch>, pub row: usize }

impl rtdb_expr::RowInput for OuterInput {
    fn value(&self, index: usize, scope: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        self.batch.columns.get(index).map(|column| rtdb_query_functions::expression_value(column, self.row, false, scope)).transpose()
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

pub struct ExpressionInputs<'a> { pub parameters: &'a rtdb_query_functions::parameters::BoundParameters, pub outer: &'a OuterRows }

impl rtdb_expr::ParameterLookup for ExpressionInputs<'_> {
    fn width(&self) -> usize { rtdb_expr::ParameterLookup::width(self.parameters) }
    fn value(&self, position: usize) -> Result<Option<&Value>> { self.parameters.get(position) }
    fn known_value(&self, position: usize) -> Option<&Value> { rtdb_expr::ParameterLookup::known_value(self.parameters, position) }
    fn arrow_cell(&self, position: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { rtdb_expr::ParameterLookup::arrow_cell(self.parameters, position) }
    fn arrow_backing(&self, position: usize) -> Option<&Arc<MemoryReservation>> {
        rtdb_expr::ParameterLookup::arrow_backing(self.parameters, position)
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
