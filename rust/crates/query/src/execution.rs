use std::sync::OnceLock;
use rtdb_budget::memory::MemoryBudget;

use std::sync::Arc;
use rtdb_query_operators::RuntimeSchema;
use rtdb_value::{error::Result, logical::LogicalType, value::Value};
use crate::{QueryContext, invalid};
use rtdb_query_operators::expression_execution::{ExpressionExecution, OuterInput, OuterRows};
use rtdb_eval::parameters::{ArrowBinding, OverlayValue, ParameterTypes};
#[derive(Clone)]
pub(crate) struct Execution {
    pub context: Arc<QueryContext>,
    pub parameters: Arc<rtdb_eval::parameters::BoundParameters>,
    pub outer: Arc<OuterRows>,
    pub bindings: Option<Arc<rtdb_query_operators::materialized::BindingScope>>,
    pub analysis: Option<Arc<crate::analysis::AnalysisNode>>,
}

impl Execution {
    pub(crate) fn scan_observation(&self) -> Arc<dyn rtdb_query_scan::ScanObservation> {
        match &self.analysis {
            Some(node) => Arc::clone(node) as Arc<dyn rtdb_query_scan::ScanObservation>,
            None => rtdb_query_scan::discarding_scan_observation(),
        }
    }

    pub(crate) fn operator_observation(&self) -> Arc<dyn rtdb_query_operators::trace::OperatorObservation> {
        match &self.analysis {
            Some(node) => Arc::clone(node) as Arc<dyn rtdb_query_operators::trace::OperatorObservation>,
            None => rtdb_query_operators::trace::discarding_operator_observation(),
        }
    }
}

pub(crate) struct ApplyArguments {
    schema: Arc<RuntimeSchema>,
    arguments: Vec<(usize, rtdb_plan::Expr)>,
    types: OnceLock<Arc<ParameterTypes>>,
}

impl ApplyArguments {
    pub(crate) fn new(schema: Arc<RuntimeSchema>, arguments: Vec<(usize, rtdb_plan::Expr)>) -> Self {
        Self { schema, arguments, types: OnceLock::new() }
    }

    pub(crate) async fn bind(&self, execution: &Execution, batch: Arc<rtdb_columnar::ColumnBatch>, row: usize) -> Result<Execution> {
        let outer_input = OuterInput { batch, row };
        let schema = self.schema.schema();
        let memory = &execution.context.memory;
        let scope = execution.scope()?;
        let size_error = || invalid(crate::errors::PARAMETER_COUNT, "Apply parameters exceed addressable memory");
        let parent_types = execution.parameters.types();
        let width = if self.types.get().is_none() {
            Some(self.arguments.iter().try_fold(parent_types.len(), |count, (index, _)| {
                index.checked_add(1).map(|next| count.max(next))
                    .ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "Apply parameter index overflow"))
            })?)
        } else {
            None
        };
        let slots = self.arguments.len().checked_mul(std::mem::size_of::<(usize, OverlayValue)>()).ok_or_else(size_error)?;
        let draft = if let Some(width) = width {
            let inline = width.checked_mul(std::mem::size_of::<LogicalType>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let bound = parent_types.iter().try_fold(inline, |bytes, ty| {
                bytes.checked_add(ty.retained_bytes()?).ok_or_else(size_error)
            })?;
            let types_scope = scope.scratch();
            types_scope.reserve(bound)?;
            Some((width, types_scope))
        } else {
            None
        };
        scope.reserve(slots)?;
        let mut draft = draft.map(|(width, types_scope)| {
            let mut types = Vec::with_capacity(width);
            types.extend_from_slice(parent_types);
            types.resize(width, LogicalType::Null);
            (types, types_scope)
        });
        let mut parameters = Vec::with_capacity(self.arguments.len());
        for (index, expression) in &self.arguments {
            // A later type error must wait until the first reached row has evaluated its earlier arguments.
            if let Some((types, types_scope)) = &mut draft {
                let typed = execution.prepare_expression(expression, schema, types_scope)?;
                let result_type = typed.result_type();
                // The vector slots are already funded. Reserve the cloned type's owned layout before copying it.
                types_scope.reserve(result_type.retained_bytes()? - std::mem::size_of::<LogicalType>())?;
                *types.get_mut(*index).ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "An Apply parameter lies past its layout"))? = result_type.clone();
            }
            if let rtdb_plan::Expr::Column { id, .. } = expression
                && let Some(position) = schema.position(*id)
                && let Some(binding) = ArrowBinding::new(Arc::clone(&outer_input.batch), position, row, Arc::clone(memory))
            {
                parameters.push((*index, OverlayValue::Arrow(binding)));
                continue;
            }
            let invocation = execution.prepare_expression(expression, schema, &scope)?;
            let value = execution.expressions().evaluate_apply_argument(&scope, &invocation, &outer_input).await?;
            parameters.push((*index, value));
        }
        let outer = execution.outer.prepend(&self.schema, outer_input, memory)?;
        let prepared = draft.map(|(types, scope)| ParameterTypes::from_scope(types, scope)).transpose()?;
        let types = self.types.get().or(prepared.as_ref())
            .ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "Apply parameters have no layout"))?;
        let parameters = Arc::new(execution.parameters.overlay_sources(parameters, Arc::clone(types), memory)?);
        if let Some(types) = prepared {
            self.types.get_or_init(|| types);
        }
        Ok(Execution {
            context: Arc::clone(&execution.context),
            parameters,
            outer,
            bindings: execution.bindings.clone(),
            analysis: execution.analysis.clone(),
        })
    }
}

impl Execution {
    pub fn in_operator(mut self) -> Self {
        if self.context.operator_root.is_none() && (self.analysis.is_some() || self.context.tracing.parent.is_some()) {
            self.context = self.context.operator_scope();
        }
        self
    }

    pub fn child(&self, index: usize) -> Self {
        let mut execution = self.clone();
        if let Some(root) = &self.context.operator_root { execution.context = Arc::clone(root); }
        execution.analysis = self.analysis.as_ref().and_then(|node| node.child(index));
        execution
    }
    pub fn expressions(&self) -> ExpressionExecution {
        ExpressionExecution { context: self.context.clone(), parameters: Arc::clone(&self.parameters), outer: Arc::clone(&self.outer) }
    }
    pub fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(&self.context.memory) }
    pub async fn evaluate(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, row: &[Value]) -> Result<Value> {
        self.expressions().evaluate(scope, expression, schema, row).await
    }
    pub fn prepare_expression(&self, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, scope: &rtdb_budget::allocation::AllocationScope) -> Result<rtdb_eval::Program> {
        self.expressions().prepare_expression(expression, schema, scope)
    }
    pub async fn open_list(&self, expression: rtdb_plan::Expr, page_rows: Option<std::num::NonZeroUsize>) -> Result<rtdb_query_operators::list::ListCursor<QueryContext>> {
        let scope = self.scope()?;
        let schema = rtdb_plan::Schema::default();
        let page_rows = page_rows.map_or(self.context.options.list_batch_rows, std::num::NonZeroUsize::get);
        if let rtdb_plan::Expr::Call { dispatch, args, .. } = &expression
            && dispatch.scalar_id() == rtdb_plan::ScalarId::GenerateSeries
        {
            scope.reserve(rtdb_budget::allocation::checked_mul(args.len(), std::mem::size_of::<Value>())?)?;
            let mut values = Vec::with_capacity(args.len());
            for argument in args {
                values.push(self.evaluate(&scope, argument, &schema, &[]).await?);
            }
            let retained = scope.scratch();
            let series = rtdb_lang::series::prepare(&values, &retained)?;
            return Ok(rtdb_query_operators::list::ListCursor::from_series(
                series, retained.into_reservation()?, page_rows, Arc::clone(&self.context),
            ));
        }
        use rtdb_query_operators::list::ListCursor;
        if let rtdb_plan::Expr::List(cells) = expression {
            let execution = self.expressions();
            let memory = &self.context.memory;
            let initial = rtdb_budget::allocation::checked_mul(cells.len(), std::mem::size_of::<rtdb_eval::Program>())?;
            let bound = cells.iter().try_fold(initial, |bytes, cell| {
                rtdb_budget::allocation::checked_add(bytes, rtdb_plan::expression_allocation_bound(cell)?)
            })?;
            let mut reservation = memory.reserve(bound)?;
            let programs = cells.iter().map(|cell| execution.prepare_expression(cell, &schema, &scope))
                .collect::<Result<Vec<_>>>()?;
            let retained = programs.iter().try_fold(0, |bytes, program| {
                rtdb_budget::allocation::checked_add(bytes, program.retained_bytes()?)
            })?;
            let lease = crate::owned_charge(&mut reservation)?;
            if retained <= bound {
                lease.shrink_to(retained)?;
            } else {
                lease.grow_to(retained)?;
            }
            return Ok(ListCursor::from_expressions(programs, execution, Some(reservation), page_rows, Arc::clone(&self.context)));
        }
        use rtdb_value::logical::ListKind;
        let logical = expression.data_type();
        if logical != LogicalType::Nothing && logical.legs().into_iter().all(|leg| !matches!(leg.unencoded(),
            LogicalType::List { kind: ListKind::List | ListKind::Set | ListKind::FixedSizeList(_), .. }))
        {
            return Ok(ListCursor::from_values(Vec::new(), None, page_rows, Arc::clone(&self.context)));
        }
        let program = self.prepare_expression(&expression, &schema, &scope)?;
        use rtdb_eval::{ExpressionRow, parameters::OverlayValue};
        let values = match self.expressions().evaluate_list_capture(&scope, &program, ExpressionRow::Values(&[]))? {
            OverlayValue::Arrow(binding) => {
                if let Some((cell, backing)) = binding.list_cell()
                    && let Some((field, array, rows)) = cell.sequence_range()
                {
                    let metadata = field.size().checked_add(512).ok_or_else(rtdb_columnar::size_error)?;
                    let backing = self.context.memory.reserve_with_backing(metadata, [Arc::clone(backing)].into_iter())?;
                    return Ok(ListCursor::from_packed(array.slice(rows.start, rows.len()), Arc::new(field.clone()), backing, page_rows, Arc::clone(&self.context)));
                }
                Vec::new()
            }
            OverlayValue::Scalar(Value::List(items) | Value::FixedSizeList(items)) => {
                if let Some((field, array)) = items.packed_column() {
                    let backing = self.context.memory.reserve(items.retained_payload_bytes()?)?;
                    return Ok(ListCursor::from_packed(array, field, backing, page_rows, Arc::clone(&self.context)));
                }
                items.into_values()
            }
            OverlayValue::Scalar(Value::Set(items)) => items,
            OverlayValue::Scalar(_) => Vec::new(),
        };
        Ok(ListCursor::from_values(values, scope.into_reservation()?, page_rows, Arc::clone(&self.context)))
    }
}

impl rtdb_columnar::BatchWork for Execution {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.context.check_cancelled() }
}


#[cfg(test)]
mod apply_argument_tests {
    use super::*;
    use std::collections::BTreeMap;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;
    use crate::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};
    use rtdb_query_operators::expression_execution::ExpressionInputs;
    use tokio_util::sync::CancellationToken;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
    use rtdb_value::logical::ScalarType;

    fn execution() -> Execution {
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(0), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new()).unwrap();
        let parameters = rtdb_eval::parameters::BoundParameters::infer(vec![Value::I64(7), Value::I64(8)], &memory).unwrap();
        Execution {
            context,
            parameters: Arc::new(parameters),
            outer: OuterRows::empty(&memory).unwrap(),
            bindings: None,
            analysis: None,
        }
    }

    fn input(id: u32, values: Vec<i64>, memory: &Arc<MemoryBudget>) -> (Arc<RuntimeSchema>, Arc<rtdb_columnar::ColumnBatch>) {
        let name = format!("c{id}");
        let field = Field {
            id: ColumnId(id), name: name.clone(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![field]).unwrap();
        let record = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(name, DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(values))],
        ).unwrap();
        let batch = rtdb_columnar::FundedBatch::admit_raw(record, memory).unwrap();
        (
            RuntimeSchema::fixed(&schema, memory).unwrap(),
            Arc::new(rtdb_columnar::ColumnBatch::from_funded(batch, memory).unwrap()),
        )
    }

    #[tokio::test]
    async fn apply_rows_share_types_across_pages_and_keep_sparse_overlays_lazy() {
        let execution = execution();
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let (schema, first_page) = input(0, vec![11], memory);
        let (_, second_page) = input(0, vec![20, 22], memory);
        let first_page_owner = Arc::downgrade(&first_page);
        let column = schema.schema().fields()[0].expression();
        let i64_type = LogicalType::Scalar(ScalarType::I64);
        let arguments = ApplyArguments::new(schema, vec![
            (0, Expr::Literal(Value::I64(9))),
            (3, Expr::Literal(Value::Bool(false))),
            (3, column),
            (4, Expr::Parameter { index: 0, data_type: i64_type.clone() }),
        ]);

        let first = arguments.bind(&execution, first_page, 0).await.unwrap();
        let second = arguments.bind(&execution, second_page, 1).await.unwrap();
        assert!(std::ptr::eq(first.parameters.types(), second.parameters.types()));
        assert_eq!(second.parameters.types(), [i64_type.clone(), i64_type.clone(), LogicalType::Null, i64_type.clone(), i64_type]);
        assert_eq!(second.parameters.get(0).unwrap(), Some(&Value::I64(9)));
        assert_eq!(second.parameters.get(1).unwrap(), Some(&Value::I64(8)));
        assert_eq!(second.parameters.known_value(2), Some(&Value::Null));
        assert_eq!(second.parameters.get(4).unwrap(), Some(&Value::I64(7)));
        assert_eq!(second.parameters.get(5).unwrap(), None);
        assert_eq!(first.parameters.arrow_cell(3).unwrap().row, 0);
        assert_eq!(second.parameters.arrow_cell(3).unwrap().row, 1);
        assert!(first.parameters.known_value(3).is_none());
        assert!(second.parameters.known_value(3).is_none());
        assert_eq!(first.parameters.get(3).unwrap(), Some(&Value::I64(11)));
        drop(first);
        assert!(first_page_owner.upgrade().is_none());
        assert_eq!(second.parameters.get(3).unwrap(), Some(&Value::I64(22)));
        drop((arguments, second));
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn apply_reports_earlier_row_error_before_later_argument_type_error() {
        let execution = execution();
        let (schema, page) = input(0, vec![0, 2], &execution.context.memory);
        let column = schema.schema().fields()[0].expression();
        let missing = Expr::column(ColumnId(99), LogicalType::Scalar(ScalarType::I64));
        let divide = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(8)), column);
        let arguments = ApplyArguments::new(schema, vec![(0, divide), (1, missing)]);

        let error = arguments.bind(&execution, Arc::clone(&page), 0).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.lang/division-by-zero");
        assert!(arguments.types.get().is_none());
        let error = arguments.bind(&execution, page, 1).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.eval/missing-column");
        assert!(arguments.types.get().is_none());
    }

    #[tokio::test]
    async fn nested_apply_retains_outer_schema_and_source_in_depth_order() {
        let execution = execution();
        let memory = &execution.context.memory;
        let (parent_schema, parent_page) = input(10, vec![1, 2], memory);
        let (child_schema, child_page) = input(20, vec![3], memory);
        let parent_page_owner = Arc::downgrade(&parent_page);
        let parent_schema_owner = Arc::downgrade(&parent_schema);
        let parent_arguments = ApplyArguments::new(parent_schema, vec![]);
        let child_arguments = ApplyArguments::new(child_schema, vec![]);
        let parent = parent_arguments.bind(&execution, parent_page, 1).await.unwrap();
        let child = child_arguments.bind(&parent, child_page, 0).await.unwrap();

        drop((parent_arguments, parent));
        let schema = parent_schema_owner.upgrade().unwrap();
        assert!(std::ptr::eq(child.outer.schemas().nth(1).unwrap(), schema.schema()));
        assert_eq!(child.outer.schemas().next().unwrap().fields()[0].id, ColumnId(20));
        assert!(parent_page_owner.upgrade().is_some());
        use rtdb_eval::ParameterValues as _;
        let inputs = ExpressionInputs { parameters: &child.parameters, outer: &child.outer };
        assert_eq!(inputs.correlated_value(0, ColumnId(20)).unwrap(), Some(Value::I64(3)));
        assert_eq!(inputs.correlated_value(1, ColumnId(10)).unwrap(), Some(Value::I64(2)));
        assert_eq!(inputs.correlated_value(2, ColumnId(10)).unwrap(), None);
        drop((child, schema));
        assert!(parent_page_owner.upgrade().is_none());
        assert!(parent_schema_owner.upgrade().is_none());
    }
}
