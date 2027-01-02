use super::*;
use super::fixtures::{EmittedRelation, TestExecution, TestOptions};
use super::super::{ScalarAccumulator, ScalarState, SumFactory};
use rtdb_storage_encoding::exact_sum::Total;
use super::super::grouped::variance_inputs;
use super::super::reduction::NumericCell;
use std::{collections::{BTreeMap, VecDeque}, sync::atomic::{AtomicUsize, Ordering}};
use arrow_array::{Array, cast::AsArray, types::{Int16Type, TimestampMicrosecondType}};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Relation, RelationNode, SortExpr};
use {rtdb_value::error::Anomaly, rtdb_storage_encoding::logical::TimeUnit};

fn finish_scalar_results(
    states: &[ScalarAccumulator],
    function: &AggregateFunction,
    output: &Field,
    execution: &TestExecution,
) -> Result<(Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let aggregate = AggregateExpr {
        field: output.clone(),
        function: function.clone(),
        argument: None,
        distinct: false,
        filter: None,
        order_by: vec![],
    };
    let scope = execution.scope()?;
    let values = states
        .iter()
        .map(|state| state.finish(&aggregate, &output.data_type, &scope))
        .collect::<Result<Vec<_>>>()?;
    rtdb_columnar::pack_evaluated_column(&values, &execution.context.memory)
}

struct Input { pages: VecDeque<Vec<Vec<Value>>>,fail_after: Option<usize>,polls: Arc<AtomicUsize>,memory: Arc<MemoryBudget>, width: usize }
#[async_trait]
impl BatchCursor for Input {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let poll = self.polls.fetch_add(1,Ordering::SeqCst);
        if self.fail_after == Some(poll) { return Err(Anomaly::from_code(rtdb_value::error::Code::new("test/later-page", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Later input page failed")); }
        let Some(rows) = self.pages.pop_front() else { return Ok(None); };
        if rows.is_empty() { return ColumnBatch::empty_with_width(self.width, &self.memory).map(Some); }
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}
fn execution(batch_rows: usize) -> TestExecution {
    execution_with_options(TestOptions { batch_rows,..Default::default() })
}
fn execution_with_options(options: TestOptions) -> TestExecution {
    execution_with_budget(options, 1 << 27)
}
fn execution_with_budget(options: TestOptions, bytes: usize) -> TestExecution {
    TestExecution::new(options, bytes)
}
fn field(id: u32,ty: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type: ty } }
fn schema() -> Schema { Schema::new(vec![field(0,LogicalType::Scalar(ScalarType::I64)),field(1,LogicalType::Scalar(ScalarType::I64))]).unwrap() }
fn count(id: u32,filter: Option<Expr>) -> AggregateExpr {
    AggregateExpr { field: field(id,LogicalType::Scalar(ScalarType::I64)),function: AggregateFunction::CountStar,argument: None,distinct: false,filter,order_by: vec![] }
}
fn divide_filter() -> Expr {
    Expr::binary(BinaryOp::Eq,Expr::binary(BinaryOp::Divide,Expr::Literal(Value::I64(1)),Expr::Literal(Value::I64(0))),Expr::Literal(Value::I64(1)))
}
fn bad_regex(source: Expr) -> Expr {
    let source = Expr::cast(source, rtdb_plan::CastTarget::Logical(LogicalType::Scalar(ScalarType::Utf8))).unwrap();
    let pattern = Expr::binary(BinaryOp::Concat, Expr::Literal(Value::Utf8("[".into())), source.clone());
    Expr::binary(BinaryOp::Eq, Expr::call(rtdb_plan::ScalarId::RegexpReplace, vec![
        source, pattern, Expr::Literal(Value::Utf8("x".into())),
    ]).unwrap(), Expr::Literal(Value::Utf8("x".into())))
}
fn cursor(execution: &TestExecution,schema: Schema,pages: Vec<Vec<Vec<Value>>>,groups: Vec<NamedExpr>,aggregates: Vec<AggregateExpr>,fail_after: Option<usize>) -> (AggregateCursor<TestExecution>,Arc<AtomicUsize>) {
    let input = Arc::new(Relation::new(schema.clone(),RelationNode::Values { rows: vec![] }).unwrap());
    let output = Schema::new(groups.iter().map(|group|group.field.clone()).chain(aggregates.iter().map(|aggregate|aggregate.field.clone())).collect()).unwrap();
    let relation = Relation::new(output,RelationNode::Aggregate { input,groups: groups.clone(),aggregates: aggregates.clone() }).unwrap();
    let runtime = EmittedRelation::derive(Arc::new(relation),execution.expressions.parameters.types(),&execution.context.memory).unwrap();
    let polls = Arc::new(AtomicUsize::new(0));
    let input = Box::new(Input { pages: pages.into(),fail_after,polls: Arc::clone(&polls),memory: Arc::clone(&execution.context.memory), width: schema.len() });
    (AggregateCursor::from_batches(BatchInput::native(input),schema,groups,aggregates,runtime,execution.clone()).unwrap(),polls)
}
fn batch_row(batch: &ColumnBatch, row: usize) -> Vec<Value> {
    batch.columns.iter().map(|column| column.value(row).unwrap()).collect()
}
fn row(group: i64,value: i64) -> Vec<Value> { vec![Value::I64(group),Value::I64(value)] }

struct Batches(Option<ColumnBatch>);
#[async_trait]
impl BatchCursor for Batches {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.take()) }
}

struct Pages(VecDeque<ColumnBatch>);
#[async_trait]
impl BatchCursor for Pages {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.pop_front()) }
}

#[tokio::test]
async fn empty_arrow_groups_validate_aggregate_order_types() {
    let execution = execution(8);
    let mut fields = schema().fields().to_vec();
    let document = field(2, LogicalType::Struct(Default::default()));
    fields.push(document.clone());
    let schema = Schema::new(fields).unwrap();
    let group = NamedExpr { field: field(3, LogicalType::Scalar(ScalarType::I64)), expr: schema.fields()[0].expression() };
    let argument = schema.fields()[1].expression();
    let aggregate = AggregateExpr {
        field: field(4, LogicalType::list(argument.data_type())), function: AggregateFunction::ArrayAgg,
        argument: Some(argument), distinct: false, filter: None,
        order_by: vec![SortExpr { expr: document.expression(), descending: false, nulls_first: false }],
    };
    let child = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let output = Schema::new(vec![group.field.clone(), aggregate.field.clone()]).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input: child, groups: vec![group.clone()], aggregates: vec![aggregate.clone()],
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(None))), schema, vec![group], vec![aggregate], runtime, execution).unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/function-type-mismatch");
}

#[tokio::test]
async fn grouping_wide_arrow_lists_reuses_the_input_reservation() {
    use arrow_array::RecordBatch;
    use rtdb_columnar::{FundedBatch, copy_array, to_field};
    let execution = execution(64);
    let memory = &execution.context.memory;
    let key = Value::list(vec![Value::Utf8("x".repeat(1 << 14))]);
    let ty = key.logical_type();
    let input_field = field(0, ty.clone());
    let schema = Schema::new(vec![input_field.clone()]).unwrap();
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let group = NamedExpr { field: field(1, ty.clone()), expr: input_field.expression() };
    let aggregate = count(2, None);
    let output = Schema::new(vec![group.field.clone(), aggregate.field.clone()]).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input, groups: vec![group.clone()], aggregates: vec![aggregate.clone()],
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let keys = copy_array(&ty, &vec![key.clone(); 64]).unwrap();
    let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![to_field(&input_field.name, &ty).unwrap()]));
    let batch = RecordBatch::try_new(arrow_schema, vec![keys]).unwrap();
    let batch = ColumnBatch::from_funded(FundedBatch::admit_raw(batch, memory).unwrap(), memory).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))), schema,
        vec![group], vec![aggregate], runtime, execution.clone()).unwrap();
    let _pressure = memory.reserve(memory.limit_bytes() - memory.used_bytes() - (1 << 19)).unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(result.len, 1);
    assert_eq!(result.columns[0].value(0).unwrap(), key);
    assert_eq!(result.columns[1].value(0).unwrap(), Value::I64(64));
}

#[tokio::test]
async fn grouping_materialized_keys_only_packs_representatives() {
    let execution = execution(64);
    let memory = &execution.context.memory;
    let key_type = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![field(0, LogicalType::Scalar(ScalarType::I64)), field(1, key_type.clone())]).unwrap();
    let group = NamedExpr { field: field(2, key_type), expr: schema.fields()[1].expression() };
    let aggregate = count(3, None);
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let output = Schema::new(vec![group.field.clone(), aggregate.field.clone()]).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input, groups: vec![group.clone()], aggregates: vec![aggregate.clone()],
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let key = Value::Utf8("x".repeat(1 << 14));
    let mut keys = vec![key.clone(); 64];
    keys[0] = Value::Null;
    keys[63] = Value::Null;
    let (c0, l0) = rtdb_columnar::pack_evaluated_column(&(0..64).map(Value::I64).collect::<Vec<_>>(), memory).unwrap();
    let (c1, l1) = rtdb_columnar::pack_evaluated_column(&keys, memory).unwrap();
    let mut batch = ColumnBatch::settled(vec![c0], 64, l0).unwrap();
    batch.append_column(c1, l1, memory).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))), schema,
        vec![group], vec![aggregate], runtime, execution.clone()).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - (1 << 19)).unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(result.len, 2);
    assert_eq!(batch_row(&result, 0), [Value::Null, Value::I64(2)]);
    assert_eq!(batch_row(&result, 1), [key, Value::I64(62)]);
    drop((pressure, cursor));
    assert!(memory.used_bytes() < 1 << 19);
}

#[tokio::test]
async fn global_reductions_emit_arrow_vectors_for_nullable_and_empty_inputs() {
    use arrow_array::{Float64Array, RecordBatch};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};

    let execution = execution(1);
    let memory = &execution.context.memory;
    let float = LogicalType::Scalar(ScalarType::F64).maybe();
    let schema = Schema::new(vec![field(0, float.clone())]).unwrap();
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let argument = schema.fields()[0].expression();
    let aggregates = vec![count(1, None),
        AggregateExpr { function: AggregateFunction::Count, argument: Some(argument.clone()), ..count(2, None) },
        AggregateExpr { field: field(3, float.clone()), function: AggregateFunction::Sum, argument: Some(argument.clone()), ..count(3, None) },
        AggregateExpr { field: field(4, float), function: AggregateFunction::Average, argument: Some(argument), ..count(4, None) },
    ];
    let output = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate { input, groups: vec![], aggregates: aggregates.clone() }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    assert!(AggregateCursor::<TestExecution>::positions(&schema, &[], &aggregates).is_some());
    for (values, expected) in [
        (vec![Some(2.0), None, Some(3.0)], [Value::I64(3), Value::I64(2), Value::F64(5.0), Value::F64(2.5)]),
        (vec![], [Value::I64(0), Value::I64(0), Value::Null, Value::Null]),
    ] {
        let physical = Arc::new(ArrowSchema::new(vec![ArrowField::new("c0", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(physical, vec![Arc::new(Float64Array::from(values))]).unwrap();
        let batch = ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(batch, memory).unwrap(), memory).unwrap();
        let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))), schema.clone(), vec![],
            aggregates.clone(), runtime.clone(), execution.clone()).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(result.len, 1);
        for (column, value) in result.columns.iter().zip(expected) {
            assert!(matches!(column, Column::Arrow { .. }));
            assert_eq!(column.value(0).unwrap(), value);
        }
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn selected_global_reductions_fit_without_materializing_row_masks() {
    use arrow_array::{Float64Array, NullArray};
    use rtdb_columnar::SelectedColumn;

    let execution = execution(1024);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let len = 32_768;
    let float = LogicalType::Scalar(ScalarType::F64).maybe();
    let null_field = Arc::new(rtdb_columnar::to_field("c0", &LogicalType::Null).unwrap());
    let float_field = Arc::new(rtdb_columnar::to_field("c0", &float).unwrap());
    let schema = Schema::new(vec![field(0, float.clone())]).unwrap();
    let argument = schema.fields()[0].expression();
    let aggregates = vec![
        count(1, None),
        AggregateExpr { function: AggregateFunction::Count, argument: Some(argument.clone()), ..count(2, None) },
        AggregateExpr { field: field(3, float.clone()), function: AggregateFunction::Sum, argument: Some(argument.clone()), ..count(3, None) },
        AggregateExpr { field: field(4, float.clone()), function: AggregateFunction::Average, argument: Some(argument), ..count(4, None) },
    ];
    let output = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input: Arc::new(Relation::empty(schema.clone())), groups: vec![], aggregates: aggregates.clone(),
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();

    let selected = SelectedColumn::new(vec![
        Some((Arc::new(Float64Array::from(vec![Some(-0.0), None])), float_field, Some(float), None)),
        Some((Arc::new(NullArray::new(1)), null_field, Some(LogicalType::Null), None)),
        None,
    ], Arc::new([(0, 0), (0, 1), (1, 0), (2, 0)].into_iter().cycle().take(len).collect()));
    let input = ColumnBatch::settled(vec![Column::Selected(selected)], len, memory.reserve(0).unwrap()).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(input)))),
        schema, vec![], aggregates, runtime, execution.clone()).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - 16 * 1024).unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(result.columns[0].value(0).unwrap(), Value::I64(len as i64));
    assert_eq!(result.columns[1].value(0).unwrap(), Value::I64(len as i64 / 4));
    for column in &result.columns[2..] {
        let Value::F64(value) = column.value(0).unwrap() else { panic!("Expected a double result"); };
        assert_eq!(value.to_bits(), 0.0_f64.to_bits());
    }
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((result, cursor, pressure));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn grouped_floating_reductions_keep_input_order_across_selected_and_value_pages() {
    use arrow_array::{Float64Array, Int64Array};
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let integer = LogicalType::Scalar(ScalarType::I64);
    let float = LogicalType::Scalar(ScalarType::F64).maybe();
    let schema = Schema::new(vec![field(0, integer.clone()), field(1, float.clone())]).unwrap();
    let group = NamedExpr { field: field(2, integer.clone()), expr: schema.fields()[0].expression() };
    let argument = schema.fields()[1].expression();
    let aggregates = vec![
        count(3, None),
        AggregateExpr { function: AggregateFunction::Count, argument: Some(argument.clone()), ..count(4, None) },
        AggregateExpr { field: field(5, float.clone()), function: AggregateFunction::Sum, argument: Some(argument.clone()), ..count(5, None) },
        AggregateExpr { field: field(6, float.clone()), function: AggregateFunction::Average, argument: Some(argument), ..count(6, None) },
    ];
    let output = Schema::new(std::iter::once(group.field.clone()).chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect()).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input: Arc::new(Relation::empty(schema.clone())), groups: vec![group.clone()], aggregates: aggregates.clone(),
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let selected = SelectedColumn::new(vec![
        Some((Arc::new(Float64Array::from(vec![Some(1e16), Some(1.0), Some(-1e16), None])),
            Arc::new(rtdb_columnar::to_field("c1", &float).unwrap()), Some(float), None)),
        None,
    ], Arc::new(vec![(0, 0), (0, 3), (0, 2), (1, 0), (0, 1)]));
    let first = ColumnBatch::settled(vec![
        Column::Arrow { array: Arc::new(Int64Array::from(vec![9, 1, 9, 7, 9])),
            field: Arc::new(rtdb_columnar::to_field("c0", &integer).unwrap()), logical: Some(integer) },
        Column::Selected(selected),
    ], 5, memory.reserve(0).unwrap()).unwrap();
    let second = ColumnBatch::from_rows(&[
        vec![Value::I64(9), Value::F64(2.0)],
        vec![Value::I64(1), Value::F64(8.0)],
        vec![Value::I64(7), Value::Null],
    ], memory).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Pages([first, second].into()))),
        schema, vec![group], aggregates, runtime, execution.clone()).unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(result.len, 3);
    assert_eq!(batch_row(&result, 0), vec![Value::I64(9), Value::I64(4), Value::I64(4), Value::F64(3.0), Value::F64(0.75)]);
    assert_eq!(batch_row(&result, 1), vec![Value::I64(1), Value::I64(2), Value::I64(1), Value::F64(8.0), Value::F64(8.0)]);
    assert_eq!(batch_row(&result, 2), vec![Value::I64(7), Value::I64(2), Value::I64(0), Value::Null, Value::Null]);
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn selected_decimal_and_text_reductions_keep_exact_values_and_nulls() {
    use arrow_array::StringArray;
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 2, scale: 1, bit_width: 128 }).maybe();
    let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![field(0, decimal.clone()), field(1, text.clone())]).unwrap();
    let aggregate = |id, function, position: usize, output| AggregateExpr {
        field: field(id, output), function, argument: Some(schema.fields()[position].expression()),
        distinct: false, filter: None, order_by: vec![],
    };
    let aggregates = vec![
        aggregate(2, AggregateFunction::Sum, 0, decimal.clone()),
        aggregate(3, AggregateFunction::Average, 0, LogicalType::Scalar(ScalarType::F64).maybe()),
        aggregate(4, AggregateFunction::Min, 1, text.clone()),
        aggregate(5, AggregateFunction::Max, 1, text.clone()),
    ];
    let output = Schema::new(aggregates.iter().map(|agg| agg.field.clone()).collect()).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input: Arc::new(Relation::empty(schema.clone())), groups: vec![], aggregates: aggregates.clone(),
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let number = |coefficient| Value::Decimal(decimal128_value(coefficient, 2, 1).unwrap());
    let decimals = rtdb_columnar::copy_array(&decimal, &[number(15), number(25), Value::Null]).unwrap();
    let strings = Arc::new(StringArray::from(vec![Some("é"), Some("b"), None]));
    let picks = Arc::new(vec![(1, 0), (0, 1), (0, 2), (0, 0)]);
    let selected = |array: arrow_array::ArrayRef, name: &str, ty: LogicalType| {
        let field = Arc::new(rtdb_columnar::to_field(name, &ty).unwrap());
        Column::Selected(SelectedColumn::new(vec![Some((array, field, Some(ty), None)), None], Arc::clone(&picks)))
    };
    let input = ColumnBatch::settled(vec![selected(decimals, "c0", decimal), selected(strings, "c1", text)],
        picks.len(), memory.reserve(4096).unwrap()).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(input)))),
        schema, vec![], aggregates, runtime, execution.clone()).unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(batch_row(&result, 0),
        vec![number(40), Value::F64(2.0), Value::Utf8("b".into()), Value::Utf8("é".into())]);
}

#[tokio::test]
async fn global_counts_fit_without_a_group_ordinal_for_each_row() {
    for filtered in [false, true] {
        let execution = execution(1024);
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let len = 32_768;
        let logical = LogicalType::Scalar(ScalarType::Bool);
        let schema = Schema::new(vec![field(0, logical.clone())]).unwrap();
        let filter = filtered.then(|| Expr::binary(
            BinaryOp::Eq, schema.fields()[0].expression(), Expr::Literal(Value::Bool(true)),
        ));
        let aggregate = count(1, filter);
        let output = Schema::new(vec![aggregate.field.clone()]).unwrap();
        let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())), groups: vec![], aggregates: vec![aggregate.clone()],
        }).unwrap());
        let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
        let array = Arc::new(arrow_array::BooleanArray::from((0..len).map(|row| row % 2 == 0).collect::<Vec<_>>()));
        let field = Arc::new(rtdb_columnar::to_field("c0", &logical).unwrap());
        let input = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }],
            len, memory.reserve(0).unwrap()).unwrap();
        let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(input)))),
            schema, vec![], vec![aggregate], runtime, execution.clone()).unwrap();
        let pressure = memory.reserve(memory.available_bytes() - 128 * 1024).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        let expected = if filtered { len / 2 } else { len };
        assert_eq!(result.columns[0].value(0).unwrap(), Value::I64(expected as i64));
        drop((result, cursor, pressure));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn grouped_count_excludes_null_runs_with_or_without_a_filter() {
    use arrow_array::{Float64Array, Int16Array, Int64Array, RecordBatch, RunArray, types::Int16Type};
    use arrow_schema::Schema as ArrowSchema;
    use rtdb_storage_encoding::logical::RunEndWidth;

    let execution = execution(1);
    let memory = &execution.context.memory;
    let key = LogicalType::Scalar(ScalarType::F64);
    let runs = LogicalType::RunEndEncoded {
        width: RunEndWidth::I16,
        value: Box::new(LogicalType::Scalar(ScalarType::I64).maybe()),
    };
    let schema = Schema::new(vec![field(0, key.clone()), field(1, runs.clone())]).unwrap();
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let groups = vec![NamedExpr { field: field(2, key.clone()), expr: schema.fields()[0].expression() }];
    for filter in [None, Some(Expr::Literal(Value::Bool(true)))] {
        let aggregates = vec![AggregateExpr {
            function: AggregateFunction::Count,
            argument: Some(schema.fields()[1].expression()),
            ..count(3, filter)
        }];
        let output = Schema::new(vec![groups[0].field.clone(), aggregates[0].field.clone()]).unwrap();
        let relation = Arc::new(Relation::new(output, RelationNode::Aggregate { input: Arc::clone(&input), groups: groups.clone(), aggregates: aggregates.clone() }).unwrap());
        let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
        let physical = Arc::new(ArrowSchema::new(vec![
            rtdb_columnar::to_field("c0", &key).unwrap(),
            rtdb_columnar::to_field("c1", &runs).unwrap(),
        ]));
        let values = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![1, 3]), &Int64Array::from(vec![Some(7), None]),
        ).unwrap();
        let batch = RecordBatch::try_new(physical, vec![Arc::new(Float64Array::from(vec![1.0; 3])), Arc::new(values)]).unwrap();
        let batch = ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(batch, memory).unwrap(), memory).unwrap();
        let mut cursor = AggregateCursor::from_batches(
            BatchInput::native(Box::new(Batches(Some(batch)))), schema.clone(), groups.clone(), aggregates, runtime, execution.clone(),
        ).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(result.len, 1);
        assert_eq!(result.columns[0].value(0).unwrap(), Value::F64(1.0));
        assert_eq!(result.columns[1].value(0).unwrap(), Value::I64(1));
    }
}

#[test]
fn count_does_not_use_the_parent_bitmap_for_nested_cells_that_can_fail_to_read() {
    use arrow_array::{ListArray, StringArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::DataType;

    let logical = LogicalType::list(LogicalType::Scalar(ScalarType::Uri));
    let field = Arc::new(rtdb_columnar::to_field("c0", &logical).unwrap());
    let DataType::List(child) = field.data_type() else { panic!("Expected list"); };
    let array = Arc::new(ListArray::new(
        Arc::clone(child), OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(StringArray::from(vec!["%"])), None,
    ));
    let execution = execution(8);
    let column = Column::Arrow { array, field, logical: Some(logical) };
    assert!(column.value(0).is_err());
    let batch = ColumnBatch::settled(vec![column], 1, execution.context.memory.reserve(256).unwrap()).unwrap();
    assert!(Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).is_err());
}

#[test]
fn aggregate_argument_positions_follow_first_use_after_group_keys() {
    let ty = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new((0..3).map(|id| field(id, ty.clone())).collect()).unwrap();
    let argument = |position: usize| schema.fields()[position].expression();
    let groups = vec![NamedExpr { field: field(3, ty.clone()), expr: argument(0) }];
    let order_by = [2, 2, 0].into_iter().map(|position| SortExpr {
        expr: argument(position), descending: false, nulls_first: false,
    }).collect();
    let array = AggregateExpr {
        field: field(4, LogicalType::list(ty)), function: AggregateFunction::ArrayAgg,
        argument: Some(argument(0)), order_by, ..count(4, None)
    };
    let count_arg = |id, position| AggregateExpr {
        function: AggregateFunction::Count, argument: Some(argument(position)), ..count(id, None)
    };
    assert_eq!(AggregateCursor::<TestExecution>::positions(&schema, &groups, &[array, count_arg(5, 1), count_arg(6, 2)]),
        Some(vec![0, 2, 0, 1]));
}

#[test]
fn aggregate_preflight_reads_selected_cells_in_page_order() {
    use arrow_array::{ArrayRef, Int64Array, NullArray, StringArray, UnionArray};
    use arrow_schema::{Field as ArrowField, UnionFields};
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let context = &execution.context;
    let uri = rtdb_columnar::to_field("other", &LogicalType::Scalar(ScalarType::Uri)).unwrap();
    let union_fields = UnionFields::try_new([0, 2], [ArrowField::new("uri", DataType::Utf8, false), uri]).unwrap();
    let union: ArrayRef = Arc::new(UnionArray::try_new(union_fields, vec![0_i8, 0].into(), Some(vec![0_i32, 1].into()), vec![
        Arc::new(StringArray::from(vec!["bad uri", "https://example.com/"])),
        Arc::new(StringArray::from(Vec::<&str>::new())),
    ]).unwrap());
    let union_field = Arc::new(ArrowField::new("arg", union.data_type().clone(), false));
    let uri_error = rtdb_columnar::read_value(&union_field, union.as_ref(), 0).unwrap_err().code.name;
    let page = |cells: Vec<(usize, usize)>| {
        let len = cells.len();
        let selected = SelectedColumn::new(vec![
            Some((Arc::new(NullArray::new(1)), Arc::new(ArrowField::new("arg", DataType::Null, false)), None, None)),
            Some((Arc::clone(&union), Arc::clone(&union_field), None, None)),
            Some((Arc::new(Int64Array::from(vec![7])), Arc::new(ArrowField::new("arg", DataType::Int64, false)),
                Some(LogicalType::Scalar(ScalarType::I64)), None)),
            None,
        ], Arc::new(cells));
        ColumnBatch::settled(vec![Column::Selected(selected)], len, context.memory.reserve(4096).unwrap()).unwrap()
    };
    let valid = [(3, 0), (1, 1), (2, 0), (1, 1), (2, 0)];
    let batch = page(valid.to_vec());
    let baseline = context.memory.used_bytes();
    assert!(Rows::columns(&batch, &[0], BatchShape::Native, context).is_ok());
    assert_eq!(context.memory.used_bytes(), baseline);

    for (tail, expected) in [([(1, 0), (0, 0)], uri_error), ([(0, 0), (1, 0)], "rtdb.columnar/zero-leg-read")] {
        let batch = page(valid.into_iter().chain(tail).collect());
        assert_eq!(Rows::columns(&batch, &[0], BatchShape::Native, context).err().unwrap().code.name, expected);
    }
}

#[tokio::test]
async fn fallback_argument_preflight_precedes_aggregate_filters() {
    use arrow_array::StringArray;

    let execution = execution(2);
    let memory = &execution.context.memory;
    let uri = LogicalType::Scalar(ScalarType::Uri);
    let schema = Schema::new(vec![field(0, uri.clone())]).unwrap();
    let aggregates = vec![count(1, Some(divide_filter())), AggregateExpr {
        function: AggregateFunction::Count, argument: Some(schema.fields()[0].expression()), ..count(2, None)
    }];
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let output = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input, groups: vec![], aggregates: aggregates.clone(),
    }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let field = Arc::new(rtdb_columnar::to_field("c0", &uri).unwrap());
    let array = Arc::new(StringArray::from(vec!["https://example.com/", "bad uri"]));
    let expected = rtdb_columnar::read_value(&field, array.as_ref(), 1).unwrap_err().code;
    let column = Column::Arrow { array, field, logical: None };
    let batch = ColumnBatch::settled(vec![column], 2, memory.reserve(4096).unwrap()).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))), schema,
        vec![], aggregates, runtime, execution.clone()).unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code, expected);
}

#[tokio::test]
async fn percentile_collects_arrow_positions_before_sorting_the_group() {
    let execution = execution_with_options(TestOptions { batch_rows: 1, ..Default::default() });
        let baseline = execution.context.memory.used_bytes();
        let ty = LogicalType::Scalar(ScalarType::I64);
        let schema = Schema::new(vec![field(0, ty.clone())]).unwrap();
        let argument = schema.fields()[0].expression();
        let percentile = |id, kind, descending, ty| AggregateExpr {
            field: field(id, ty),
            function: AggregateFunction::Percentile { kind, fraction: PercentileFraction::Literal(0.25), descending },
            argument: Some(argument.clone()), distinct: false, filter: None, order_by: vec![],
        };
        let aggregates = vec![
            percentile(1, PercentileKind::Continuous, false, LogicalType::Scalar(ScalarType::F64).maybe()),
            percentile(2, PercentileKind::Discrete, true, ty.maybe()),
        ];
        let input = Arc::new(Relation::empty(schema.clone()));
        let output = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
        let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
            input, groups: vec![], aggregates: aggregates.clone(),
        }).unwrap());
        let memory = &execution.context.memory;
        let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
        let arrow = Arc::new(rtdb_columnar::to_field("value", &LogicalType::Scalar(ScalarType::I64)).unwrap());
        let array = Arc::new(arrow_array::Int64Array::from_iter_values((0..=102_400).rev()));
        let batch = || ColumnBatch::settled(vec![Column::Arrow {
            array: array.clone(), field: arrow.clone(), logical: None,
        }], 102_401, memory.reserve(1024 * 1024).unwrap()).unwrap();

        struct FailAfterBatch(Option<ColumnBatch>);
        #[async_trait]
        impl BatchCursor for FailAfterBatch {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
                self.0.take().map(Some).ok_or_else(|| Anomaly::from_code(rtdb_value::error::Code::new("test/later-page", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Later input page failed"))
            }
        }
        let mut failed = AggregateCursor::from_batches(BatchInput::native(Box::new(FailAfterBatch(Some(batch())))),
            schema.clone(), vec![], aggregates.clone(), runtime.clone(), execution.clone()).unwrap();
        assert_eq!(failed.next_batch().await.err().unwrap().code.name, "test/later-page");
        drop(failed);
        let mut sorted = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch())))),
            schema, vec![], aggregates, runtime.clone(), execution.clone()).unwrap();
        let result = sorted.next_batch().await.unwrap().unwrap();
        assert_eq!(result.columns[0].value(0).unwrap(), Value::F64(25_600.0));
        assert_eq!(result.columns[1].value(0).unwrap(), Value::I64(76_800));
        assert!(sorted.next_batch().await.unwrap().is_none());
        drop((sorted, result, runtime));
        assert_eq!(execution.context.memory.used_bytes(), baseline);
        execution.context.spill_release().await;
}

#[tokio::test]
async fn spilled_percentiles_use_original_positions_across_mixed_runs() {
    let execution = execution_with_options(TestOptions { batch_rows: 64, sort_memory_bytes: 2048, ..Default::default() });
        let baseline = execution.context.memory.used_bytes();
        let ty = LogicalType::Scalar(ScalarType::I64).join(&LogicalType::Scalar(ScalarType::F64)).maybe();
        let schema = Schema::new(vec![field(0, ty.clone())]).unwrap();
        let argument = schema.fields()[0].expression();
        let percentile = |id, kind, descending, fraction, ty| AggregateExpr {
            field: field(id, ty),
            function: AggregateFunction::Percentile { kind, fraction: PercentileFraction::Literal(fraction), descending },
            argument: Some(argument.clone()), distinct: false, filter: None, order_by: vec![],
        };
        let aggregates = vec![
            percentile(1, PercentileKind::Continuous, false, 0.5, LogicalType::Scalar(ScalarType::F64).maybe()),
            percentile(2, PercentileKind::Discrete, true, 0.75, ty),
        ];
        let pages = (0..10).map(|page| {
            (0..30).flat_map(|row| {
                let lower = if row % 2 == 0 { Value::I64(10) } else { Value::F64(10.0) };
                let upper = if page % 2 == 0 { Value::F64(30.0) } else { Value::I64(30) };
                [vec![lower], vec![upper], vec![Value::Null]]
            }).collect()
        }).collect();
        let (mut cursor, _) = cursor(&execution, schema, pages, vec![], aggregates, None);
        let result = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(result.columns[0].value(0).unwrap(), Value::F64(20.0));
        assert!(matches!(result.columns[1].value(0).unwrap(), Value::F64(value) if value == 10.0));
        assert!(execution.context.spill_peak_bytes() > 0);
        drop((cursor, result));
        execution.context.spill_release().await;
        assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn typed_percentile_ranks_tell_close_decimals_apart_and_copy_nullable_winners() {
    let execution = execution_with_options(TestOptions::default());
        let baseline = execution.context.memory.used_bytes();
        let int = LogicalType::Scalar(ScalarType::I64);
        let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 20, scale: 0, bit_width: 128 }).maybe();
        let schema = Schema::new(vec![field(0, int.clone()), field(1, decimal.clone())]).unwrap();
        let groups = vec![NamedExpr { field: field(2, int), expr: schema.fields()[0].expression() }];
        let percentile = |id, kind, ty| AggregateExpr {
            field: field(id, ty),
            function: AggregateFunction::Percentile { kind, fraction: PercentileFraction::Literal(0.5), descending: true },
            argument: Some(schema.fields()[1].expression()),
            distinct: false,
            filter: None,
            order_by: vec![],
        };
        let aggregates = vec![
            percentile(3, PercentileKind::Discrete, decimal),
            percentile(4, PercentileKind::Continuous, LogicalType::Scalar(ScalarType::F64).maybe()),
        ];
        let decimal = |value: i128| Value::Decimal(
            rtdb_storage_encoding::decimal_text::DecimalValue::new(value.to_be_bytes().to_vec(), 20, 0, 128).unwrap()
        );
        let first = decimal(9_007_199_254_740_992);
        let second = decimal(9_007_199_254_740_993);
        let pages = vec![
            vec![vec![Value::I64(1), first], vec![Value::I64(2), Value::Null]],
            vec![vec![Value::I64(1), second.clone()], vec![Value::I64(2), Value::Null]],
        ];
        let (mut cursor, _) = cursor(&execution, schema, pages, groups, aggregates, None);
        let result = cursor.next_batch().await.unwrap().unwrap();
        let Column::Arrow { array, field, .. } = &result.columns[1] else { panic!("Expected one nullable decimal array"); };
        assert_eq!(array.data_type(), &DataType::Decimal128(20, 0));
        assert!(field.is_nullable());
        assert_eq!(batch_row(&result, 0), [Value::I64(1), second, Value::F64(9_007_199_254_740_992.0)]);
        assert_eq!(batch_row(&result, 1), [Value::I64(2), Value::Null, Value::Null]);
        drop((cursor, result));
        assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn typed_percentile_ranks_validate_only_the_discrete_decimal_winner() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Decimal { precision: 2, scale: 0, bit_width: 128 });
    let decimal = |value: i128| Value::Decimal(
        rtdb_storage_encoding::decimal_text::DecimalValue::new(value.to_be_bytes().to_vec(), 2, 0, 128).unwrap()
    );
    let percentile = |kind, fraction| primitive_cursor(
        &execution,
        AggregateFunction::Percentile { kind, fraction: PercentileFraction::Literal(fraction), descending: false },
        ty.clone(), ty.clone(), vec![vec![decimal(100), decimal(10)]], None,
    );

    assert_eq!(primitive_result(percentile(PercentileKind::Discrete, 0.0)).await, decimal(10));
    assert_eq!(primitive_result(percentile(PercentileKind::Continuous, 1.0)).await, Value::F64(100.0));
    let mut discrete = percentile(PercentileKind::Discrete, 1.0);
    assert_eq!(discrete.next_batch().await.err().unwrap().code.name, "rtdb/decimal-precision");
    drop(discrete);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn mixed_numeric_percentiles_rank_by_the_exact_value_and_return_the_winner() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let winner = Value::Decimal(decimal128_value(9_007_199_254_740_993, 20, 0).unwrap());
    let peer = Value::I64(9_007_199_254_740_992);
    let ty = winner.logical_type().join(&peer.logical_type());
    let function = AggregateFunction::Percentile {
        kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(0.0), descending: true,
    };
    let mut cursor = primitive_cursor(&execution, function, ty.clone(), ty, vec![vec![peer], vec![winner.clone()]], None);
    let page = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert!(matches!(&page.columns[0], Column::Selected(_)));
    assert_eq!(page.columns[0].value(0).unwrap(), winner);
    drop(page);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn mixed_discrete_percentiles_validate_only_the_selected_decimal_winner() {
    let execution = execution(8);
    let decimal = Value::Decimal(decimal128_value(100, 2, 0).unwrap());
    let integer = Value::I64(1);
    let ty = decimal.logical_type().join(&integer.logical_type());
    let make_cursor = |fraction| primitive_cursor(
        &execution,
        AggregateFunction::Percentile { kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(fraction), descending: false },
        ty.clone(), ty.clone(), vec![vec![decimal.clone()], vec![integer.clone()]], None,
    );
    assert_eq!(primitive_result(make_cursor(0.0)).await, integer);
    let mut cursor = make_cursor(1.0);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb/decimal-precision");
}

#[tokio::test]
async fn discrete_keyword_percentile_reuses_the_winners_arrow_backing() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let keyword = |value| Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(value));
    let winner = keyword("a");
    let ty = winner.logical_type();
    let function = AggregateFunction::Percentile {
        kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(0.0), descending: false,
    };
    let mut cursor = primitive_cursor(&execution, function, ty.clone(), ty, vec![vec![keyword("z"), winner.clone()]], None);
    let page = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert!(matches!(&page.columns[0], Column::Selected(_)));
    assert_eq!(page.columns[0].value(0).unwrap(), winner);
    drop(page);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn discrete_unsigned_percentiles_write_signed_winners_at_their_original_width() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    for (high_bit, positive, winner) in [
        (Value::U8(1 << 7), Value::U8(1), Value::I8(i8::MIN)),
        (Value::U16(1 << 15), Value::U16(1), Value::I16(i16::MIN)),
        (Value::U32(1 << 31), Value::U32(1), Value::I32(i32::MIN)),
        (Value::U64(1 << 63), Value::U64(1), Value::I64(i64::MIN)),
    ] {
        let ty = high_bit.logical_type().maybe();
        let int = LogicalType::Scalar(ScalarType::I64);
        let schema = Schema::new(vec![field(0, int.clone()), field(1, ty.clone())]).unwrap();
        let group = NamedExpr { field: field(2, int), expr: schema.fields()[0].expression() };
        let aggregate = AggregateExpr {
            field: field(3, ty.clone()),
            function: AggregateFunction::Percentile {
                kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(0.0), descending: false,
            },
            argument: Some(schema.fields()[1].expression()), distinct: false, filter: None, order_by: vec![],
        };
        let output = Schema::new(vec![group.field.clone(), aggregate.field.clone()]).unwrap();
        let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())), groups: vec![group.clone()], aggregates: vec![aggregate.clone()],
        }).unwrap());
        let runtime = EmittedRelation::emit(relation, &[], memory, EmissionMode::ArrowFields).unwrap();
        assert_eq!(runtime.schema().fields()[1].data_type, ty);
        let keys = Column::Arrow {
            array: Arc::new(arrow_array::Int64Array::from(vec![1, 1, 2])),
            field: Arc::new(ArrowField::new("c0", DataType::Int64, false)), logical: None,
        };
        let ranks = Column::Arrow {
            array: rtdb_columnar::copy_array(&ty, &[positive, high_bit, Value::Null]).unwrap(),
            field: Arc::new(rtdb_columnar::to_field("c1", &ty).unwrap()), logical: Some(ty.clone()),
        };
        let batch = ColumnBatch::settled(vec![keys, ranks], 3, memory.reserve(4096).unwrap()).unwrap();
        let owner = Arc::downgrade(batch.column_reservation(1));
        let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))),
            schema, vec![group], vec![aggregate.clone()], runtime, execution.clone()).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        drop(cursor);
        let Column::Arrow { array, field, logical } = &result.columns[1] else { panic!("Expected signed Arrow winners"); };
        let expected = winner.logical_type().maybe();
        assert_eq!(logical.as_ref(), Some(&expected));
        assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", &expected).unwrap());
        assert_eq!(array.data_type(), field.data_type());
        assert_eq!(array.null_count(), 1);
        assert_eq!(result.columns[1].value(0).unwrap(), winner);
        assert_eq!(result.columns[1].value(1).unwrap(), Value::Null);
        assert!(owner.upgrade().is_none());
        drop(result);

        let (empty, grant) = CollectionVectors::new(memory, None).unwrap()
            .finish(1, &aggregate, &aggregate.field, &execution).await.unwrap();
        assert!(matches!(&empty, Column::Arrow { array, logical: Some(LogicalType::Null), .. }
            if array.data_type() == &DataType::Null && array.len() == 1));
        drop((empty, grant));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

fn dense_union_column(name: &str, legs: &[LogicalType], children: Vec<arrow_array::ArrayRef>, type_ids: Vec<i8>, offsets: Vec<i32>) -> Column {
    let fields = legs.iter()
        .map(|leg| rtdb_columnar::to_field(rtdb_columnar::leg_name(leg).unwrap(), leg).unwrap())
        .collect::<Vec<_>>();
    let fields = arrow_schema::UnionFields::try_new(0..legs.len() as i8, fields).unwrap();
    let array = arrow_array::UnionArray::try_new(fields, type_ids.into(), Some(offsets.into()), children).unwrap();
    let field = Arc::new(ArrowField::new(name, array.data_type().clone(), false));
    Column::Arrow { array: Arc::new(array), field, logical: None }
}

async fn grouped_discrete_percentile(execution: &TestExecution, ty: &LogicalType, keys: Vec<i64>, values: Column, fraction: f64) -> Result<ColumnBatch> {
    let memory = &execution.context.memory;
    let int = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new(vec![field(0, int.clone()), field(1, ty.clone())]).unwrap();
    let group = NamedExpr { field: field(2, int), expr: schema.fields()[0].expression() };
    let aggregate = AggregateExpr {
        field: field(3, ty.clone().maybe()),
        function: AggregateFunction::Percentile {
            kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(fraction), descending: false,
        },
        argument: Some(schema.fields()[1].expression()), distinct: false, filter: None, order_by: vec![],
    };
    let output = Schema::new(vec![group.field.clone(), aggregate.field.clone()]).unwrap();
    let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
        input: Arc::new(Relation::empty(schema.clone())), groups: vec![group.clone()], aggregates: vec![aggregate.clone()],
    }).unwrap());
    let runtime = EmittedRelation::emit(relation, &[], memory, EmissionMode::ArrowFields).unwrap();
    let len = keys.len();
    let keys = Column::Arrow {
        array: Arc::new(arrow_array::Int64Array::from(keys)),
        field: Arc::new(ArrowField::new("c0", DataType::Int64, false)), logical: None,
    };
    let batch = ColumnBatch::settled(vec![keys, values], len, memory.reserve(4096).unwrap()).unwrap();
    let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))),
        schema, vec![group], vec![aggregate], runtime, execution.clone()).unwrap();
    cursor.next_batch().await.map(|batch| batch.expect("A grouped percentile emits a page"))
}

fn sorted_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    let mut rows = (0..batch.len).map(|row| batch_row(batch, row)).collect::<Vec<_>>();
    rows.sort_by_key(|row| match row[0] { Value::I64(key) => key, _ => panic!("Expected an integer group key") });
    rows
}

#[tokio::test]
async fn discrete_percentile_borrows_dense_union_winners_like_the_scalar_path() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let legs = [LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::F64), LogicalType::Null];
    let ty = LogicalType::from_legs(legs.clone());
    let keys = vec![1, 1, 1, 2, 2, 3];
    let values = vec![Value::I64(5), Value::F64(2.5), Value::I64(4), Value::F64(7.25), Value::I64(9), Value::Null];
    let union = dense_union_column("c1", &legs, vec![
        Arc::new(arrow_array::Int64Array::from(vec![5, 4, 9])),
        Arc::new(arrow_array::Float64Array::from(vec![2.5, 7.25])),
        Arc::new(arrow_array::NullArray::new(1)),
    ], vec![0, 1, 0, 1, 0, 2], vec![0, 0, 1, 1, 2, 0]);
    let borrowed = grouped_discrete_percentile(&execution, &ty, keys.clone(), union, 0.5).await.unwrap();
    assert!(matches!(&borrowed.columns[1], Column::Selected(_)), "Union winners are gathered from the input page");
    let (packed_values, _) = rtdb_columnar::pack_evaluated_column(&values, &execution.context.memory).unwrap();
    let evaluated = grouped_discrete_percentile(&execution, &ty, keys, packed_values, 0.5).await.unwrap();
    let expected = vec![
        vec![Value::I64(1), Value::I64(4)],
        vec![Value::I64(2), Value::F64(7.25)],
        vec![Value::I64(3), Value::Null],
    ];
    assert_eq!(sorted_rows(&borrowed), expected);
    assert_eq!(sorted_rows(&evaluated), expected);
    drop((borrowed, evaluated));
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn discrete_percentile_validates_only_the_selected_decimal_union_winner() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 2, scale: 0, bit_width: 128 });
    let legs = [decimal, LogicalType::Scalar(ScalarType::I64)];
    let ty = LogicalType::from_legs(legs.clone());
    let union = || dense_union_column("c1", &legs, vec![
        Arc::new(arrow_array::Decimal128Array::from(vec![100_i128]).with_precision_and_scale(2, 0).unwrap()),
        Arc::new(arrow_array::Int64Array::from(vec![1])),
    ], vec![0, 1], vec![0, 0]);
    let values = || rtdb_columnar::pack_evaluated_column(&[Value::Decimal(decimal128_value(100, 2, 0).unwrap()), Value::I64(1)], &execution.context.memory).unwrap().0;
    let low = grouped_discrete_percentile(&execution, &ty, vec![1, 1], union(), 0.0).await.unwrap();
    assert!(matches!(&low.columns[1], Column::Selected(_)));
    let evaluated = grouped_discrete_percentile(&execution, &ty, vec![1, 1], values(), 0.0).await.unwrap();
    assert_eq!(batch_row(&low, 0), [Value::I64(1), Value::I64(1)]);
    assert_eq!(batch_row(&evaluated, 0), batch_row(&low, 0));
    drop((low, evaluated));
    for column in [union(), values()] {
        let error = grouped_discrete_percentile(&execution, &ty, vec![1, 1], column, 1.0).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb/decimal-precision");
    }
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn typed_percentile_ranks_keep_date_peers_and_reach_mixed_timestamp_overflow() {
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let function = AggregateFunction::Percentile {
        kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(0.5), descending: false,
    };
    let ty = LogicalType::Scalar(ScalarType::DateMilli);
    let mut percentile = primitive_cursor(&execution, function.clone(), ty.clone(), ty,
        vec![vec![Value::DateMilli(999)], vec![Value::DateMilli(1)]], None);
    let result = percentile.next_batch().await.unwrap().unwrap();
    assert_eq!(result.columns[0].value(0).unwrap(), Value::DateMilli(999));
    drop((percentile, result));

    let timestamp = |value, unit| Value::instant(value, unit, "America/New_York");
    let start = timestamp(i64::MAX, TimeUnit::Second);
    let end = timestamp(0, TimeUnit::Nanosecond);
    let mixed = start.logical_type().join(&end.logical_type());
    let mut percentile = primitive_cursor(&execution, function, mixed.clone(), mixed, vec![vec![start], vec![end]], None);
    assert_eq!(percentile.next_batch().await.err().unwrap().code.name, "rtdb.lang/overflow-error");
    drop(percentile);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn discrete_percentiles_keep_month_day_peer_fields_and_nullable_layouts() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let days = i32::MAX;
    let wrapped = i64::from(days).wrapping_mul(86_400_000_000_000).wrapping_sub(3);
    for micro in [false, true] {
        let interval = |months, days, nanoseconds| if micro {
            Value::IntervalMonthDayMicro { months, days, nanoseconds }
        } else {
            Value::IntervalMonthDayNano { months, days, nanoseconds }
        };
        let winner = interval(0, days, -3);
        let peer = interval(0, 0, wrapped);
        let singleton = interval(1, 0, 0);
        let ty = winner.logical_type();
        let int = LogicalType::Scalar(ScalarType::I64);
        let schema = Schema::new(vec![field(0, int.clone()), field(1, ty.clone().maybe())]).unwrap();
        let groups = vec![NamedExpr { field: field(2, int), expr: schema.fields()[0].expression() }];
        let function = AggregateFunction::Percentile {
            kind: PercentileKind::Discrete, fraction: PercentileFraction::Literal(0.5), descending: true,
        };
        let aggregate = AggregateExpr {
            field: field(3, ty.clone().maybe()), function: function.clone(),
            argument: Some(schema.fields()[1].expression()), distinct: false, filter: None, order_by: vec![],
        };
        let pages = vec![
            vec![vec![Value::I64(1), peer.clone()], vec![Value::I64(2), Value::Null]],
            vec![vec![Value::I64(1), winner.clone()], vec![Value::I64(3), singleton.clone()]],
        ];
        let (mut grouped, _) = cursor(&execution, schema, pages, groups, vec![aggregate], None);
        let result = grouped.next_batch().await.unwrap().unwrap();
        drop(grouped);
        let column = &result.columns[1];
        let Some(Some((array, field, logical, _))) = column.arrow_cell(0) else {
            panic!("Expected a selected Arrow interval winner");
        };
        let expected = rtdb_columnar::to_field(field.name(), &ty).unwrap();
        assert_eq!(field, &expected);
        assert_eq!(array.data_type(), expected.data_type());
        assert_eq!(logical, Some(&ty));
        assert!(matches!(column.arrow_cell(1), Some(None)));
        assert_eq!(batch_row(&result, 0), [Value::I64(1), winner]);
        assert_eq!(batch_row(&result, 1), [Value::I64(2), Value::Null]);
        assert_eq!(batch_row(&result, 2), [Value::I64(3), singleton.clone()]);
        drop(result);

        for months in [singleton, interval(-1, 0, 0)] {
            let mut compared = primitive_cursor(&execution, function.clone(), ty.clone(), ty.clone(),
                vec![vec![peer.clone(), months]], None);
            assert_eq!(compared.next_batch().await.err().unwrap().code.name,
                "rtdb.lang/cannot-compare-mdn-interval-with-months");
            drop(compared);
        }
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn typed_percentile_ranks_copy_timestamp_results_with_independent_backing() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond, timezone: Some("America/New_York".into()),
    }).maybe();
    let field = rtdb_columnar::to_field("c1", &ty).unwrap();
    let values = arrow_array::TimestampMicrosecondArray::from(vec![Some(i64::MIN), Some(i64::MAX), None])
        .with_timezone("America/New_York");
    let original = values.values().as_ptr();
    let col = Column::Arrow { array: Arc::new(values), field: Arc::new(field), logical: Some(ty.clone()) };
    let result = grouped_discrete_percentile(&execution, &ty, vec![1, 1, 2], col, 1.0).await.unwrap();
    let Column::Arrow { array, logical, .. } = &result.columns[1] else { panic!("Expected a timestamp array"); };
    assert_eq!(logical.as_ref(), Some(&ty));
    assert_ne!(array.as_primitive::<TimestampMicrosecondType>().values().as_ptr(), original);
    assert_eq!(result.columns[1].value(0).unwrap(), Value::instant(i64::MAX, TimeUnit::Microsecond, "America/New_York"));
    assert_eq!(result.columns[1].value(1).unwrap(), Value::Null);
    drop(result);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn aggregate_columns_complete_their_page_masks_before_the_next_column() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
        let schema = schema();
        let filter = Expr::Case { branches: vec![(Expr::binary(BinaryOp::Eq,schema.fields()[0].expression(),Expr::Literal(Value::I64(1))),Expr::Literal(Value::Bool(true)))],otherwise: Box::new(divide_filter()) };
        let groups = vec![NamedExpr { field: field(2,LogicalType::Scalar(ScalarType::I64)),expr: schema.fields()[0].expression() }];
        let later = bad_regex(schema.fields()[0].expression());
        let (mut cursor,_) = cursor(&execution,schema,vec![vec![row(1,1),row(2,2)]],groups,vec![count(3,Some(filter)),count(4,Some(later))],None);
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
        assert!(cursor.next_batch().await.unwrap().is_none());drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
    }
}

#[tokio::test]
async fn aggregate_page_failure_precedes_the_next_input_pull() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let (mut cursor,polls) = cursor(&execution,schema(),vec![vec![row(1,1)]],vec![],vec![count(2,Some(divide_filter()))],Some(1));
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
    assert_eq!(polls.load(Ordering::SeqCst),1);drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn complete_filter_mask_precedes_the_inner_accumulator_factory() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let schema = Schema::new(vec![field(0,LogicalType::Scalar(ScalarType::I64)),field(1,LogicalType::Scalar(ScalarType::I8))]).unwrap();
    let filter = Expr::Case { branches: vec![(Expr::binary(BinaryOp::Eq,schema.fields()[0].expression(),Expr::Literal(Value::I64(1))),Expr::Literal(Value::Bool(true)))],otherwise: Box::new(divide_filter()) };
    let aggregate = AggregateExpr { field: field(2,LogicalType::Scalar(ScalarType::I8).maybe()),function: AggregateFunction::Sum,argument: Some(schema.fields()[1].expression()),distinct: false,filter: Some(filter),order_by: vec![] };
    let (mut cursor,_) = cursor(&execution,schema,vec![vec![vec![Value::I64(1),Value::I8(1)],vec![Value::I64(2),Value::I8(2)]]],vec![],vec![aggregate],None);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn a_global_count_is_zero_until_a_row_reaches_the_filter() {
    let execution = execution(1);
    let baseline = execution.context.memory.used_bytes();
    for input in [vec![vec![]], vec![]] {
        let (mut cursor, _) = cursor(&execution, schema(), input, vec![], vec![count(2, Some(bad_regex(schema().fields()[0].expression())))], None);
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(batch_row(&page, 0), [Value::I64(0)]);
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
    let (mut reached, _) = cursor(&execution, schema(), vec![vec![row(1, 1)]], vec![], vec![count(2, Some(bad_regex(schema().fields()[0].expression())))], None);
    assert_eq!(reached.next_batch().await.err().unwrap().code, rtdb_lang::errors::INVALID_PATTERN);
    drop(reached);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
    execution.context.spill_release().await;
}

fn dangling_escape_like() -> Expr {
    Expr::Like {
        expr: Box::new(Expr::Literal(Value::Utf8("a".into()))),
        pattern: Box::new(Expr::Literal(Value::Utf8("a\\".into()))),
        escape: Some('\\'), case_insensitive: false, negated: false,
    }
}

#[tokio::test]
async fn an_aggregate_filter_that_does_not_bind_fails_the_build_even_over_absent_input() {
    for groups in [vec![], vec![NamedExpr { field: field(2, LogicalType::Scalar(ScalarType::I64)), expr: schema().fields()[0].expression() }]] {
        let execution = execution(1);
        let baseline = execution.context.memory.used_bytes();
        let schema = schema();
        let aggregates = vec![count(3, Some(dangling_escape_like()))];
        let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
        let output = Schema::new(groups.iter().map(|group| group.field.clone()).chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect()).unwrap();
        let relation = Relation::new(output, RelationNode::Aggregate { input, groups: groups.clone(), aggregates: aggregates.clone() }).unwrap();
        let runtime = EmittedRelation::derive(Arc::new(relation), &[], &execution.context.memory).unwrap();
        let error = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(None))), schema, groups, aggregates, runtime, execution.clone())
            .err().expect("a filter that does not bind is an error, never a per-row fallback");
        assert_eq!(error.code.name, "rtdb.lang/invalid-escape-sequence");
        assert_eq!(execution.context.memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn grouping_full_hash_avoids_unreachable_cross_unit_equality() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let first = Value::instant(i64::MAX, TimeUnit::Second, "UTC");
    let second = Value::instant(0, TimeUnit::Millisecond, "UTC");
    let ty = first.logical_type().join(&second.logical_type());
    let schema = Schema::new(vec![field(0,ty.clone())]).unwrap();
    let groups = vec![NamedExpr { field: field(1,ty),expr: schema.fields()[0].expression() }];
    let (mut cursor,_) = cursor(&execution,schema,vec![vec![vec![first.clone()],vec![second.clone()]]],groups,vec![count(2,None)],None);
    let page = cursor.next_batch().await.unwrap().unwrap();drop(cursor);
    assert_eq!(batch_row(&page, 0),[first,Value::I64(1)]);
    assert_eq!(batch_row(&page, 1),[second,Value::I64(1)]);
    drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn aggregate_output_is_complete_and_retains_distinct_state_across_pages() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
        let schema = schema();let argument = schema.fields()[1].expression();
        let groups = vec![NamedExpr { field: field(2,LogicalType::Scalar(ScalarType::I64)),expr: schema.fields()[0].expression() }];
        let mut array = AggregateExpr { field: field(3,LogicalType::list(LogicalType::Scalar(ScalarType::I64))),function: AggregateFunction::ArrayAgg,argument: Some(argument.clone()),distinct: true,filter: None,order_by: vec![SortExpr { expr: argument.clone(),descending: true,nulls_first: false }] };
        array.filter = Some(Expr::binary(BinaryOp::NotEq,argument.clone(),Expr::Literal(Value::I64(0))));
        let sum = AggregateExpr { field: field(4,LogicalType::Scalar(ScalarType::I64).maybe()),function: AggregateFunction::Sum,argument: Some(argument),distinct: true,filter: None,order_by: vec![] };
        let (mut cursor,_) = cursor(&execution,schema,vec![vec![row(1,2),row(2,5)],vec![],vec![row(1,1),row(1,2),row(2,0)]],groups,vec![array,sum],None);
        let page = cursor.next_batch().await.unwrap().unwrap();assert_eq!(page.len,2);
        assert!(cursor.next_batch().await.unwrap().is_none());drop(cursor);execution.context.spill_release().await;
        assert_eq!(batch_row(&page, 0),[Value::I64(1),Value::list(vec![Value::I64(2),Value::I64(1)]),Value::I64(3)]);
        assert_eq!(batch_row(&page, 1),[Value::I64(2),Value::list(vec![Value::I64(5)]),Value::I64(5)]);
        drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[tokio::test]
async fn aggregate_filter_bitmap_precedes_distinct_and_keeps_unknown_equalities() {
    let execution = execution(8);
    let value = LogicalType::Scalar(ScalarType::I64).maybe();
    let truth = LogicalType::Scalar(ScalarType::Bool).maybe();
    let schema = Schema::new(vec![field(0, value.clone()), field(1, truth)]).unwrap();
    let filter = schema.fields()[1].expression();
    let collect = AggregateExpr {
        field: field(2, LogicalType::list(value).maybe()),
        function: AggregateFunction::ArrayAgg,
        argument: Some(schema.fields()[0].expression()),
        distinct: true,
        filter: Some(filter),
        order_by: vec![],
    };
    let pages = vec![
        vec![vec![Value::I64(9), Value::Null], vec![Value::Null, Value::Bool(true)], vec![Value::I64(3), Value::Bool(true)]],
        vec![vec![Value::I64(9), Value::Bool(true)], vec![Value::I64(3), Value::Bool(true)],
            vec![Value::Null, Value::Bool(true)], vec![Value::I64(4), Value::Bool(false)]],
    ];
    let (mut cursor, _) = cursor(&execution, schema, pages, vec![], vec![collect], None);
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(page.columns[0].value(0).unwrap(), Value::list(vec![Value::Null, Value::I64(3), Value::I64(9), Value::Null]));
}

#[tokio::test]
async fn fixed_aggregate_results_keep_declared_layout_nulls_and_page_custody() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let integer = LogicalType::Scalar(ScalarType::I64);
    let duration = |value| Value::Duration { value, unit: TimeUnit::Millisecond };
    let decimal = |coefficient, precision, scale| Value::Decimal(decimal128_value(coefficient, precision, scale).unwrap());
    let timestamp = |value, unit, timezone: &str| Value::instant(value, unit, timezone);
    for (function, left, right, expected) in [
        (AggregateFunction::Sum, Value::I32(i32::MAX), Value::I32(-1), Value::I32(i32::MAX - 1)),
        (AggregateFunction::Sum, Value::I64(i64::MAX), Value::I64(-1), Value::I64(i64::MAX - 1)),
        // An exact zero is positive zero, as in the typed read.
        (AggregateFunction::Sum, Value::F32(-0.0), Value::F32(-0.0), Value::F32(0.0)),
        (AggregateFunction::Average, duration(-10), duration(-15), duration(-12)),
        (AggregateFunction::Sum, decimal(9, 1, 0), decimal(9, 1, 0), decimal(18, 1, 0)),
        (AggregateFunction::Sum, decimal(1, 20, 0), decimal(2, 20, 2), decimal(102, 22, 2)),
        (AggregateFunction::Max, decimal(9_007_199_254_740_992, 2, 0), decimal(9_007_199_254_740_993, 2, 0),
            decimal(9_007_199_254_740_993, 2, 0)),
        (AggregateFunction::Every, Value::Bool(true), Value::Bool(false), Value::Bool(false)),
        (AggregateFunction::Any, Value::Bool(false), Value::Bool(true), Value::Bool(true)),
        (AggregateFunction::VariancePopulation, Value::F64(2.0), Value::F64(4.0), Value::F64(1.0)),
        (AggregateFunction::Max, Value::I16(-257), Value::I16(1300), Value::I16(1300)),
        (AggregateFunction::Min,
            Value::Time { value: 19, unit: TimeUnit::Millisecond, bit_width: 32 },
            Value::Time { value: 11, unit: TimeUnit::Millisecond, bit_width: 32 },
            Value::Time { value: 11, unit: TimeUnit::Millisecond, bit_width: 32 }),
        (AggregateFunction::Min,
            timestamp(1_700_000_000_000_000, TimeUnit::Microsecond, "America/New_York"),
            timestamp(1_700_000_000_000_000_001, TimeUnit::Nanosecond, "UTC"),
            timestamp(1_700_000_000_000_000_000, TimeUnit::Nanosecond, "Z")),
    ] {
        let ty = left.logical_type().join(&right.logical_type());
        let result_type = expected.logical_type().maybe();
        let schema = Schema::new(vec![field(0, integer.clone()), field(1, ty.clone())]).unwrap();
        let group = NamedExpr { field: field(2, integer.clone()), expr: schema.fields()[0].expression() };
        let aggregate = AggregateExpr {
            field: field(3, result_type.clone()), function: function.clone(),
            argument: Some(schema.fields()[1].expression()), distinct: false,
            filter: Some(Expr::binary(BinaryOp::NotEq, schema.fields()[0].expression(), Expr::Literal(Value::I64(1)))),
            order_by: vec![],
        };
        let pages = vec![
            vec![vec![Value::I64(2), left.clone()], vec![Value::I64(1), left]],
            vec![vec![Value::I64(2), right]],
        ];
        let (mut cursor, _) = cursor(&execution, schema, pages, vec![group], vec![aggregate], None);
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop(cursor);
        let Column::Arrow { array, field, logical } = &page.columns[1] else { panic!("Expected an Arrow result"); };
        assert_eq!(field.as_ref(), &rtdb_columnar::to_field("c3", &result_type).unwrap());
        assert_eq!(logical.as_ref(), Some(&result_type));
        assert_eq!(array.data_type(), field.data_type());
        assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(2));
        assert_eq!(page.columns[0].value(1).unwrap(), Value::I64(1));
        let actual = page.columns[1].value(0).unwrap();
        assert_eq!(actual, expected);
        if let (Value::F32(actual), Value::F32(expected)) = (actual, expected) {
            assert_eq!(actual.to_bits(), expected.to_bits());
        }
        assert!(array.is_null(1));
        assert!(page.column_reservation(1).bytes() >= array.get_array_memory_size());
        drop(page);
        assert_eq!(memory.used_bytes(), baseline);

        let mut empty = primitive_cursor(&execution, function, ty.clone(), ty, vec![], None);
        let page = empty.next_batch().await.unwrap().unwrap();
        let Column::Arrow { array, field, .. } = &page.columns[0] else { panic!("Expected an Arrow result"); };
        assert_eq!(field.as_ref(), &rtdb_columnar::to_field("c1", &result_type).unwrap());
        assert_eq!(array.data_type(), field.data_type());
        assert_eq!(array.len(), 1);
        assert!(array.is_null(0));
        drop((page, empty));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn ordered_array_agg_lends_small_backing_and_detaches_wide_sort_keys() {
    for key_width in [0, 16 * 1024] {
        let execution = execution(1024);
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let ty = LogicalType::Scalar(ScalarType::I64);
        let key_ty = LogicalType::Scalar(ScalarType::Utf8);
        let schema = Schema::new(vec![field(0, ty.clone()), field(1, key_ty.clone())]).unwrap();
        let aggregate = AggregateExpr {
            field: field(2, LogicalType::list(ty.clone()).maybe()),
            function: AggregateFunction::ArrayAgg,
            argument: Some(schema.fields()[0].expression()),
            distinct: false,
            filter: None,
            order_by: vec![SortExpr { expr: schema.fields()[1].expression(), descending: false, nulls_first: false }],
        };
        let output = Schema::new(vec![aggregate.field.clone()]).unwrap();
        let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())), groups: vec![], aggregates: vec![aggregate.clone()],
        }).unwrap());
        let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
        let values: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![30, 10, 20]));
        let tail = "x".repeat(key_width);
        let key = Arc::new(arrow_array::StringArray::from(vec![format!("a{tail}"), format!("b{tail}"), format!("c{tail}")]));
        let input = ColumnBatch::settled(vec![
            Column::Arrow { array: Arc::clone(&values), field: Arc::new(rtdb_columnar::to_field("c0", &ty).unwrap()), logical: Some(ty) },
            Column::Arrow { array: key, field: Arc::new(rtdb_columnar::to_field("c1", &key_ty).unwrap()), logical: Some(key_ty) },
        ], 3, memory.reserve(0).unwrap()).unwrap();
        let mut cursor = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(input)))), schema,
            vec![], vec![aggregate], runtime, execution.clone()).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        drop(cursor);
        let Column::Arrow { array, .. } = &result.columns[0] else { panic!("Expected an Arrow list"); };
        let lists = array.as_list::<i32>();
        assert_eq!(lists.value_offsets(), &[0, 3]);
        assert_eq!(Arc::ptr_eq(lists.values(), &values), key_width == 0);
        assert!(memory.used_bytes() - baseline < 16 * 1024);
        assert_eq!(result.columns[0].value(0).unwrap(), Value::list(vec![Value::I64(30), Value::I64(10), Value::I64(20)]));
        drop((result, values));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
/// XTDB sorts an ordered `ARRAY_AGG`'s rows in memory, so a sort share far smaller than they are spills nothing.
async fn ordered_array_agg_past_its_sort_share_stays_in_memory_and_keeps_mixed_children_and_empty_group_offsets() {
    let execution = execution_with_options(TestOptions { batch_rows: 4, sort_memory_bytes: 1024, ..Default::default() });
    let baseline = execution.context.memory.used_bytes();
    let int = LogicalType::Scalar(ScalarType::I64);
    let arg = int.join(&LogicalType::Scalar(ScalarType::Utf8)).maybe();
    let schema = Schema::new(vec![field(0, int.clone()), field(1, arg.clone()), field(2, int.clone())]).unwrap();
    let groups = vec![NamedExpr { field: field(3, int), expr: schema.fields()[0].expression() }];
    let key = schema.fields()[2].expression();
    let aggregate = AggregateExpr {
        field: field(4, LogicalType::list(arg).maybe()),
        function: AggregateFunction::ArrayAgg,
        argument: Some(schema.fields()[1].expression()),
        distinct: false,
        filter: Some(Expr::binary(BinaryOp::NotEq, key.clone(), Expr::Literal(Value::I64(2)))),
        order_by: vec![SortExpr { expr: key, descending: false, nulls_first: false }],
    };
    let row = |group, argument, key| vec![Value::I64(group), argument, Value::I64(key)];
    let pages = vec![
        vec![row(1, Value::I64(30), 3), row(2, Value::I64(20), 2), row(1, Value::Null, 1)],
        vec![row(1, Value::Utf8("skip".into()), 2), row(1, Value::Utf8("later tie".into()), 3)],
    ];
    let (mut cursor, _) = cursor(&execution, schema, pages, groups, vec![aggregate], None);
    let result = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert_eq!(batch_row(&result, 0), [Value::I64(1), Value::list(vec![Value::Null, Value::I64(30), Value::Utf8("later tie".into())])]);
    assert_eq!(batch_row(&result, 1), [Value::I64(2), Value::Null]);
    let Column::Arrow { array, .. } = &result.columns[1] else { panic!("Expected an Arrow list"); };
    assert_eq!(array.as_list::<i32>().value_offsets(), &[0, 3, 3]);
    assert_eq!(execution.context.spill_peak_bytes(), 0);
    execution.context.spill_release().await;
    drop(result);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn array_order_admission_includes_filtered_and_empty_input() {
    for pages in [vec![vec![vec![Value::I64(1),Value::Set(vec![Value::I64(1)])]]],vec![]] {
        let execution = execution(1);let baseline = execution.context.memory.used_bytes();
        let schema = Schema::new(vec![field(0,LogicalType::Scalar(ScalarType::I64)),field(1,LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::Set,element: Box::new(LogicalType::Scalar(ScalarType::I64)) })]).unwrap();
        let aggregate = AggregateExpr { field: field(2,LogicalType::list(LogicalType::Scalar(ScalarType::I64)).maybe()),function: AggregateFunction::ArrayAgg,argument: Some(schema.fields()[0].expression()),distinct: false,filter: Some(Expr::Literal(Value::Bool(false))),order_by: vec![SortExpr { expr: schema.fields()[1].expression(),descending: false,nulls_first: false }] };
        let (mut cursor,_) = cursor(&execution,schema,pages,vec![],vec![aggregate],None);
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/function-type-mismatch");drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
    }
}

fn primitive_cursor(execution: &TestExecution,function: AggregateFunction,declared: LogicalType,input: LogicalType,pages: Vec<Vec<Value>>,filter: Option<Expr>) -> AggregateCursor<TestExecution> {
    let schema = Schema::new(vec![field(0,input.clone())]).unwrap();
    let argument = field(0,declared).expression();
    let mut aggregate = AggregateExpr { field: field(1,LogicalType::Null),function,argument: Some(argument),distinct: false,filter,order_by: vec![] };
    aggregate.field.data_type = super::super::reduction::aggregate_types(&aggregate,input,true,EmissionMode::Execution).unwrap().output_type().clone();
    cursor(execution,schema,pages.into_iter().map(|page|page.into_iter().map(|value|vec![value]).collect()).collect(),vec![],vec![aggregate],None).0
}
async fn primitive_result(mut cursor: AggregateCursor<TestExecution>) -> Value {
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert!(cursor.next_batch().await.unwrap().is_none());
    page.columns[0].value(0).unwrap()
}

#[test]
fn aggregate_input_inline_extrema_and_boolean_fit_in_reserved_group_state() {
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let mut inputs = Vec::new();
    for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
        for timezone in [None, Some("America/New_York".to_owned())] {
            let value = |value| Value::timestamp(value, unit, timezone.clone()).unwrap();
            let (lo, hi) = if timezone.is_none() && unit == TimeUnit::Second {
                (-31_557_014_135_596_800, 31_556_889_832_780_799)
            } else {
                (i64::MIN, i64::MAX)
            };
            inputs.push((value(lo), value(hi)));
        }
        let bit_width = if unit < TimeUnit::Microsecond { 32 } else { 64 };
        inputs.push((Value::Time { value: 1, unit, bit_width }, Value::Time { value: 2, unit, bit_width }));
        inputs.push((Value::Duration { value: -9, unit }, Value::Duration { value: 9, unit }));
    }
    inputs.push((Value::Bool(false), Value::Bool(true)));
    inputs.extend([
        (Value::I8(-2), Value::I8(3)),
        (Value::I16(-234), Value::I16(901)),
        (Value::I32(-132_999), Value::I32(267_444)),
        (Value::I64(i64::MIN), Value::I64(i64::MAX)),
        (Value::F32(-9.5), Value::F32(0.0)),
        (Value::F64(-1.5), Value::F64(19.25)),
        (Value::DateDay(i32::MIN), Value::DateDay(i32::MAX)),
        (Value::DateMilli(-1), Value::DateMilli(4)),
        (Value::Decimal(decimal128_value(9_007_199_254_740_992, 20, 2).unwrap()),
            Value::Decimal(decimal128_value(9_007_199_254_740_993, 20, 2).unwrap())),
    ]);
    for (lesser, greater) in inputs {
        let input = lesser.logical_type().maybe();
        let functions = if matches!(lesser, Value::Bool(_)) {
            [AggregateFunction::Every, AggregateFunction::Any]
        } else {
            [AggregateFunction::Min, AggregateFunction::Max]
        };
        let arrow_field = Arc::new(rtdb_columnar::to_field("c0", &input).unwrap());
        let array = rtdb_columnar::copy_array(&input, &[greater.clone(), Value::Null, lesser.clone()]).unwrap();
        let picks = Arc::new(vec![(0, 2), (1, 0), (0, 0), (0, 1), (0, 2)]);
        let selected = SelectedColumn::new(vec![Some((array, arrow_field, Some(input.clone()), None)), None], picks);
        let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 5, memory.reserve(4096).unwrap()).unwrap();
        let page = Rows::columns(&batch, &[0], BatchShape::Projected, &execution.context).unwrap();
        let scope = execution.scope().unwrap();
        for (function, expected) in functions.into_iter().zip([lesser.clone(), greater.clone()]) {
            let aggregate = AggregateExpr {
                field: field(1, input.clone()), function,
                argument: Some(field(0, input.clone()).expression()), distinct: false, filter: None, order_by: vec![],
            };
            let types = super::super::reduction::aggregate_types(&aggregate, input.clone(), false, EmissionMode::Execution).unwrap();
            let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
            states.ensure(3).unwrap();
            let pressure = memory.reserve(memory.available_bytes()).unwrap();
            states.aggregate(page, GroupMapping::Grouped(&[0, 1, 0, 1, 2]), |row| row != 4,
                3, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone).unwrap();
            drop(pressure);
            assert_eq!(states.values[0].finish(&aggregate, types.output_type(), &scope).unwrap(), expected);
            for state in &states.values[1..] {
                assert_eq!(state.finish(&aggregate, types.output_type(), &scope).unwrap(), Value::Null);
            }
        }
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[test]
fn numeric_winner_keeps_nan_bits_and_signed_zero_across_input_routes() {
    let execution = execution(8);
    let output = LogicalType::Scalar(ScalarType::F64).maybe();
    let first_nan = f64::from_bits(0x7ff8_0000_0000_1000);
    let next_nan = f64::from_bits(0xfff8_0000_0000_2000);
    for (minimum, typed, generic, expected) in [
        (false, first_nan, next_nan, first_nan),
        (false, -0.0, 0.0, 0.0),
        (true, 0.0, -0.0, -0.0),
        (true, first_nan, 44.0, 44.0),
    ] {
        let mut state = ScalarAccumulator::default();
        state.numeric_extremum(NumericCell::Float64(typed), &output, minimum).unwrap();
        state.scalar_extremum(&Value::F64(generic), &output, minimum, &execution.context.timezone, &execution.context.memory, &execution.context.memory).unwrap();
        let ScalarState::F64(winner) = state.accumulator else { panic!("Expected an inline numeric winner"); };
        assert_eq!(winner.to_bits(), expected.to_bits());
    }
}

#[test]
fn an_extremum_over_zeros_and_mixed_numbers_reads_no_row_order() {
    let execution = execution(8);
    let extremum = |output: ScalarType, values: &[Value], minimum: bool| {
        let output = LogicalType::Scalar(output).maybe();
        let mut state = ScalarAccumulator::default();
        for value in values {
            state.scalar_extremum(value, &output, minimum, &execution.context.timezone, &execution.context.memory, &execution.context.memory).unwrap();
        }
        match state.accumulator {
            ScalarState::F64(value) => value.to_bits(),
            ScalarState::F32(value) => u64::from(value.to_bits()),
            ScalarState::Retained(Value::F16(bits), _) => u64::from(bits),
            _ => panic!("Expected a float"),
        }
    };
    const PAST: i64 = (1 << 53) + 1;
    for (output, values, minimum, expected) in [
        // A half float is no numeric cell, so it takes the path of the other values.
        (ScalarType::F16, [Value::F16(1 << 15), Value::F16(0)], true, 1 << 15),
        (ScalarType::F16, [Value::F16(1 << 15), Value::F16(0)], false, 0),
        (ScalarType::F32, [Value::F32(-0.0), Value::F32(0.0)], true, 1 << 31),
        (ScalarType::F64, [Value::I64(0), Value::F64(-0.0)], true, (-0.0_f64).to_bits()),
        (ScalarType::F64, [Value::I64(0), Value::F64(-0.0)], false, 0.0_f64.to_bits()),
        (ScalarType::F64, [Value::I64(PAST), Value::F64((PAST - 1) as f64)], false, (PAST as f64).to_bits()),
        (ScalarType::F64, [Value::I64(PAST), Value::F64((PAST + 1) as f64)], true, (PAST as f64).to_bits()),
    ] {
        let mut values = values.to_vec();
        for _ in 0..2 {
            assert_eq!(extremum(output.clone(), &values, minimum), expected, "{values:?}, minimum {minimum}");
            values.reverse();
        }
    }
}

#[test]
fn signed_extrema_widen_arrow_operands_and_validate_reached_narrowing() {
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let narrow = LogicalType::Scalar(ScalarType::I16);
    let wide = LogicalType::Scalar(ScalarType::I64).maybe();
    let input = narrow.join(&wide);
    let source = |ty, values: &[Value]| {
        let field = Arc::new(rtdb_columnar::to_field("c0", &ty).unwrap());
        let array = rtdb_columnar::copy_array(&ty, values).unwrap();
        Some((array, field, Some(ty), None))
    };
    let selected = SelectedColumn::new(vec![
        source(narrow.clone(), &[Value::I16(i16::MAX), Value::I16(-9)]),
        source(wide.clone(), &[Value::I64(i64::MIN), Value::Null]),
    ], Arc::new(vec![(0, 0), (1, 0), (0, 1), (1, 1)]));
    let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 4, memory.reserve(4096).unwrap()).unwrap();
    let page = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
    let aggregate = |function, ty: LogicalType| AggregateExpr {
        field: field(1, ty.clone().maybe()), function, argument: Some(field(0, ty).expression()),
        distinct: false, filter: None, order_by: vec![],
    };
    let scope = execution.scope().unwrap();
    for (function, expected) in [(AggregateFunction::Min, i64::MIN), (AggregateFunction::Max, i64::from(i16::MAX))] {
        let extrema = aggregate(function, input.clone());
        let types = super::super::reduction::aggregate_types(&extrema, input.clone(), false, EmissionMode::Execution).unwrap();
        assert_eq!(types.output_type(), &wide);
        let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
        states.ensure(3).unwrap();
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        states.aggregate(page, GroupMapping::Grouped(&[0, 0, 1, 2]), |_| true,
            3, Some(0), &extrema, &types, &scope, &execution.context, &execution.context.timezone).unwrap();
        drop(pressure);
        let (column, _charge) = finish_scalar_results(&states.values, &extrema.function, &field(1, wide.clone()), &execution)
            .unwrap();
        assert_eq!(column.value(0).unwrap(), Value::I64(expected));
        assert_eq!(column.value(1).unwrap(), Value::I64(-9));
        assert_eq!(column.value(2).unwrap(), Value::Null);
    }

    let maximum = aggregate(AggregateFunction::Max, narrow.clone());
    let max_types = super::super::reduction::aggregate_types(&maximum, input.clone(), true, EmissionMode::Execution).unwrap();
    let mut narrowed_max = ScalarGroups::new(&execution.context.memory).unwrap();
    narrowed_max.aggregate(page, GroupMapping::Global(4), |_| true, 1,
        Some(0), &maximum, &max_types, &scope, &execution.context, &execution.context.timezone).unwrap();
    let (column, _charge) = finish_scalar_results(&narrowed_max.values, &maximum.function, &field(1, narrow.clone().maybe()), &execution).unwrap();
    assert_eq!(column.value(0).unwrap(), Value::I16(i16::MAX));

    let minimum = aggregate(AggregateFunction::Min, narrow.clone());
    let min_types = super::super::reduction::aggregate_types(&minimum, input, true, EmissionMode::Execution).unwrap();
    let mut narrowed_min = ScalarGroups::new(&execution.context.memory).unwrap();
    narrowed_min.aggregate(page, GroupMapping::Global(4), |_| true, 1,
        Some(0), &minimum, &min_types, &scope, &execution.context, &execution.context.timezone).unwrap();
    let error = finish_scalar_results(&narrowed_min.values, &minimum.function, &field(1, narrow.maybe()), &execution).err().unwrap();
    assert_eq!(error.code.name, "rtdb.lang/overflow-error");
    drop((narrowed_max, narrowed_min, column, _charge, scope, batch));
    assert_eq!(memory.used_bytes(), baseline);
}

#[test]
fn date64_extremum_keeps_the_first_tick_on_a_calendar_day() {
    let execution = execution(8);
    let output = field(0, LogicalType::Scalar(ScalarType::DateMilli).maybe());
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(2).unwrap();
    states.values[0].date_extremum(-1, true, true);
    states.values[0].scalar_extremum(&Value::DateMilli(-3), &output.data_type, true, &execution.context.timezone, &execution.context.memory, &execution.context.memory).unwrap();
    let (column, _charge) = finish_scalar_results(&states.values, &AggregateFunction::Min, &output, &execution).unwrap();
    assert_eq!(column.value(0).unwrap(), Value::DateMilli(-1));
    assert_eq!(column.value(1).unwrap(), Value::Null);
}

#[test]
fn time32_extremum_checks_winning_ticks_at_publication() {
    let execution = execution(8);
    let output = field(0, LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Millisecond, bit_width: 32 }).maybe());
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    states.values[0].temporal_extremum(i64::from(i32::MAX) + 1, false).unwrap();
    let error = finish_scalar_results(&states.values, &AggregateFunction::Max, &output, &execution).err().unwrap();
    assert_eq!(error.code.name, "rtdb/time-overflow");
    assert!(error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::NumericValueOutOfRange)));
}

fn doubles(inputs: &[Option<super::super::NumericCell>]) -> Vec<Option<f64>> {
    inputs.iter().map(|input| input.map(super::super::NumericCell::as_f64)).collect()
}

#[test]
fn variance_and_average_read_nullable_numeric_runs() {
    use arrow_array::{Int16Array, Int64Array, RunArray};
    let execution = execution(8);
    let memory = &execution.context.memory;
    let input = LogicalType::Scalar(ScalarType::I64).maybe();
    let array = RunArray::<Int16Type>::try_new(
        &Int16Array::from(vec![2, 3, 5]), &Int64Array::from(vec![Some(5), None, Some(2)]),
    ).unwrap();
    let field = Arc::new(ArrowField::new("c0", array.data_type().clone(), false));
    let batch = ColumnBatch::settled(vec![Column::Arrow { array: Arc::new(array), field, logical: None }], 5, memory.reserve(4096).unwrap()).unwrap();
    let rows = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
    let scope = execution.scope().unwrap();
    assert_eq!(rows.value(2, Some(0)).unwrap().as_ref(), &Value::Null);
    assert_eq!(doubles(&variance_inputs(rows, Some(0), &input, &scope, &execution.context).unwrap()), vec![Some(5.0), Some(5.0), None, Some(2.0), Some(2.0)]);
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    let mask = [true, true, true, false, true];
    let output = LogicalType::Scalar(ScalarType::F64);
    let factory = SumFactory::new(&input, &output).unwrap();
    states.sum_page(rows, GroupMapping::Global(5), |row| mask[row], Some(0), &factory, &execution.context).unwrap();
    states.count_page(rows, GroupMapping::Global(5), |row| mask[row], Some(0), &execution.context).unwrap();
    assert_eq!(states.values[0].average_double(), Some(4.0));
}

#[test]
fn variance_and_count_read_active_numeric_union_cells() {
    use arrow_array::{Int64Array, NullArray, UInt64Array, UnionArray};
    use arrow_schema::UnionFields;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let fields = UnionFields::try_new([3, 6, 9], [
        ArrowField::new("i64", DataType::Int64, true),
        ArrowField::new("u64", DataType::UInt64, false),
        ArrowField::new("null", DataType::Null, true),
    ]).unwrap();
    let array = UnionArray::try_new(fields, vec![3_i8, 6, 9, 3].into(), Some(vec![0_i32, 0, 0, 1].into()), vec![
        Arc::new(Int64Array::from(vec![Some(-4), None])),
        Arc::new(UInt64Array::from(vec![u64::MAX])),
        Arc::new(NullArray::new(1)),
    ]).unwrap();
    let len = array.len();
    let field = Arc::new(ArrowField::new("c0", array.data_type().clone(), false));
    let input = rtdb_columnar::execution_field_type(&field).unwrap();
    assert_eq!(input, LogicalType::Scalar(ScalarType::I64).maybe());
    let batch = ColumnBatch::settled(vec![Column::Arrow { array: Arc::new(array), field, logical: None }],
        len, memory.reserve(4096).unwrap()).unwrap();
    let page = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
    let scope = execution.scope().unwrap();
    let scratch = len * size_of::<Option<super::super::NumericCell>>() + 256;
    let pressure = memory.reserve(memory.available_bytes() - scratch).unwrap();
    let inputs = variance_inputs(page, Some(0), &input, &scope, &execution.context).unwrap();
    assert_eq!(doubles(&inputs), [Some(-4.0), Some(-1.0), None, None]);
    let present = [true, true, false, false];
    for (row, expected) in present.into_iter().enumerate() {
        assert_eq!(count_is_present(page, row, Some(0)).unwrap(), expected);
    }
    drop((inputs, pressure, scope));

    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    let output = LogicalType::Scalar(ScalarType::F64);
    let factory = SumFactory::new(&input, &output).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - 4096).unwrap();
    let selected = |row| row != 0;
    states.sum_page(page, GroupMapping::Global(len), selected, Some(0), &factory, &execution.context).unwrap();
    states.count_page(page, GroupMapping::Global(len), selected, Some(0), &execution.context).unwrap();
    assert_eq!(states.values[0].average_double(), Some(-1.0));
    drop((pressure, states, batch));
    assert_eq!(memory.used_bytes(), baseline);
}

#[test]
fn byte_extremum_result_owns_the_winners_and_keeps_empty_groups_null() {
    let execution = execution(8);
    let context = &execution.context;
    let baseline = context.memory.used_bytes();
    for winner in [
        Value::Utf8(String::new()), Value::Binary(Vec::new()),
        Value::Utf8("winner".repeat(1024)), Value::Binary(vec![0xff; 8192]),
        Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("")),
        Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(":ns/é".repeat(1024))),
    ] {
        let field = field(0, winner.logical_type().maybe());
        let (column, charge) = {
            let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
            states.ensure(2).unwrap();
            states.values[1].accumulator = ScalarState::retain(winner.clone(), &context.memory).unwrap();
            finish_scalar_results(&states.values, &AggregateFunction::Max, &field, &execution).unwrap()
        };
        let batch = ColumnBatch::settled(vec![], 2, context.memory.reserve(256).unwrap()).unwrap();
        let mut batch = batch;
        batch.append_column(column, charge, &context.memory).unwrap();
        assert_eq!(batch.columns[0].value(0).unwrap(), Value::Null);
        assert_eq!(batch.columns[0].value(1).unwrap(), winner);
        drop(batch);
        assert_eq!(context.memory.used_bytes(), baseline);
    }
}

#[test]
fn byte_extrema_without_winners_emit_nullable_arrow_null() {
    let execution = execution(8);
    let context = &execution.context;
    let memory = &context.memory;
    let baseline = memory.used_bytes();
    for (ty, len) in [(ScalarType::Utf8, 3), (ScalarType::Binary, 3), (ScalarType::Keyword, 3), (ScalarType::Keyword, 0)] {
        let field = field(0, LogicalType::Scalar(ty).maybe());
        let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
        states.ensure(len).unwrap();
        let (expected, reference_charge) = rtdb_columnar::pack_evaluated_column(&vec![Value::Null; len], memory).unwrap();
        let Column::Arrow { field: expected_field, .. } = expected else { panic!("Expected nullable Arrow Null"); };
        let pressure = memory.reserve(memory.available_bytes() - 512).unwrap();
        let (result, charge) = finish_scalar_results(&states.values, &AggregateFunction::Min, &field, &execution).unwrap();
        drop((pressure, states));
        let Column::Arrow { array, field, logical } = &result else { panic!("Expected nullable Arrow Null"); };
        assert_eq!(field, &expected_field);
        assert_eq!(array.data_type(), &DataType::Null);
        assert_eq!(logical.as_ref(), Some(&LogicalType::Null));
        assert_eq!(array.len(), len);
        for row in 0..len {
            assert_eq!(result.value(row).unwrap(), Value::Null);
        }
        drop((result, charge, expected_field, reference_charge));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[test]
fn a_duration_average_skips_a_null_in_a_gathered_column() {
    use rtdb_columnar::SelectedColumn;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    {
        let input = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second)).maybe();
        let output = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond)).maybe();
        let aggregate = AggregateExpr {
            field: field(1, output.clone()), function: AggregateFunction::Average,
            argument: Some(field(0, output.clone()).expression()), distinct: false, filter: None, order_by: vec![],
        };
        let types = super::super::reduction::aggregate_types(&aggregate, input.clone(), true, EmissionMode::Execution).unwrap();
        let arrow_field = Arc::new(rtdb_columnar::to_field("c0", &input).unwrap());
        let array = Arc::new(arrow_array::DurationSecondArray::from(vec![5]));
        let millis_field = Arc::new(rtdb_columnar::to_field("c0", &output).unwrap());
        let millis = Arc::new(arrow_array::DurationMillisecondArray::from(vec![3000]));
        let selected = SelectedColumn::new(vec![Some((array, arrow_field, None, None)), None, Some((millis, millis_field, None, None))],
            Arc::new(vec![(0, 0), (1, 0), (2, 0)]));
        let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 3, memory.reserve(4096).unwrap()).unwrap();
        let page = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
        let scope = execution.scope().unwrap();
        for selected in [false, true] {
            let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
            states.ensure(1).unwrap();
            let pressure = memory.reserve(memory.available_bytes() - 4096).unwrap();
            let result = states.aggregate(page, GroupMapping::Global(3), |row| row != 1 || selected, 1,
                Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone);
            drop(pressure);
            result.unwrap();
            let state = &states.values[0];
            assert_eq!(state.count, 2);
            assert_eq!(state.finish(&aggregate, &output, &scope).unwrap(),
                Value::Duration { value: 4000, unit: TimeUnit::Millisecond });
        }
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[test]
fn decimal_average_reads_the_annotated_scale_before_rounding_to_double() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let decimal = decimal128_value(-123, 20, 400).unwrap();
    assert_eq!(rtdb_lang::decimal_to_f64(&decimal), 0.0);
    let values = [Value::Decimal(decimal), Value::Null];
    let input = values[0].logical_type().maybe();
    let arrow_field = Arc::new(rtdb_columnar::to_field("c0", &input).unwrap());
    let array = rtdb_columnar::copy_array(&input, &values).unwrap();
    let batch = ColumnBatch::settled(vec![Column::Arrow { array, field: arrow_field, logical: Some(input.clone()) }],
        2, memory.reserve(4096).unwrap()).unwrap();
    let rows = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    let output = LogicalType::Scalar(ScalarType::F64);
    let factory = SumFactory::new(&input, &output).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - 4096 - size_of::<rtdb_storage_encoding::exact_sum::ExactSum>()).unwrap();
    states.sum_page(rows, GroupMapping::Global(2), |_| true, Some(0), &factory, &execution.context).unwrap();
    drop(pressure);
    states.count_page(rows, GroupMapping::Global(2), |_| true, Some(0), &execution.context).unwrap();
    assert_eq!(states.values[0].average_double().unwrap().to_bits(), 0.0f64.to_bits());
}

#[test]
fn decimal_sum_to_f32_rounds_once_at_the_logical_scale() {
    use arrow_buffer::i256;
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let midpoint = (1i128 << 54) + (1i128 << 30);
    let negative = i256::from_i128(-midpoint - 1).wrapping_mul(i256::from_i128(10).wrapping_pow(40));
    let upper = ((1u64 << 54) + (1u64 << 31)) as f32;
    for (decimal, expected) in [
        (decimal128_value(midpoint + 1, 20, 0).unwrap(), upper),
        (rtdb_storage_encoding::decimal_text::DecimalValue::new(negative.to_be_bytes().to_vec(), 60, 40, 256).unwrap(), -upper),
        (decimal128_value(-123, 20, 400).unwrap(), -0.0),
    ] {
        let scalar = vector_float(&Value::Decimal(decimal.clone())).unwrap();
        assert_eq!(scalar.to_bits(), expected.to_bits());
        let values = [Value::Decimal(decimal), Value::Null, Value::Null];
        let input = values[0].logical_type().maybe();
        let field = Arc::new(rtdb_columnar::to_field("c0", &input).unwrap());
        let array = rtdb_columnar::copy_array(&input, &values).unwrap();
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(input.clone()) }],
            values.len(), memory.reserve(4096).unwrap()).unwrap();
        let rows = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
        let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
        states.ensure(2).unwrap();
        let output = LogicalType::Scalar(ScalarType::F32);
        let factory = SumFactory::new(&input, &output).unwrap();
        let pressure = memory.reserve(memory.available_bytes() - 4096 - size_of::<rtdb_storage_encoding::exact_sum::ExactSum>()).unwrap();
        states.sum_page(rows, GroupMapping::Grouped(&[0, 0, 1]), |_| true, Some(0), &factory, &execution.context).unwrap();
        drop(pressure);
        let ScalarState::Linear(sum, _) = &states.values[0].accumulator else { panic!("Expected a linear sum"); };
        let Total::Float(value) = sum.total() else { panic!("Expected a floating sum"); };
        // A negative zero input sums to the exact zero, which is positive.
        assert_eq!((value as f32).to_bits(), if expected == 0.0 { 0 } else { expected.to_bits() });
        assert!(matches!(states.values[1].accumulator, ScalarState::Empty));
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn mixed_decimal_float_sum_rounds_each_input_to_binary32_and_sums_exactly() {
    let execution = execution(8);
    let midpoint = (1i128 << 54) + (1i128 << 30);
    let positive = Value::Decimal(decimal128_value(midpoint + 1, 20, 0).unwrap());
    let negative = Value::F32(-(((1u64 << 54) + (1u64 << 31)) as f32));
    let input = positive.logical_type().join(&negative.logical_type()).maybe();
    let cursor = primitive_cursor(&execution, AggregateFunction::Sum, input.clone(), input,
        vec![vec![negative, Value::Null, positive, Value::F32(1.0)]], None);
    // Decimal + F32 promotes to F64 under `common_type`.
    assert_eq!(primitive_result(cursor).await, Value::F64(-1_073_741_823.0));
}

#[tokio::test]
async fn mixed_numeric_average_preserves_input_order_and_counts_nonnull_values() {
    let execution = execution(8);
    let decimal = Value::Decimal(decimal128_value(-100_000_000_000_000_000, 20, 1).unwrap());
    let integer = Value::I64(10_000_000_000_000_000);
    let ty = decimal.logical_type().join(&integer.logical_type()).maybe();
    let result = primitive_cursor(&execution, AggregateFunction::Average, ty.clone(), ty,
        vec![vec![integer, decimal, Value::I64(3), Value::Null]], None);
    assert_eq!(primitive_result(result).await, Value::F64(1.0));
}

#[test]
fn duration_average_skips_a_null_in_an_admitted_union() {
    use rtdb_columnar::SelectedColumn;
    let execution = execution(8);
    let memory = &execution.context.memory;
    let seconds = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second));
    let millis = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond));
    let input = seconds.join(&millis).maybe();
    let sources = vec![
        Some((
            Arc::new(arrow_array::DurationSecondArray::from(vec![2])) as arrow_array::ArrayRef,
            Arc::new(rtdb_columnar::to_field("c0", &seconds).unwrap()), None, None,
        )),
        Some((
            Arc::new(arrow_array::DurationMillisecondArray::from(vec![9])) as arrow_array::ArrayRef,
            Arc::new(rtdb_columnar::to_field("c0", &millis).unwrap()), None, None,
        )),
        None,
    ];
    let selected = SelectedColumn::new(sources, Arc::new(vec![(0, 0), (2, 0), (1, 0)]));
    let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 3, memory.reserve(4096).unwrap()).unwrap();
    let rows = Rows::columns(&batch, &[0], BatchShape::Native, &execution.context).unwrap();
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    let factory = SumFactory::new(&input, &millis).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - 4096).unwrap();
    states.sum_page(rows, GroupMapping::Global(3), |_| true, Some(0), &factory, &execution.context).unwrap();
    states.count_page(rows, GroupMapping::Global(3), |_| true, Some(0), &execution.context).unwrap();
    drop(pressure);
    assert!(matches!(states.values[0].accumulator, ScalarState::Duration(sum, TimeUnit::Millisecond) if sum.integer() == Some(2009)));
    assert_eq!(states.values[0].count, 2);
}

#[tokio::test]
async fn aggregate_input_timestamp_extremum_keeps_units_and_casts_each_reached_value() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let timestamp = |value, unit, zone: &str| Value::instant(value, unit, zone.to_owned());
    let initial = timestamp(10, TimeUnit::Microsecond, "Z");
    let coarse = timestamp(-2, TimeUnit::Second, "America/New_York");
    let overflow = timestamp(i64::MAX, TimeUnit::Second, "America/New_York");
    let declared = initial.logical_type().join(&coarse.logical_type()).maybe();
    for (later, arrow) in [(coarse.clone(), false), (overflow.clone(), false), (coarse, true), (overflow.clone(), true)] {
        let ty = initial.logical_type();
        let first = ColumnBatch::settled(vec![Column::Arrow {
            array: rtdb_columnar::copy_array(&ty, std::slice::from_ref(&initial)).unwrap(),
            field: Arc::new(rtdb_columnar::to_field("c0", &ty).unwrap()), logical: Some(ty),
        }], 1, memory.reserve(4096).unwrap()).unwrap();
        let is_overflow = later == overflow;
        let column = if arrow {
            let ty = later.logical_type();
            Column::Arrow {
                array: rtdb_columnar::copy_array(&ty, std::slice::from_ref(&later)).unwrap(),
                field: Arc::new(rtdb_columnar::to_field("c0", &ty).unwrap()), logical: Some(ty),
            }
        } else {
            rtdb_columnar::pack_evaluated_column(std::slice::from_ref(&later), memory).unwrap().0
        };
        let second = ColumnBatch::settled(vec![column], 1, memory.reserve(4096).unwrap()).unwrap();
        let mut cursor = primitive_cursor(&execution, AggregateFunction::Min, declared.clone(), declared.clone(), vec![], None);
        cursor.input = Some(BatchInput { batches: Box::new(Pages([first, second].into())), shape: BatchShape::Projected });
        if is_overflow {
            assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/overflow-error");
        } else {
            assert_eq!(primitive_result(cursor).await, timestamp(-2_000_000, TimeUnit::Microsecond, "Z"));
        }
    }
    assert_eq!(memory.used_bytes(), baseline);
}

async fn page_extremum(execution: &TestExecution, function: AggregateFunction, ty: &LogicalType, column: Column, len: usize) -> Result<Value> {
    let batch = ColumnBatch::settled(vec![column], len, execution.context.memory.reserve(4096).unwrap()).unwrap();
    let mut cursor = primitive_cursor(execution, function, ty.clone(), ty.clone(), vec![], None);
    cursor.input = Some(BatchInput { batches: Box::new(Pages([batch].into())), shape: BatchShape::Projected });
    let page = cursor.next_batch().await?.expect("A global extremum emits a page");
    page.columns[0].value(0)
}

#[tokio::test]
async fn temporal_extrema_read_dense_union_ticks_like_the_scalar_path() {
    use arrow_array::{DurationMillisecondArray, DurationSecondArray, NullArray, TimestampMicrosecondArray, TimestampSecondArray};
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let zoned = |unit, zone: &str| LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(zone.into()) });
    let timestamp = |value, unit, zone: &str| Value::instant(value, unit, zone);
    let timestamps = [zoned(TimeUnit::Microsecond, "Z"), zoned(TimeUnit::Second, "America/New_York"), LogicalType::Null];
    let timestamp_union = || dense_union_column("c0", &timestamps, vec![
        Arc::new(TimestampMicrosecondArray::from(vec![10]).with_timezone("Z")),
        Arc::new(TimestampSecondArray::from(vec![-2, 5]).with_timezone("America/New_York")),
        Arc::new(NullArray::new(1)),
    ], vec![0, 1, 2, 1], vec![0, 0, 0, 1]);
    let timestamp_values = || rtdb_columnar::pack_evaluated_column(&[
        timestamp(10, TimeUnit::Microsecond, "Z"), timestamp(-2, TimeUnit::Second, "America/New_York"),
        Value::Null, timestamp(5, TimeUnit::Second, "America/New_York"),
    ], &execution.context.memory).unwrap().0;
    let duration = |value, unit| Value::Duration { value, unit };
    let durations = [
        LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second)),
        LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond)), LogicalType::Null,
    ];
    let duration_union = || dense_union_column("c0", &durations, vec![
        Arc::new(DurationSecondArray::from(vec![2])),
        Arc::new(DurationMillisecondArray::from(vec![2500, -9])),
        Arc::new(NullArray::new(1)),
    ], vec![0, 2, 1, 1], vec![0, 0, 0, 1]);
    let duration_values = || rtdb_columnar::pack_evaluated_column(&[
        duration(2, TimeUnit::Second), Value::Null, duration(2500, TimeUnit::Millisecond), duration(-9, TimeUnit::Millisecond),
    ], &execution.context.memory).unwrap().0;
    let cases: [(&[LogicalType], &dyn Fn() -> Column, &dyn Fn() -> Column, Value, Value); 2] = [
        (&timestamps, &timestamp_union, &timestamp_values,
            timestamp(-2_000_000, TimeUnit::Microsecond, "Z"), timestamp(5_000_000, TimeUnit::Microsecond, "Z")),
        (&durations, &duration_union, &duration_values,
            duration(-9, TimeUnit::Millisecond), duration(2500, TimeUnit::Millisecond)),
    ];
    for (legs, union, values, min, max) in cases {
        let ty = LogicalType::from_legs(legs.iter().cloned());
        for (function, expected) in [(AggregateFunction::Min, min), (AggregateFunction::Max, max)] {
            let ticks = page_extremum(&execution, function.clone(), &ty, union(), 4).await.unwrap();
            let evaluated = page_extremum(&execution, function, &ty, values(), 4).await.unwrap();
            assert_eq!(ticks, expected);
            assert_eq!(evaluated, expected);
        }
    }
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn temporal_union_extrema_raise_the_scalar_cast_overflow() {
    use arrow_array::{TimestampMicrosecondArray, TimestampSecondArray};
    let execution = execution(8);
    let baseline = execution.context.memory.used_bytes();
    let zoned = |unit, zone: &str| LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(zone.into()) });
    let legs = [zoned(TimeUnit::Microsecond, "Z"), zoned(TimeUnit::Second, "America/New_York")];
    let ty = LogicalType::from_legs(legs.clone());
    let union = dense_union_column("c0", &legs, vec![
        Arc::new(TimestampMicrosecondArray::from(vec![10]).with_timezone("Z")),
        Arc::new(TimestampSecondArray::from(vec![i64::MAX]).with_timezone("America/New_York")),
    ], vec![0, 1], vec![0, 0]);
    let (values, _) = rtdb_columnar::pack_evaluated_column(&[
        Value::instant(10, TimeUnit::Microsecond, "Z"),
        Value::instant(i64::MAX, TimeUnit::Second, "America/New_York"),
    ], &execution.context.memory).unwrap();
    for column in [union, values] {
        let error = page_extremum(&execution, AggregateFunction::Min, &ty, column, 2).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.lang/overflow-error");
    }
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn aggregate_input_binary_extrema_compare_unsigned_bytes_across_pages() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Binary).maybe();
    for (function, expected) in [(AggregateFunction::Min, vec![0x7f]), (AggregateFunction::Max, vec![0xff, 0x01])] {
        let (first_col, first_charge) = rtdb_columnar::pack_evaluated_column(&[Value::Binary(vec![0xff])], memory).unwrap();
        let first = ColumnBatch::settled(vec![first_col], 1, first_charge).unwrap();
        let values = [Value::Binary(vec![0x7f]), Value::Null, Value::Binary(vec![0xff, 0x01])];
        let second = ColumnBatch::settled(vec![Column::Arrow {
            array: rtdb_columnar::copy_array(&ty, &values).unwrap(),
            field: Arc::new(rtdb_columnar::to_field("c0", &ty).unwrap()), logical: Some(ty.clone()),
        }], values.len(), memory.reserve(4096).unwrap()).unwrap();
        let mut cursor = primitive_cursor(&execution, function, ty.clone(), ty.clone(), vec![], None);
        cursor.input = Some(BatchInput { batches: Box::new(Pages([first, second].into())), shape: BatchShape::Native });
        assert_eq!(primitive_result(cursor).await, Value::Binary(expected));
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[test]
fn keyword_extrema_fund_winners_and_borrow_losing_and_equal_names() {
    use rtdb_columnar::SelectedColumn;
    use arrow_array::StringArray;

    let execution = execution(8);
    let context = &execution.context;
    let memory = &context.memory;
    let baseline = memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Keyword).maybe();
    let loser = "m".repeat(32 * 1024);
    let scope = execution.scope().unwrap();
    for (function, winner, replacement) in [
        (AggregateFunction::Min, ":ns/key", "!/ns"),
        (AggregateFunction::Max, "é/ns", "ω/ns"),
    ] {
        let source_field = Arc::new(rtdb_columnar::to_field("arg", &ty).unwrap());
        let array = Arc::new(StringArray::from(vec![Some(winner), Some(loser.as_str()), Some(winner), None, Some(replacement)]));
        let selected = SelectedColumn::new(vec![Some((array, source_field, Some(ty.clone()), None)), None],
            Arc::new(vec![(0, 0), (0, 1), (1, 0), (0, 2), (0, 3), (0, 4)]));
        let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 6, memory.reserve(1 << 17).unwrap()).unwrap();
        let page = Rows::columns(&batch, &[0], BatchShape::Native, context).unwrap();
        let aggregate = AggregateExpr {
            field: field(1, ty.clone()), function, argument: Some(field(0, ty.clone()).expression()),
            distinct: false, filter: None, order_by: vec![],
        };
        let types = super::super::reduction::aggregate_types(&aggregate, ty.clone(), false, EmissionMode::Execution).unwrap();
        let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
        states.ensure(2).unwrap();
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        let refused = memory.reserve(1).err().unwrap().code;
        let groups = GroupMapping::Grouped(&[0, 0, 1, 0, 1, 0]);
        assert_eq!(states.aggregate(page, groups, |_| true, 2, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone)
            .unwrap_err().code, refused);
        assert!(matches!(states.values[0].accumulator, ScalarState::Empty));
        drop(pressure);

        let winner = Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(winner));
        let winner_charge = winner.retained_bytes().unwrap() + 256;
        let pressure = memory.reserve(memory.available_bytes() - winner_charge).unwrap();
        states.aggregate(page, groups, |row| row != 5, 2, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone).unwrap();
        assert_eq!(memory.available_bytes(), 0);
        assert_eq!(states.aggregate(page, groups, |row| row == 5, 2, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone)
            .unwrap_err().code, refused);
        drop((pressure, batch));

        let (output, charge) = finish_scalar_results(&states.values, &aggregate.function, &aggregate.field, &execution).unwrap();
        drop(states);
        let (reference, reference_charge) = rtdb_columnar::pack_evaluated_column(&[winner.clone(), Value::Null], memory).unwrap();
        let (Column::Arrow { array, field, logical }, Column::Arrow { field: expected, logical: expected_type, .. }) =
            (&output, &reference) else { panic!("Expected Arrow keyword results"); };
        assert_eq!(field, expected);
        assert_eq!(logical, expected_type);
        assert_eq!(array.as_string::<i32>().value(0).as_bytes(), match &winner {
            Value::Keyword(winner) => winner.as_str().as_bytes(), _ => unreachable!(),
        });
        assert_eq!(output.value(0).unwrap(), winner);
        assert_eq!(output.value(1).unwrap(), Value::Null);
        drop((output, charge, reference, reference_charge));
    }
    drop(scope);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn keyword_extrema_keep_casted_and_tagged_spellings_across_pages() {
    use arrow_array::StringArray;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let keyword = LogicalType::Scalar(ScalarType::Keyword);
    let page = |ty: &LogicalType, text| {
        let array = Arc::new(StringArray::from(vec![text]));
        let field = Arc::new(rtdb_columnar::to_field("arg", ty).unwrap());
        ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], 1, memory.reserve(4096).unwrap()).unwrap()
    };
    for (function, expected) in [(AggregateFunction::Min, ":ns/z"), (AggregateFunction::Max, "ns/a")] {
        let mut cursor = primitive_cursor(&execution, function, keyword.clone(), keyword.clone(), vec![], None);
        let untagged = page(&LogicalType::Scalar(ScalarType::Utf8), ":ns/a");
        let tagged = page(&keyword, ":ns/z");
        cursor.input = Some(BatchInput { batches: Box::new(Pages([untagged, tagged].into())), shape: BatchShape::Native });

        let result = cursor.next_batch().await.unwrap().unwrap();
        assert!(cursor.next_batch().await.unwrap().is_none());
        let Column::Arrow { array, field, logical } = &result.columns[0] else { panic!("Expected an Arrow keyword"); };
        assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", &keyword).unwrap());
        assert_eq!(logical.as_ref(), Some(&keyword));
        assert_eq!(array.as_string::<i32>().value(0), expected);
        assert_eq!(result.columns[0].value(0).unwrap(), Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(expected)));
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn uri_extrema_compare_raw_spellings_and_validate_losing_inputs() {
    use arrow_array::StringArray;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let ty = LogicalType::Scalar(ScalarType::Uri);
    let valid = Value::Uri("https://example.test/./z".into());
    let other = Value::Uri("https://example.test/a".into());
    assert_eq!(
        rtdb_storage_encoding::order::compare_values(
            &valid,
            &other,
            rtdb_storage_encoding::order::Direction::ASC_NULLS_LAST,
            rtdb_storage_encoding::zone::ZoneId::utc(),
        )
        .unwrap(),
        std::cmp::Ordering::Less,
    );
    assert_eq!(primitive_result(primitive_cursor(&execution, AggregateFunction::Min, ty.clone(), ty.clone(),
        vec![vec![other, valid.clone()]], None)).await, valid);

    for (function, invalid) in [(AggregateFunction::Min, "z invalid"), (AggregateFunction::Max, " invalid")] {
        for filter in [None, Some(Expr::Literal(Value::Bool(false)))] {
            let field = Arc::new(rtdb_columnar::to_field("arg", &ty).unwrap());
            let array = Arc::new(StringArray::from(vec!["https://a/", invalid]));
            let expected = rtdb_columnar::read_value(&field, array.as_ref(), 1).unwrap_err();
            let batch = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(ty.clone()) }],
                2, memory.reserve(4096).unwrap()).unwrap();
            let mut cursor = primitive_cursor(&execution, function.clone(), ty.clone(), ty.clone(), vec![], filter);
            cursor.input = Some(BatchInput { batches: Box::new(Batches(Some(batch))), shape: BatchShape::Native });
            let error = cursor.next_batch().await.err().unwrap();
            assert_eq!(error.code, expected.code);
            assert_eq!(error.message, expected.message);
        }
    }
}

#[test]
fn uri_extrema_fund_replacements_and_borrow_losing_and_equal_spellings() {
    use arrow_array::StringArray;

    let execution = execution(8);
    let context = &execution.context;
    let memory = &context.memory;
    let baseline = memory.used_bytes();
    let scope = execution.scope().unwrap();
    let ty = LogicalType::Scalar(ScalarType::Uri).maybe();
    let loser = format!("https://example.test/{}", "m".repeat(32 * 1024));
    for (function, winner, replacement) in [
        (AggregateFunction::Min, "HTTP://EXAMPLE.test/%ab", "A:late"),
        (AggregateFunction::Max, "https://example.test/ω", "z:late"),
    ] {
        let array = Arc::new(StringArray::from(vec![Some(winner), Some(loser.as_str()), None, Some(winner), Some(replacement)]));
        let field_type = Arc::new(rtdb_columnar::to_field("arg", &ty).unwrap());
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field: field_type, logical: Some(ty.clone()) }],
            5, memory.reserve(1 << 17).unwrap()).unwrap();
        let page = Rows::columns(&batch, &[0], BatchShape::Native, context).unwrap();
        let aggregate = AggregateExpr {
            field: field(1, ty.clone()), function, argument: Some(field(0, ty.clone()).expression()),
            distinct: false, filter: None, order_by: vec![],
        };
        let types = super::super::reduction::aggregate_types(&aggregate, ty.clone(), false, EmissionMode::Execution).unwrap();
        let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
        states.ensure(1).unwrap();
        let winner = Value::Uri(winner.to_owned());
        let winner_charge = winner.retained_bytes().unwrap() + 256;
        let pressure = memory.reserve(memory.available_bytes() - winner_charge).unwrap();
        let groups = GroupMapping::Global(batch.len);
        states.aggregate(page, groups, |row| row < 4, 1, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone).unwrap();
        assert_eq!(memory.available_bytes(), 0);
        let refused = memory.reserve(1).err().unwrap().code;
        assert_eq!(states.aggregate(page, groups, |row| row == 4, 1, Some(0), &aggregate, &types, &scope, &execution.context, &execution.context.timezone)
            .unwrap_err().code, refused);
        drop((pressure, batch));
        assert_eq!(states.values[0].accumulator.retained(), Some(&winner));
    }
    drop(scope);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn uri_extrema_keep_utf8_casts_and_all_null_result_layout() {
    use arrow_array::StringArray;

    let execution = execution(8);
    let memory = &execution.context.memory;
    let ty = LogicalType::Scalar(ScalarType::Uri).maybe();
    let page = |ty: &LogicalType, text| {
        let array = Arc::new(StringArray::from(vec![text]));
        let field = Arc::new(rtdb_columnar::to_field("arg", ty).unwrap());
        ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], 1, memory.reserve(4096).unwrap()).unwrap()
    };
    let plain = LogicalType::Scalar(ScalarType::Utf8);
    let mut mixed = primitive_cursor(&execution, AggregateFunction::Min, ty.clone(), ty.clone(), vec![], None);
    mixed.input = Some(BatchInput { batches: Box::new(Pages([
        page(&ty, Some("https://example.test/z")),
        page(&plain, Some("HTTP://EXAMPLE.test/%ab")),
    ].into())), shape: BatchShape::Native });
    let result = mixed.next_batch().await.unwrap().unwrap();
    let Column::Arrow { field, logical, .. } = &result.columns[0] else { panic!("Expected tagged Arrow URI"); };
    assert_eq!(logical.as_ref(), Some(&LogicalType::Scalar(ScalarType::Uri)));
    assert!(!field.is_nullable());
    assert_eq!(result.columns[0].value(0).unwrap(), Value::Uri("HTTP://EXAMPLE.test/%ab".into()));

    let mut nulls = primitive_cursor(&execution, AggregateFunction::Max, ty.clone(), ty.clone(), vec![], None);
    nulls.input = Some(BatchInput { batches: Box::new(Batches(Some(page(&ty, None)))), shape: BatchShape::Native });
    let result = nulls.next_batch().await.unwrap().unwrap();
    let Column::Arrow { field, logical, .. } = &result.columns[0] else { panic!("Expected Arrow Null"); };
    assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", &LogicalType::Null).unwrap());
    assert_eq!(logical.as_ref(), Some(&LogicalType::Null));
    assert_eq!(result.columns[0].value(0).unwrap(), Value::Null);
}

#[tokio::test]
async fn grouped_uri_extrema_publish_tagged_winners_and_nulls_together() {
    let execution = execution(8);
    let ty = LogicalType::Scalar(ScalarType::Uri).maybe();
    let int = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new(vec![field(0, int.clone()), field(1, ty.clone())]).unwrap();
    let groups = vec![NamedExpr { field: field(2, int), expr: schema.fields()[0].expression() }];
    let aggregates = [AggregateFunction::Min, AggregateFunction::Max].into_iter().enumerate()
        .map(|(index, function)| AggregateExpr {
            field: field(3 + index as u32, ty.clone()), function,
            argument: Some(schema.fields()[1].expression()), distinct: false, filter: None, order_by: vec![],
        }).collect();
    let min = "HTTP://EXAMPLE.test/%ab";
    let max = "https://example.test/ω";
    let pages = vec![
        vec![vec![Value::I64(1), Value::Uri(max.into())], vec![Value::I64(2), Value::Null]],
        vec![vec![Value::I64(1), Value::Uri(min.into())], vec![Value::I64(3), Value::Uri(max.into())]],
    ];
    let (mut cursor, _) = cursor(&execution, schema, pages, groups, aggregates, None);
    let result = cursor.next_batch().await.unwrap().unwrap();
    let expected_field = rtdb_columnar::to_field("value", &ty).unwrap();
    for (column, first) in result.columns[1..].iter().zip([min, max]) {
        let Column::Arrow { array, field, logical } = column else { panic!("Expected a tagged Arrow URI column"); };
        assert_eq!(field.as_ref(), &expected_field);
        assert_eq!(logical.as_ref(), Some(&ty));
        assert_eq!(array.as_string::<i32>().iter().collect::<Vec<_>>(), [Some(first), None, Some(max)]);
    }
}

#[test]
fn uri_extrema_validate_unchecked_winners_at_publication() {
    let execution = execution(8);
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(1).unwrap();
    let text = "bad uri";
    states.values[0].byte_extremum(text.as_bytes(), true, &execution.context.memory, || Value::Uri(text.into())).unwrap();
    let expected = rtdb_storage_encoding::uri::UriParts::parse(text).unwrap_err();
    let field = field(0, LogicalType::Scalar(ScalarType::Uri));
    let error = finish_scalar_results(&states.values, &AggregateFunction::Min, &field, &execution).err().unwrap();
    assert_eq!(error.code, expected.code);
    assert_eq!(error.message, expected.message);
}

#[tokio::test]
async fn sum_factory_admits_complete_vectors_before_reading_the_mask() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let integer = LogicalType::Scalar(ScalarType::I64);
    for (declared,input,value,code) in [
        (integer.clone(),integer.join(&LogicalType::Scalar(ScalarType::Utf8)),Value::I64(3),"rtdb.query/sum-input"),
        (LogicalType::Scalar(ScalarType::I32),LogicalType::Scalar(ScalarType::F64),Value::F64(3.0),"rtdb.query/sum-input"),
        (LogicalType::Scalar(ScalarType::Decimal { precision: 32,scale: 0,bit_width: 128 }),integer.clone(),Value::I64(3),"rtdb.query/decimal-sum-input"),
        (integer.clone(),LogicalType::RunEndEncoded { width: rtdb_storage_encoding::logical::RunEndWidth::I32,value: Box::new(integer.clone()) },Value::I64(3),"rtdb.query/sum-input"),
        (LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second)),LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond)),Value::Duration { value: 1,unit: TimeUnit::Millisecond },"rtdb.query/sum-input"),
    ] {
        for pages in [vec![vec![value]],vec![vec![]]] {
            let mut cursor = primitive_cursor(&execution,AggregateFunction::Sum,declared.clone(),input.clone(),pages,Some(Expr::Literal(Value::Bool(false))));
            assert_eq!(cursor.next_batch().await.err().unwrap().code.name,code);drop(cursor);
            assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
        }
        assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Sum,declared,input,vec![],None)).await,Value::Null);
        assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[tokio::test]
async fn sum_narrows_once_and_rounds_the_exact_float_sum_once() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let mut narrowed = primitive_cursor(&execution,AggregateFunction::Sum,LogicalType::Scalar(ScalarType::I32),LogicalType::Scalar(ScalarType::I64),vec![vec![Value::I64(i64::MAX),Value::I64(2)]],None);
    assert_eq!(narrowed.next_batch().await.err().unwrap().code.name,"rtdb.lang/overflow-error");drop(narrowed);
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
    let near_midpoint = (1i64 << 54) + (1i64 << 30) + 1;
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Sum,LogicalType::Scalar(ScalarType::F32),LogicalType::Scalar(ScalarType::I64),vec![vec![Value::I64(near_midpoint)]],None)).await,Value::F32(((1u64 << 54) + (1u64 << 31)) as f32));
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Sum,LogicalType::Scalar(ScalarType::F32),LogicalType::Scalar(ScalarType::F32),vec![vec![Value::F32(16_777_216.0),Value::F32(1.0)],vec![Value::F32(-16_777_216.0)]],None)).await,Value::F32(1.0));
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[test]
fn primitive_group_sums_stay_exact_within_the_reserved_state() {
    let execution = execution(32);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let mut states = ScalarGroups::new(&execution.context.memory).unwrap();
    states.ensure(32).unwrap();
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    let output = LogicalType::Scalar(ScalarType::I64);

    for state in &mut states.values {
        state.add_numeric(NumericCell::Integer(i64::MAX), &output, memory).unwrap();
        state.add_numeric(NumericCell::Integer(1), &output, memory).unwrap();
        let ScalarState::Linear(sum, None) = &state.accumulator else { panic!("Expected an uncharged integer sum"); };
        assert_eq!(sum.total(), Total::Integer(i128::from(i64::MAX) + 1));
        state.add_numeric(NumericCell::Integer(-1), &output, memory).unwrap();
        let ScalarState::Linear(sum, None) = &state.accumulator else { panic!("Expected an uncharged integer sum"); };
        assert_eq!(sum.total(), Total::Integer(i128::from(i64::MAX)));
    }

    drop((pressure, states));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn integer_sums_keep_signed_intermediates_and_refuse_only_an_unrepresentable_result() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let (int32, int64) = (LogicalType::Scalar(ScalarType::I32), LogicalType::Scalar(ScalarType::I64));
    for (ty, pages, expected) in [
        (int32.clone(), vec![vec![Value::I32(i32::MAX), Value::I32(1)], vec![Value::I32(-1)]], Some(Value::I32(i32::MAX))),
        (int64.clone(), vec![vec![Value::I64(i64::MAX), Value::I64(1)], vec![Value::I64(-1)]], Some(Value::I64(i64::MAX))),
        (int32, vec![vec![Value::I32(i32::MAX)], vec![Value::I32(1)]], None),
        (int64, vec![vec![Value::I64(i64::MAX)], vec![Value::I64(1)]], None),
    ] {
        let mut cursor = primitive_cursor(&execution,AggregateFunction::Sum,ty.clone(),ty,pages,None);
        match expected {
            Some(expected) => assert_eq!(primitive_result(cursor).await, expected),
            None => {
                assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/overflow-error");
                drop(cursor);
            }
        }
        assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
    }
}

#[test]
fn decimal_and_duration_group_sums_fit_in_the_reserved_state() {
    let execution = execution(1024);
    let memory = &execution.context.memory;
    let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 1, scale: 0, bit_width: 128 });
    let duration = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond));
    let decimal_sum = SumFactory::new(&decimal, &decimal).unwrap();
    let duration_sum = SumFactory::new(&duration, &duration).unwrap();
    let nine = Value::Decimal(decimal128_value(9, 1, 0).unwrap());
    let millis = Value::Duration { value: i64::MAX, unit: TimeUnit::Millisecond };
    let mut decimals = ScalarGroups::new(&execution.context.memory).unwrap();
    let mut durations = ScalarGroups::new(&execution.context.memory).unwrap();
    decimals.ensure(1024).unwrap();
    durations.ensure(1024).unwrap();
    let _pressure = memory.reserve(memory.available_bytes()).unwrap();
    for (decimal, duration) in decimals.values.iter_mut().zip(&mut durations.values) {
        decimal_sum.add(decimal, &Value::Null, memory).unwrap();
        for _ in 0..2 {
            decimal_sum.add(decimal, &nine, memory).unwrap();
            duration_sum.add(duration, &millis, memory).unwrap();
        }
        assert!(matches!(decimal.accumulator, ScalarState::DecimalSum(sum) if sum.integer() == Some(18)));
        assert!(matches!(duration.accumulator, ScalarState::Duration(sum, TimeUnit::Millisecond) if sum.integer() == Some(2 * i128::from(i64::MAX))));
    }
}

#[tokio::test]
async fn a_decimal_sum_over_only_nulls_is_null() {
    let execution = execution(8);
    for bit_width in [128, 256] {
        let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 20, scale: 2, bit_width }).maybe();
        let mut unscaled = vec![0; usize::from(bit_width / 8)];
        *unscaled.last_mut().unwrap() = 125;
        let number = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(unscaled, 20, 2, bit_width).unwrap());
        for (rows, expected) in [
            (vec![Value::Null, Value::Null], Value::Null),
            (vec![Value::Null, number.clone()], number.clone()),
            (vec![number.clone(), Value::Null], number),
        ] {
            let sum = primitive_cursor(&execution, AggregateFunction::Sum, decimal.clone(), decimal.clone(), vec![rows], None);
            assert_eq!(primitive_result(sum).await, expected);
        }
    }
}

#[test]
fn a_decimal_sum_aligns_scales_and_refuses_only_its_total() {
    let execution = execution(8);
    let memory = &execution.context.memory;
    let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 4, scale: 2, bit_width: 128 });
    let other = LogicalType::Scalar(ScalarType::Decimal { precision: 4, scale: 1, bit_width: 128 });
    let input = decimal.join(&other);
    let sum = SumFactory::new(&input, &decimal).unwrap();
    let number = |coefficient, scale| Value::Decimal(decimal128_value(coefficient, 4, scale).unwrap());
    let mut mixed = ScalarAccumulator::default();
    sum.add(&mut mixed, &number(5, 2), memory).unwrap();
    sum.add(&mut mixed, &number(2, 1), memory).unwrap();
    assert!(matches!(mixed.accumulator, ScalarState::DecimalSum(sum) if sum.integer() == Some(25)));

    let mut wide = ScalarAccumulator::default();
    sum.add(&mut wide, &number(i128::MAX, 2), memory).unwrap();
    sum.add(&mut wide, &number(1, 2), memory).unwrap();
    let total = |state: &ScalarAccumulator| {
        let ScalarState::DecimalSum(sum) = state.accumulator else { panic!("Expected a decimal sum") };
        rtdb_lang::decimal_total(sum.narrowed().unwrap(), 4, 2, 128).map(Value::Decimal)
    };
    assert_eq!(total(&wide).unwrap_err().code.name, "rtdb.lang/overflow-error");
    sum.add(&mut wide, &number(-1, 2), memory).unwrap();
    assert_eq!(total(&wide).unwrap(), number(i128::MAX, 2));
}

#[tokio::test]
async fn a_duration_sum_skips_nulls_and_refuses_an_overflow() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let second = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second));
    let milli = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond));
    let mut cursor = primitive_cursor(&execution,AggregateFunction::Sum,milli.clone(),second.clone(),vec![vec![Value::Duration { value: i64::MAX,unit: TimeUnit::Second }],vec![Value::Duration { value: 1,unit: TimeUnit::Second }]],None);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,rtdb_value::errors::OVERFLOW_ERROR.name);drop(cursor);
    for (function, expected) in [(AggregateFunction::Sum, 12), (AggregateFunction::Average, 6)] {
        let rows = vec![vec![Value::Duration { value: 5,unit: TimeUnit::Millisecond },Value::Null],vec![Value::Null,Value::Duration { value: 7,unit: TimeUnit::Millisecond }]];
        let cursor = primitive_cursor(&execution,function,milli.clone(),milli.clone().maybe(),rows,None);
        assert_eq!(primitive_result(cursor).await,Value::Duration { value: expected,unit: TimeUnit::Millisecond });
    }
    for input in [LogicalType::Null,milli.clone().maybe(),second.join(&milli).maybe()] {
        assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Sum,milli.clone(),input,vec![vec![Value::Null]],None)).await,Value::Null);
    }
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Sum,milli.clone(),milli.maybe(),vec![vec![Value::Null]],Some(Expr::Literal(Value::Bool(false))))).await,Value::Null);
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn average_uses_vector_sums_and_counts_nonnull_cells_after_each_sum_pass() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let double = LogicalType::Scalar(ScalarType::F64);
    let value = primitive_result(primitive_cursor(&execution,AggregateFunction::Average,double.clone(),double.maybe(),vec![vec![Value::Null,Value::F64(-0.0)]],None)).await;
    let Value::F64(value) = value else { panic!("Expected double average"); };assert_eq!(value.to_bits(),0.0f64.to_bits());
    let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 32,scale: 1,bit_width: 128 }).maybe();
    let decimal_value = |coefficient: i128|Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(coefficient.to_be_bytes().to_vec(),32,1,128).unwrap());
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Average,decimal.clone(),decimal,vec![vec![Value::Null,decimal_value(10)],vec![decimal_value(20)]],None)).await,Value::F64(1.5));
    let duration = LogicalType::Scalar(ScalarType::Duration(TimeUnit::Millisecond));
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Average,duration.clone(),LogicalType::Null,vec![vec![Value::Null]],None)).await,Value::Null);
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Average,duration.clone(),duration.clone(),vec![vec![Value::Duration { value: 10,unit: TimeUnit::Millisecond }],vec![Value::Duration { value: 15,unit: TimeUnit::Millisecond }]],None)).await,Value::Duration { value: 12,unit: TimeUnit::Millisecond });
    let union = duration.clone().join(&LogicalType::Scalar(ScalarType::Duration(TimeUnit::Second))).maybe();
    assert_eq!(primitive_result(primitive_cursor(&execution,AggregateFunction::Average,duration.clone(),union,vec![vec![Value::Null,Value::Duration { value: 1,unit: TimeUnit::Second }],vec![Value::Duration { value: 500,unit: TimeUnit::Millisecond }]],None)).await,Value::Duration { value: 750,unit: TimeUnit::Millisecond });
    for pages in [vec![vec![]],vec![vec![Value::Utf8("excluded".into())]]] {
        let mut cursor = primitive_cursor(&execution,AggregateFunction::Average,LogicalType::Scalar(ScalarType::I64),LogicalType::Scalar(ScalarType::Utf8),pages,Some(Expr::Literal(Value::Bool(false))));
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query/sum-input");drop(cursor);
    }
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn variance_admits_only_concrete_square_vector_factories_even_without_selected_rows() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let integer = LogicalType::Scalar(ScalarType::I64);
    for input in [LogicalType::Scalar(ScalarType::I8),LogicalType::Scalar(ScalarType::F32),LogicalType::Scalar(ScalarType::Decimal { precision: 32,scale: 0,bit_width: 128 }),LogicalType::Null,integer.join(&LogicalType::Scalar(ScalarType::F64)),LogicalType::RunEndEncoded { width: rtdb_storage_encoding::logical::RunEndWidth::I32,value: Box::new(integer.clone()) }] {
        for function in [AggregateFunction::VariancePopulation,AggregateFunction::VarianceSample,AggregateFunction::StddevPopulation,AggregateFunction::StddevSample] {
            let mut cursor = primitive_cursor(&execution,function.clone(),input.clone(),input.clone(),vec![vec![]],Some(Expr::Literal(Value::Bool(false))));
            assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query/variance-input");drop(cursor);
            assert_eq!(primitive_result(primitive_cursor(&execution,function,input.clone(),input.clone(),vec![],None)).await,Value::Null);
        }
    }
    let ty = LogicalType::Scalar(ScalarType::F32);
    let mut cursor = primitive_cursor(&execution,AggregateFunction::VariancePopulation,ty.clone(),ty,vec![vec![Value::F32(1.0)]],Some(Expr::Literal(Value::Bool(false))));
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query/variance-input");drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn variance_preserves_full_column_square_values_and_nullable_group_counts() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
        let ty = LogicalType::Scalar(ScalarType::I64).maybe();
        for (function,expected) in [(AggregateFunction::VariancePopulation,Value::F64(2.0 / 3.0)),(AggregateFunction::VarianceSample,Value::F64(1.0)),(AggregateFunction::StddevSample,Value::F64(1.0))] {
            assert_eq!(primitive_result(primitive_cursor(&execution,function,ty.clone(),ty.clone(),vec![vec![Value::I64(1),Value::Null],vec![],vec![Value::I64(2),Value::I64(3)]],None)).await,expected);
        }
        let page = ColumnBatch::from_rows(
            &[vec![Value::I64(3)], vec![Value::Null], vec![Value::I64(4)]],
            &execution.context.memory,
        ).unwrap();
        let scope = execution.scope().unwrap();
        assert_eq!(doubles(&variance_inputs(Rows { batch: &page, shape: BatchShape::Native, memory: &execution.context.memory },Some(0),&ty,&scope,&execution.context).unwrap()),[Some(3.0),None,Some(4.0)]);
        drop(scope);drop(page);
        assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
    }
}

#[tokio::test]
async fn every_and_any_refuse_a_non_boolean_input_wherever_it_appears() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let mismatch = "rtdb.lang/function-type-mismatch";
    for function in [AggregateFunction::Every,AggregateFunction::Any] {
        for (input, value) in [
            (LogicalType::Scalar(ScalarType::I8), Value::I8(0)),
            (LogicalType::Scalar(ScalarType::U32), Value::U32(0)),
            (LogicalType::Scalar(ScalarType::I64), Value::I64(0)),
            (LogicalType::Scalar(ScalarType::Utf8), Value::Utf8("true".into())),
        ] {
            // The argument's type admits a non-boolean: binding refuses it.
            let aggregate = AggregateExpr {
                field: field(1, LogicalType::Null), function: function.clone(),
                argument: Some(field(0, input.clone()).expression()), distinct: false, filter: None, order_by: vec![],
            };
            let refused = super::super::reduction::aggregate_types(&aggregate, input.clone(), true, EmissionMode::Execution);
            assert_eq!(refused.err().unwrap().code.name, mismatch);
            // A boolean argument whose runtime input admits a non-boolean is refused before any row is counted,
            // whichever value comes first.
            let boolean = LogicalType::Scalar(ScalarType::Bool);
            let mixed = input.join(&boolean);
            for page in [vec![Value::Bool(true), value.clone()], vec![value.clone(), Value::Bool(true)]] {
                let mut cursor = primitive_cursor(&execution,function.clone(),boolean.clone(),mixed.clone(),vec![page],None);
                assert_eq!(cursor.next_batch().await.err().unwrap().code.name,mismatch);drop(cursor);
            }
        }
        // NULLs are skipped: EVERY and ANY over booleans and NULLs answer over the booleans, NULL over none.
        let input = LogicalType::Scalar(ScalarType::Bool).maybe();
        let every = function == AggregateFunction::Every;
        assert_eq!(primitive_result(primitive_cursor(&execution,function.clone(),input.clone(),input.clone(),vec![vec![Value::Null, Value::Bool(every)], vec![Value::Null]],None)).await,Value::Bool(every));
        assert_eq!(primitive_result(primitive_cursor(&execution,function.clone(),input.clone(),input.clone(),vec![vec![Value::Bool(every), Value::Bool(!every)]],None)).await,Value::Bool(!every));
        assert_eq!(primitive_result(primitive_cursor(&execution,function,input.clone(),input,vec![vec![Value::Null]],None)).await,Value::Null);
    }
    assert_eq!(execution.context.memory.used_bytes(),baseline);execution.context.spill_release().await;
}

#[tokio::test]
async fn arrow_wave4_numeric_aggregates_match_scalar_rows_and_float_bits() {
    let execution = execution(8);
    let context = &execution.context;
    let baseline = context.memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::F64).maybe();
    let input_field = field(0, ty.clone());
    let schema = Schema::new(vec![input_field.clone()]).unwrap();
    for values in [
        vec![Value::F64(-0.0), Value::Null, Value::F64(0.0), Value::F64(-0.0)],
        vec![Value::F64(f64::from_bits(0x7ff8_0000_0000_0001)), Value::F64(1.0), Value::F64(f64::from_bits(0x7ff8_0000_0000_0002))],
        vec![Value::Null, Value::Null],
    ] {
        for (function, distinct) in [
            (AggregateFunction::Min, false), (AggregateFunction::Max, false),
            (AggregateFunction::Sum, true), (AggregateFunction::Average, true),
            (AggregateFunction::VariancePopulation, false), (AggregateFunction::Count, true),
            (AggregateFunction::Percentile {
                kind: PercentileKind::Continuous, fraction: PercentileFraction::Literal(0.5), descending: false,
            }, false),
        ] {
            let mut aggregate = AggregateExpr {
                field: field(1, LogicalType::Null), function, argument: Some(input_field.expression()),
                distinct, filter: None, order_by: vec![],
            };
            aggregate.field.data_type = super::super::reduction::aggregate_types(&aggregate, ty.clone(), true, EmissionMode::Execution).unwrap().output_type().clone();
            let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
            let output = Schema::new(vec![aggregate.field.clone()]).unwrap();
            let relation = Arc::new(Relation::new(output, RelationNode::Aggregate {
                input, groups: vec![], aggregates: vec![aggregate.clone()],
            }).unwrap());
            let runtime = EmittedRelation::derive(relation, &[], &context.memory).unwrap();
            let batch = ColumnBatch::settled(vec![Column::Arrow {
                array: rtdb_columnar::copy_array(&ty, &values).unwrap(),
                field: Arc::new(rtdb_columnar::to_field(&input_field.name, &ty).unwrap()),
                logical: Some(ty.clone()),
            }], values.len(), context.memory.reserve(4096).unwrap()).unwrap();
            let mut vector = AggregateCursor::from_batches(BatchInput::native(Box::new(Batches(Some(batch)))), schema.clone(), vec![], vec![aggregate.clone()], runtime, execution.clone()).unwrap();
            let expected = primitive_result(cursor(&execution, schema.clone(),
                vec![values.iter().cloned().map(|value| vec![value]).collect()], vec![], vec![aggregate], None).0).await;
            let output = vector.next_batch().await.unwrap().unwrap();
            let actual = output.columns[0].value(0).unwrap();
            match (expected, actual) {
                (Value::F64(expected), Value::F64(actual)) => assert_eq!(expected.to_bits(), actual.to_bits()),
                (expected, actual) => assert_eq!(expected, actual),
            }
        }
    }
    assert_eq!(context.memory.used_bytes(), baseline);
}

/// Nullable groups and arguments, with many groups, repeated arguments and rows of a group spread over every page.
fn spread_pages() -> (Schema, Vec<Vec<Vec<Value>>>) {
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let schema = Schema::new(vec![field(0, ty.clone()), field(1, ty)]).unwrap();
    let pages = (0..40_i64).map(|page| (0..50_i64).map(|row| {
        let n = page * 50 + row;
        let group = if n % 23 == 0 { Value::Null } else { Value::I64((n * 7919) % 613) };
        vec![group, if n % 7 == 0 { Value::Null } else { Value::I64(n % 5) }]
    }).collect()).collect();
    (schema, pages)
}

fn spread_aggregates(schema: &Schema) -> (Vec<NamedExpr>, Vec<AggregateExpr>) {
    let argument = schema.fields()[1].expression();
    let nullable = LogicalType::Scalar(ScalarType::I64).maybe();
    let groups = vec![NamedExpr { field: field(2, nullable.clone()), expr: schema.fields()[0].expression() }];
    let aggregates = vec![
        count(3, None),
        AggregateExpr { function: AggregateFunction::Count, argument: Some(argument.clone()), ..count(4, None) },
        AggregateExpr { field: field(5, nullable.clone()), function: AggregateFunction::Sum, argument: Some(argument.clone()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: field(6, nullable), function: AggregateFunction::Sum, argument: Some(argument.clone()), distinct: true, filter: None, order_by: vec![] },
        AggregateExpr { field: field(7, LogicalType::list(argument.data_type())), function: AggregateFunction::ArrayAgg, argument: Some(argument), distinct: false, filter: None, order_by: vec![] },
    ];
    (groups, aggregates)
}

/// Every group's output row by its key, which identifies it whatever order the groups arrive in.
async fn drain_groups(cursor: &mut AggregateCursor<TestExecution>) -> BTreeMap<String, Vec<Value>> {
    let mut groups = BTreeMap::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        for row in 0..page.len {
            let values = batch_row(&page, row);
            assert!(groups.insert(format!("{:?}", values[0]), values).is_none(), "a group is emitted once");
        }
    }
    groups
}

#[tokio::test]
async fn grouping_holds_every_group_in_memory_and_never_spills() {
    let (schema, pages) = spread_pages();
    let (groups, aggregates) = spread_aggregates(&schema);
    let execution = execution_with_options(TestOptions { batch_rows: 50, ..Default::default() });
    let baseline = execution.context.memory.used_bytes();
    let (mut grouped, _) = cursor(&execution, schema, pages, groups, aggregates, None);
    assert_eq!(drain_groups(&mut grouped).await.len(), 614);
    assert_eq!(execution.context.spill_peak_bytes(), 0);
    drop(grouped);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn grouping_spills_under_tight_memory_and_preserves_reductions() {
    let (schema, pages) = spread_pages();
    let (groups, aggregates) = spread_aggregates(&schema);
    let options = || TestOptions { batch_rows: 50, ..Default::default() };
    let reference = execution_with_options(options());
    let (mut grouped, _) = cursor(&reference, schema.clone(), pages.clone(), groups.clone(), aggregates.clone(), None);
    let expected = drain_groups(&mut grouped).await;
    drop(grouped);

    let execution = execution_with_budget(options(), reference.context.memory.peak_bytes() - 1);
    let baseline = execution.context.memory.used_bytes();
    let (mut grouped, _) = cursor(&execution, schema, pages, groups, aggregates, None);
    assert_eq!(drain_groups(&mut grouped).await, expected);
    assert!(execution.context.spill_peak_bytes() > 0);
    drop(grouped);
    execution.context.spill_release().await;
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn repeated_group_keys_reduce_before_hash_spill_admission() {
    let schema = schema();
    let groups = vec![NamedExpr { field: schema.fields()[0].clone(), expr: schema.fields()[0].expression() }];
    let pages = (0..100).map(|_| (0..256).map(|n| row(n % 2, n)).collect()).collect();
    let execution = execution_with_budget(TestOptions { batch_rows: 256, ..Default::default() }, 512 << 10);
    let (mut grouped, _) = cursor(&execution, schema, pages, groups, vec![count(3, None)], None);
    assert_eq!(drain_groups(&mut grouped).await.into_values().collect::<Vec<_>>(), [
        vec![Value::I64(0), Value::I64(12_800)],
        vec![Value::I64(1), Value::I64(12_800)],
    ]);
    assert_eq!(execution.context.spill_peak_bytes(), 0);
}

fn tagged_point(x: f64) -> Value {
    let mut bytes = vec![0, 1, 1, 0, 0, 0];
    bytes.extend(x.to_le_bytes());
    bytes.extend(0.0_f64.to_le_bytes());
    Value::Binary(bytes)
}

fn tagged_collection(members: &[Value]) -> Value {
    let mut bytes = vec![0, 1, 7, 0, 0, 0];
    bytes.extend((members.len() as u32).to_le_bytes());
    for member in members {
        let Value::Binary(value) = member else { panic!() };
        bytes.extend_from_slice(&value[1..]);
    }
    Value::Binary(bytes)
}

#[tokio::test]
async fn spatial_groups_preserve_seam_points_and_empty_members_across_pages() {
    let execution = execution(4);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let input = LogicalType::Scalar(ScalarType::Binary).maybe();
    let empty = Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]);
    let first = ColumnBatch::from_rows(&[
        vec![Value::I64(0), tagged_point(179.), Value::Bool(true)],
        vec![Value::I64(1), Value::Null, Value::Bool(true)],
        vec![Value::I64(2), empty.clone(), Value::Bool(true)],
        vec![Value::I64(0), Value::Binary(vec![9]), Value::Bool(false)],
    ], memory).unwrap();
    let last = tagged_point(-179.);
    let Value::Binary(bytes) = &last else { panic!() };
    let second = ColumnBatch::settled(vec![
        Column::Arrow {
            array: Arc::new(arrow_array::Int64Array::from(vec![0, 1])),
            field: Arc::new(ArrowField::new("c0", DataType::Int64, false)),
            logical: Some(LogicalType::Scalar(ScalarType::I64)),
        },
        Column::Arrow {
            array: Arc::new(arrow_array::BinaryArray::from(vec![Some(bytes.as_slice()), None])),
            field: Arc::new(ArrowField::new("c1", DataType::Binary, true)), logical: Some(input.clone()),
        },
        Column::Arrow {
            array: Arc::new(arrow_array::BooleanArray::from(vec![true, true])),
            field: Arc::new(ArrowField::new("c2", DataType::Boolean, false)),
            logical: Some(LogicalType::Scalar(ScalarType::Bool)),
        },
    ], 2, memory.reserve(1024).unwrap()).unwrap();
    let key = field(0, LogicalType::Scalar(ScalarType::I64));
    let geometry = field(1, input.clone());
    let keep = field(2, LogicalType::Scalar(ScalarType::Bool));
    let schema = Schema::new(vec![key.clone(), geometry.clone(), keep.clone()]).unwrap();
    let group = NamedExpr { field: field(3, key.data_type.clone()), expr: key.expression() };
    let aggregate = |id, function| AggregateExpr {
        field: field(id, input.clone()), function, argument: Some(geometry.expression()),
        distinct: false, filter: Some(keep.expression()), order_by: vec![],
    };
    let aggregates = vec![aggregate(4, AggregateFunction::StExtent), aggregate(5, AggregateFunction::StCollect)];
    let (mut cursor, _) = cursor(&execution, schema, vec![], vec![group], aggregates, None);
    cursor.input = Some(BatchInput::native(Box::new(Pages([first, second].into()))));
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert!(matches!(page.columns[1], Column::Arrow { .. }));
    assert!(matches!(page.columns[2], Column::Arrow { .. }));
    let mut line = vec![0, 1, 2, 0, 0, 0, 2, 0, 0, 0];
    for coordinate in [179_f64, 0., -179., 0.] { line.extend(coordinate.to_le_bytes()); }
    assert_eq!(sorted_rows(&page), [
        vec![Value::I64(0), Value::Binary(line), tagged_collection(&[tagged_point(179.), last])],
        vec![Value::I64(1), Value::Null, Value::Null],
        vec![Value::I64(2), empty.clone(), tagged_collection(&[empty])],
    ]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((page, cursor));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn spatial_global_reduction_checks_types_input_and_scratch_lease() {
    let input = LogicalType::Scalar(ScalarType::Binary);
    let normal = execution(1);
    let small = execution_with_budget(TestOptions::default(), 1 << 20);
    let empty_line = Value::Binary(vec![0, 1, 2, 0, 0, 0, 0, 0, 0, 0]);
    for function in [AggregateFunction::StExtent, AggregateFunction::StCollect, AggregateFunction::StUnion, AggregateFunction::StMakeLine] {
        let global = |execution: &TestExecution, pages| {
            primitive_cursor(execution, function.clone(), input.clone(), input.clone(), pages, None)
        };
        assert_eq!(primitive_result(global(&normal, vec![])).await, Value::Null);
        let mut malformed = global(&normal, vec![vec![Value::Binary(vec![0])]]);
        assert!(malformed.next_batch().await.is_err());
        let mut limited = global(&small, vec![vec![tagged_point(2.)]]);
        assert!(limited.next_batch().await.err().unwrap().is_memory_exhausted());
        let result = primitive_result(global(&normal, vec![vec![Value::Null], vec![tagged_point(2.)]])).await;
        let expected = match function {
            AggregateFunction::StCollect => tagged_collection(&[tagged_point(2.)]),
            AggregateFunction::StMakeLine => empty_line.clone(),
            _ => tagged_point(2.),
        };
        assert_eq!(result, expected);
    }
}

#[tokio::test]
async fn spatial_collect_orders_and_deduplicates_across_page_boundaries() {
    let execution = execution(2);
    let geometry = field(0, LogicalType::Scalar(ScalarType::Binary));
    let rank = field(1, LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![geometry.clone(), rank.clone()]).unwrap();
    let collect = |id, distinct, order_by| AggregateExpr {
        field: field(id, geometry.data_type.clone().maybe()), function: AggregateFunction::StCollect,
        argument: Some(geometry.expression()), distinct, filter: None, order_by,
    };
    let order = SortExpr { expr: rank.expression(), descending: false, nulls_first: false };
    let pages = vec![
        vec![vec![tagged_point(1.), Value::I64(3)], vec![tagged_point(2.), Value::I64(1)]],
        vec![vec![tagged_point(1.), Value::I64(2)]],
    ];
    let (mut cursor, _) = cursor(&execution, schema, pages, vec![], vec![
        collect(2, true, vec![]), collect(3, false, vec![order]),
    ], None);
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(batch_row(&page, 0), [
        tagged_collection(&[tagged_point(1.), tagged_point(2.)]),
        tagged_collection(&[tagged_point(2.), tagged_point(1.), tagged_point(1.)]),
    ]);
}

#[tokio::test]
async fn spatial_union_dissolves_groups_across_pages_and_preserves_empty_and_null() {
    let execution = execution(2);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let input = LogicalType::Scalar(ScalarType::Binary).maybe();
    let empty_poly = Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]);
    let empty_coll = Value::Binary(vec![0, 1, 7, 0, 0, 0, 0, 0, 0, 0]);
    let first = ColumnBatch::from_rows(&[
        vec![Value::I64(0), tagged_point(1.)],
        vec![Value::I64(1), Value::Null],
        vec![Value::I64(2), empty_poly.clone()],
    ], memory).unwrap();
    let second = ColumnBatch::from_rows(&[
        vec![Value::I64(0), tagged_point(1.)],
        vec![Value::I64(2), empty_poly],
    ], memory).unwrap();
    let key = field(0, LogicalType::Scalar(ScalarType::I64));
    let geometry = field(1, input.clone());
    let schema = Schema::new(vec![key.clone(), geometry.clone()]).unwrap();
    let group = NamedExpr { field: field(2, key.data_type.clone()), expr: key.expression() };
    let union = AggregateExpr {
        field: field(3, input), function: AggregateFunction::StUnion, argument: Some(geometry.expression()),
        distinct: false, filter: None, order_by: vec![],
    };
    let (mut cursor, _) = cursor(&execution, schema, vec![], vec![group], vec![union], None);
    cursor.input = Some(BatchInput::native(Box::new(Pages([first, second].into()))));
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(sorted_rows(&page), [
        vec![Value::I64(0), tagged_point(1.)],
        vec![Value::I64(1), Value::Null],
        vec![Value::I64(2), empty_coll],
    ]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((page, cursor));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn spatial_makeline_orders_and_builds_linestrings_across_pages() {
    let execution = execution(2);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let input = LogicalType::Scalar(ScalarType::Binary).maybe();
    let empty_line = Value::Binary(vec![0, 1, 2, 0, 0, 0, 0, 0, 0, 0]);
    let mut expected_line = vec![0, 1, 2, 0, 0, 0, 2, 0, 0, 0];
    for coordinate in [1_f64, 0., 2., 0.] { expected_line.extend(coordinate.to_le_bytes()); }
    let first = ColumnBatch::from_rows(&[
        vec![Value::I64(0), tagged_point(2.), Value::I64(2)],
        vec![Value::I64(1), tagged_point(5.), Value::I64(1)],
        vec![Value::I64(2), Value::Null, Value::I64(1)],
    ], memory).unwrap();
    let second = ColumnBatch::from_rows(&[
        vec![Value::I64(0), tagged_point(1.), Value::I64(1)],
        vec![Value::I64(1), tagged_point(5.), Value::I64(2)],
    ], memory).unwrap();
    let key = field(0, LogicalType::Scalar(ScalarType::I64));
    let geometry = field(1, input.clone());
    let rank = field(2, LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![key.clone(), geometry.clone(), rank.clone()]).unwrap();
    let group = NamedExpr { field: field(3, key.data_type.clone()), expr: key.expression() };
    let order = SortExpr { expr: rank.expression(), descending: false, nulls_first: false };
    let makeline = AggregateExpr {
        field: field(4, input), function: AggregateFunction::StMakeLine, argument: Some(geometry.expression()),
        distinct: false, filter: None, order_by: vec![order],
    };
    let (mut cursor, _) = cursor(&execution, schema, vec![], vec![group], vec![makeline], None);
    cursor.input = Some(BatchInput::native(Box::new(Pages([first, second].into()))));
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(sorted_rows(&page), [
        vec![Value::I64(0), Value::Binary(expected_line)],
        vec![Value::I64(1), empty_line],
        vec![Value::I64(2), Value::Null],
    ]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((page, cursor));
    assert_eq!(memory.used_bytes(), baseline);
}
