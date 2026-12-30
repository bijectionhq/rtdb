use std::sync::Arc;
use async_trait::async_trait;
use rtdb_plan::{Expr, Schema};
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value};
use super::{BatchExpressions, BatchFilter, fixture_context, typed_predicate_mask};
use {rtdb_columnar::{BatchCursor, ColumnBatch}, super::super::BatchProject};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp,ColumnId,Field};
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::timestamp::Timestamp};
use rtdb_eval::parameters::BoundParameters;
use super::super::expression_execution::{ExpressionExecution, OuterRows};

struct Input { rows: Option<Vec<i64>>, memory: Arc<MemoryBudget> }
#[async_trait]
impl BatchCursor for Input {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(rows) = self.rows.take() else { return Ok(None); };
        let rows: Vec<Vec<Value>> = rows.into_iter().map(|row| vec![Value::I64(row)]).collect();
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}
fn execution() -> ExpressionExecution {
    let memory = MemoryBudget::new(1 << 26);
    ExpressionExecution {
        context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
        parameters: Arc::new(BoundParameters::infer(vec![], &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
    }
}
fn field(id: u32,data_type: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type } }
fn cursor(rows: Option<Vec<i64>>, expressions: Vec<Expr>, execution: &ExpressionExecution) -> BatchExpressions {
    let schema = Schema::new(vec![field(0,LogicalType::Scalar(ScalarType::I64))]).unwrap();
    BatchExpressions::new(
        Box::new(Input { rows, memory: Arc::clone(execution.context.memory()) }),
        schema, expressions, execution.clone(),
    ).unwrap()
}

fn int(value: i64) -> Expr { Expr::Literal(Value::I64(value)) }
fn invalid_pattern() -> Expr {
    Expr::call(rtdb_plan::ScalarId::RegexpReplace, vec![
        Expr::Literal(Value::Utf8("value".into())),
        Expr::Literal(Value::Utf8("[".into())),
        Expr::Literal(Value::Utf8("replacement".into())),
    ]).unwrap()
}

#[tokio::test]
async fn pending_filter_rows_hide_the_suffix_and_projection_forgets_its_iid() {
    use rtdb_storage_encoding::{id::Iid, order::OrderBound};
    use rtdb_storage_encoding::order::{Direction, OrderKey};

    struct Suffix(OrderBound);
    #[async_trait]
    impl BatchCursor for Suffix {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(None) }
        fn remaining(&self) -> Option<OrderBound> { Some(self.0.clone()) }
    }

    let execution = execution();
    let memory = execution.context.memory();
    let bound = OrderBound::new(OrderKey::Int(7), Some(Iid([5; 16])), Direction::DESC_NULLS_LAST);
    let schema = Schema::new(vec![field(0, LogicalType::Scalar(ScalarType::I64))]).unwrap();
    let mut filter = BatchFilter::new(Box::new(Suffix(bound.clone())), schema.clone(),
        Expr::Literal(Value::Bool(true)), execution.clone()).unwrap();
    for score in [8, 9] {
        filter.pending.push_back(ColumnBatch::from_rows(&[vec![Value::I64(score)]], memory).unwrap());
    }
    for score in [8, 9] {
        assert_eq!(filter.remaining(), None);
        let batch = filter.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.columns[0].value(0).unwrap(), Value::I64(score));
    }
    assert_eq!(filter.remaining(), Some(bound.clone()));
    let projection = BatchExpressions::new(Box::new(filter), schema.clone(),
        vec![schema.fields()[0].expression(), Expr::Literal(Value::FixedSizeBinary(vec![6; 16]))],
        execution).unwrap().preserving_remaining(true);
    assert_eq!(projection.remaining(), Some(OrderBound { iid: None, ..bound }));
}

#[tokio::test]
async fn cancelled_filter_cannot_report_exhaustion_or_deliver_a_queued_morsel() {
    for queued in [false, true] {
        let execution = execution();
        let memory = execution.context.memory();
        let input = Input { rows: None, memory: Arc::clone(memory) };
        let schema = Schema::new(vec![field(0, LogicalType::Scalar(ScalarType::I64))]).unwrap();
        let mut filter = BatchFilter::new(Box::new(input), schema, Expr::Literal(Value::Bool(true)), execution.clone()).unwrap();
        if queued {
            filter.pending.push_back(ColumnBatch::from_rows(&[vec![Value::I64(1)]], memory).unwrap());
            execution.context.owner_cancellation().cancel();
        } else {
            execution.context.cancellation().cancel();
        }
        assert!(filter.next_batch().await.is_err());
    }
}

#[tokio::test]
async fn utf8_concat_writes_join_selections_within_the_output_page_budget() {
    use arrow_array::{Array, RecordBatch, StringArray};
    use {rtdb_columnar::Column, super::super::single_batch};

    let execution = execution();
    let memory = execution.context.memory();
    let baseline = memory.used_bytes();
    let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let left = field(0, text.clone());
    let right = field(1, text.clone());
    let schema = Schema::new(vec![left.clone(), right.clone()]).unwrap();
    let names = [None, Some(""), Some("é"), Some("e\u{301}")].repeat(16);
    let labels = [Some("🦀"), None, Some(""), Some("β")].repeat(16);
    let page = |values: &[Option<&str>]| {
        let field = rtdb_columnar::to_field("input", &text).unwrap();
        let array = StringArray::from_iter([Some("outside the slice")].into_iter().chain(values.iter().copied()));
        let record = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![field])),
            vec![Arc::new(array.slice(1, values.len()))],
        ).unwrap();
        ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(record, memory).unwrap(), memory).unwrap()
    };
    let batch = super::super::cross::cross_batch(&page(&names), &page(&labels), execution.context.as_ref()).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - (64 << 10)).unwrap();
    let expression = Expr::binary(BinaryOp::Concat, left.expression(), right.expression());
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut cursor = BatchExpressions::new(input, schema, vec![expression], execution.clone()).unwrap();
    let output = cursor.next_batch().await.unwrap().unwrap();
    drop((cursor, pressure));

    let [Column::Arrow { array, logical: Some(logical), .. }] = output.columns.as_slice() else {
        panic!("Expected one Arrow column");
    };
    assert_eq!(logical, &text);
    let array = array.as_any().downcast_ref::<StringArray>().unwrap();
    let expected = names.iter().flat_map(|left| labels.iter().map(move |right| {
        left.zip(*right).map(|(left, right)| format!("{left}{right}"))
    }));
    assert!(array.iter().eq(expected.collect::<Vec<_>>().iter().map(Option::as_deref)));
    assert!(memory.used_bytes() >= baseline + array.get_array_memory_size());
    drop(output);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn utf8_concat_keeps_binary_and_unreached_expressions_on_the_scalar_path() {
    let execution = execution();
    let binary = Expr::binary(BinaryOp::Concat,
        Expr::Literal(Value::Binary(vec![0, 255])), Expr::Literal(Value::Binary(vec![128, 0])));
    let nullable = Expr::binary(BinaryOp::Concat,
        Expr::Literal(Value::Null),
        Expr::cast_target(
            Expr::binary(BinaryOp::Divide, int(1), int(0)),
            rtdb_plan::CastTarget::fixed(LogicalType::Scalar(ScalarType::Utf8)),
        ));
    let mut cursor = cursor(Some(vec![1]), vec![binary, nullable], &execution);
    let output = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(output.columns[0].value(0).unwrap(), Value::Binary(vec![0, 255, 128, 0]));
    assert_eq!(output.columns[1].value(0).unwrap(), Value::Null);
}

#[tokio::test]
async fn projection_evaluates_every_row_of_the_first_column_before_the_second_column() {
    let execution = execution();
    let first = Expr::binary(BinaryOp::Divide,int(10),Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)));
    let second = Expr::cast_target(Expr::Literal(Value::Utf8("invalid integer".into())), rtdb_plan::CastTarget::fixed(LogicalType::Scalar(ScalarType::I64)));
    let baseline = execution.context.memory().used_bytes();
    let mut cursor = cursor(Some(vec![1,0]),vec![first,second],&execution);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory().used_bytes(),baseline);
}

#[tokio::test]
async fn empty_projection_pages_preserve_the_output_columns() {
    let execution = execution();
    let baseline = execution.context.memory().used_bytes();
    let division = Expr::binary(BinaryOp::Divide, int(1), int(0));
    let mut cursor = cursor(Some(vec![]), vec![division, int(2)], &execution);
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!((page.len, page.columns.len()), (0, 2));
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((page, cursor));
    assert_eq!(execution.context.memory().used_bytes(), baseline);
}

#[tokio::test]
async fn preceding_column_payload_failure_precedes_later_column_pattern_compilation() {
    let execution = execution();
    let first = Expr::binary(BinaryOp::Divide,int(10),Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)));
    let baseline = execution.context.memory().used_bytes();
    let mut cursor = cursor(Some(vec![1,0]),vec![first,invalid_pattern()],&execution);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory().used_bytes(),baseline);
}

#[tokio::test]
async fn projection_only_compiles_a_pattern_for_a_reached_row() {
    let execution = execution();
    let baseline = execution.context.memory().used_bytes();
    let mut empty = cursor(Some(vec![]), vec![invalid_pattern()], &execution);
    let page = empty.next_batch().await.unwrap().unwrap();
    assert_eq!((page.len, page.columns.len()), (0, 1));
    assert!(empty.next_batch().await.unwrap().is_none());
    drop((page, empty));
    let mut absent = cursor(None, vec![invalid_pattern()], &execution);
    assert!(absent.next_batch().await.unwrap().is_none());
    drop(absent);
    let mut reached = cursor(Some(vec![1]), vec![invalid_pattern()], &execution);
    assert_eq!(reached.next_batch().await.err().unwrap().code, rtdb_lang::errors::INVALID_PATTERN);
    drop(reached);
    assert_eq!(execution.context.memory().used_bytes(), baseline);
}

#[tokio::test]
async fn filter_only_compiles_a_pattern_for_a_reached_row() {
    let execution = execution();
    let memory = execution.context.memory();
    let baseline = memory.used_bytes();
    let predicate = Expr::binary(BinaryOp::Eq, invalid_pattern(), Expr::Literal(Value::Utf8("x".into())));
    let schema = Schema::new(vec![field(0, LogicalType::Scalar(ScalarType::I64))]).unwrap();
    let mut empty = BatchFilter::new(Box::new(Input { rows: Some(vec![]), memory: Arc::clone(memory) }),
        schema.clone(), predicate.clone(), execution.clone()).unwrap();
    assert!(empty.next_batch().await.unwrap().is_none());
    drop(empty);
    let mut reached = BatchFilter::new(Box::new(Input { rows: Some(vec![1]), memory: Arc::clone(memory) }),
        schema, predicate, execution.clone()).unwrap();
    assert_eq!(reached.next_batch().await.err().unwrap().code, rtdb_lang::errors::INVALID_PATTERN);
    drop(reached);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn projection_publishes_complete_rows_with_retained_cell_charges() {
    let execution = execution();
    let baseline = execution.context.memory().used_bytes();
    let mut cursor = cursor(Some(vec![1,2]),vec![Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)),Expr::Literal(Value::Utf8("text".into()))],&execution);
    let page = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert_eq!(page.len,2);
    for (row, value) in [1, 2].into_iter().enumerate() {
        let values = page.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, [Value::I64(value), Value::Utf8("text".into())]);
    }
    drop(page);assert_eq!(execution.context.memory().used_bytes(),baseline);
}

#[tokio::test]
async fn passthrough_aliases_reuse_selections_and_share_their_backing() {
    use arrow_array::StringArray;
    use {rtdb_columnar::{Column, SelectedColumn}, super::super::single_batch};

    let execution = execution();
    let memory = execution.context.memory();
    let baseline = memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Utf8);
    let field = Arc::new(rtdb_columnar::to_field("source", &ty).unwrap());
    let payload = "s".repeat(1 << 17);
    let selected = Column::Selected(SelectedColumn::new(
        vec![Some((Arc::new(StringArray::from(vec![payload.as_str()])), Arc::clone(&field), Some(ty), None))],
        Arc::new(vec![(0, 0)]),
    ));
    let mut batch = ColumnBatch::settled(Vec::new(), 1, memory.reserve(256).unwrap()).unwrap();
    batch.append_column(selected, memory.reserve(0).unwrap(), memory).unwrap();
    let copied = "v".repeat(4096);
    let (copied_col, copied_charge) = rtdb_columnar::pack_evaluated_column(&[Value::Utf8(copied.clone())], memory).unwrap();
    batch.append_column(copied_col, copied_charge, memory).unwrap();
    let selected_owner = Arc::downgrade(batch.column_reservation(0));
    let copied_owner = Arc::downgrade(batch.column_reservation(1));
    let (unused_col, unused_charge) = rtdb_columnar::pack_evaluated_column(&[Value::Utf8("unused".repeat(1 << 14))], memory).unwrap();
    batch.append_column(unused_col, unused_charge, memory).unwrap();
    let unused_owner = Arc::downgrade(batch.column_reservation(2));

    let pressure = memory.reserve(memory.available_bytes() - (16 << 10)).unwrap();
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut project = BatchProject::new(input, vec![1, 0, 0, 1], Arc::clone(memory));
    let page = project.next_batch().await.unwrap().unwrap();
    drop(pressure);
    let selected_owner = selected_owner.upgrade().expect("Both aliases retain their source selection");
    let copied_owner = copied_owner.upgrade().expect("Both aliases retain their source Arrow buffer");
    for position in [1, 2] {
        assert!(Arc::ptr_eq(page.column_reservation(position), &selected_owner));
    }
    for position in [0, 3] {
        assert!(Arc::ptr_eq(page.column_reservation(position), &copied_owner));
    }
    assert!(unused_owner.upgrade().is_none());
    drop((selected_owner, copied_owner));
    assert_eq!(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>(), [
        Value::Utf8(copied.clone()), Value::Utf8(payload.clone()), Value::Utf8(payload), Value::Utf8(copied),
    ]);

    let input = single_batch(Some(page), Arc::clone(&execution.context));
    let mut project = BatchProject::new(input, Vec::new(), Arc::clone(memory));
    let empty = project.next_batch().await.unwrap().unwrap();
    assert_eq!(empty.len, 1);
    assert!(empty.columns.is_empty());
    drop(empty);

    let zero_rows = ColumnBatch::empty_with_width(1, memory).unwrap();
    let input = single_batch(Some(zero_rows), Arc::clone(&execution.context));
    let mut project = BatchProject::new(input, vec![0, 0], Arc::clone(memory));
    let empty = project.next_batch().await.unwrap().unwrap();
    assert_eq!((empty.len, empty.columns.len()), (0, 2));
    drop(empty);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn expression_structs_retain_each_source_charge_across_aliases() {
    use arrow_array::{StringArray, StructArray};
    use {rtdb_columnar::Column, super::super::single_batch};

    let execution = execution();
    let memory = execution.context.memory();
    let baseline = memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::Utf8);
    let left = field(0, ty.clone());
    let right = field(1, ty.clone());
    let schema = Schema::new(vec![left.clone(), right.clone()]).unwrap();
    let mut batch = ColumnBatch::settled(Vec::new(), 1, memory.reserve(256).unwrap()).unwrap();
    for (source, text) in [(&left, "a"), (&right, "b")] {
        let column = Column::Arrow {
            array: Arc::new(StringArray::from(vec![text.repeat(1 << 17)])),
            field: Arc::new(rtdb_columnar::to_field(&source.name, &ty).unwrap()),
            logical: Some(ty.clone()),
        };
        batch.append_column(column, memory.reserve(0).unwrap(), memory).unwrap();
    }
    let record = Expr::Struct(vec![("right".into(), right.expression()), ("left".into(), left.expression()), ("again".into(), right.expression())]);
    let rows = Expr::RowCopy(vec![right.clone(), left.clone()]);
    let projections = vec![right.expression(), left.expression(), record, rows, int(9)];
    let pressure = memory.reserve(memory.available_bytes() - (16 << 10)).unwrap();
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut project = BatchExpressions::new(input, schema, projections, execution.clone()).unwrap();
    let page = project.next_batch().await.unwrap().unwrap();
    drop(pressure);
    assert_eq!(page.working_set_bytes(memory).unwrap(), memory.used_bytes() - baseline);
    let [Column::Arrow { array: right_array, .. }, Column::Arrow { array: left_array, .. },
        Column::Arrow { array: assembled, .. }, Column::Arrow { array: copied, .. }, constant] = page.columns.as_slice()
    else { panic!("Expected shared Arrow children and a computed constant"); };
    let assembled = assembled.as_any().downcast_ref::<StructArray>().unwrap();
    let copied = copied.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(assembled.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["right", "left", "again"]);
    assert_eq!(copied.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), [right.name.as_str(), left.name.as_str()]);
    for record in [assembled, copied] {
        assert!(Arc::ptr_eq(record.column(0), right_array));
        assert!(Arc::ptr_eq(record.column(1), left_array));
    }
    assert!(Arc::ptr_eq(assembled.column(2), right_array));
    assert_eq!(constant.value(0).unwrap(), Value::I64(9));
    drop(page);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn nullable_struct_projection_admits_validity_and_keeps_child_payload() {
    use arrow_array::{Array, StringArray, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field as ArrowField};
    use {rtdb_columnar::Column, super::super::single_batch};

    let execution = execution();
    let memory = execution.context.memory();
    let payload = "x".repeat(1 << 17);
    let values = Arc::new(StringArray::from(vec![Some("keep"), Some(payload.as_str()), None]));
    let address = values.value_data().as_ptr();
    let struct_array = StructArray::new(
        vec![ArrowField::new("child", DataType::Utf8, true)].into(), vec![values],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let physical = Arc::new(ArrowField::new("record", struct_array.data_type().clone(), true));
    let logical = rtdb_columnar::from_field(&physical).unwrap();
    let input_field = field(0, logical.clone());
    let schema = Schema::new(vec![input_field.clone()]).unwrap();
    let expr = Expr::Field {
        expr: Box::new(input_field.expression()), name: "child".into(), data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(),
    };
    let batch = ColumnBatch::settled(vec![Column::Arrow { array: Arc::new(struct_array), field: physical, logical: Some(logical) }],
        3, memory.reserve(0).unwrap()).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - (8 << 10)).unwrap();
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut project = BatchExpressions::new(input, schema, vec![expr], execution.clone()).unwrap();
    let page = project.next_batch().await.unwrap().unwrap();
    drop(pressure);
    let Column::Arrow { array, field, logical } = &page.columns[0] else { panic!("Expected an Arrow child"); };
    assert!(field.is_nullable());
    assert_eq!(*logical, Some(LogicalType::Scalar(ScalarType::Utf8).maybe()));
    let child = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(child.value_data().as_ptr(), address);
    assert_eq!(child.iter().collect::<Vec<_>>(), [Some("keep"), None, None]);
}

#[test]
fn cancellation_in_a_later_column_releases_the_unpublished_page() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let memory = MemoryBudget::new(1 << 26);
        let execution = ExpressionExecution {
            context: super::fixtures::fixture_context_with_effects(Arc::clone(&memory), "UTC", Timestamp(0), &effects),
            parameters: Arc::new(BoundParameters::infer(vec![], &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(),
        };
        let sleep_args = vec![Expr::Literal(Value::Duration { value: 1000, unit: rtdb_storage_encoding::logical::TimeUnit::Millisecond })];
        assert_eq!(Expr::call(rtdb_plan::ScalarId::Sleep, sleep_args).unwrap_err().code.name, "rtdb.plan/effect-in-expression");
        let baseline = execution.context.memory().used_bytes();
        let mut cursor = cursor(Some(vec![1,2]),vec![Expr::Literal(Value::Utf8("retained".repeat(1024)))],&execution);
        execution.context.cancellation().cancel();
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");
        drop(cursor);assert_eq!(execution.context.memory().used_bytes(),baseline);
    });
}

type ConjunctRow<'a> = (Option<i64>, Option<i64>, Option<&'a str>);

fn conjunct_rows(rows: &[ConjunctRow<'_>], memory: &Arc<MemoryBudget>) -> (Schema, ColumnBatch) {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    let integer = LogicalType::Scalar(ScalarType::I64).maybe();
    let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![field(0, integer.clone()), field(1, integer), field(2, text)]).unwrap();
    let fields = schema.fields().iter().map(|field| rtdb_columnar::to_field(&field.name, &field.data_type).unwrap()).collect::<Vec<_>>();
    let record = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), vec![
        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.0))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.1))),
        Arc::new(StringArray::from_iter(rows.iter().map(|row| row.2))),
    ]).unwrap();
    (schema, ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(record, memory).unwrap(), memory).unwrap())
}

async fn drained(mut filter: BatchFilter) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    while let Some(batch) = filter.next_batch().await? {
        for row in 0..batch.len { rows.push(batch.columns.iter().map(|column| column.value(row)).collect::<Result<Vec<_>>>()?); }
    }
    Ok(rows)
}

/// The conjunction's staged filter, and the row evaluation of the conjunction whole, over the same rows.
async fn staged_and_whole(conjuncts: &[Expr], rows: &[ConjunctRow<'_>])
    -> (super::super::Predicates, Result<Vec<Vec<Value>>>, Result<Vec<Vec<Value>>>) {
    use super::super::single_batch;
    let execution = execution();
    let memory = execution.context.memory();
    let (schema, batch) = conjunct_rows(rows, memory);
    let predicates = super::super::Predicates::conjunction(Arc::new(schema.clone()), conjuncts).unwrap().unwrap();
    let staged = drained(BatchFilter::admitted(single_batch(Some(batch), Arc::clone(&execution.context)), &predicates, execution.clone())).await;
    let whole = conjuncts.iter().cloned().reduce(|left, right| Expr::binary(BinaryOp::And, left, right)).unwrap();
    let (schema, batch) = conjunct_rows(rows, memory);
    let row_path = drained(BatchFilter::new(single_batch(Some(batch), Arc::clone(&execution.context)), schema, whole, execution.clone()).unwrap()).await;
    (predicates, staged, row_path)
}

fn conjunct_columns() -> [Expr; 3] {
    let integer = LogicalType::Scalar(ScalarType::I64).maybe();
    [Expr::column(ColumnId(0), integer.clone()), Expr::column(ColumnId(1), integer), Expr::column(ColumnId(2), LogicalType::Scalar(ScalarType::Utf8).maybe())]
}

/// `reverse(s) = 'zz' OR 10 / y > 1`, which binds nowhere but the row evaluator, and divides by zero where `s` leaves it open.
fn unbound_dividing(y: &Expr, s: &Expr) -> Expr {
    let reversed = Expr::call(rtdb_plan::ScalarId::Reverse, vec![s.clone()]).unwrap();
    Expr::binary(BinaryOp::Or,
        Expr::binary(BinaryOp::Eq, reversed, Expr::Literal(Value::Utf8("zz".into()))),
        Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(10), y.clone()), int(1)))
}

#[tokio::test]
async fn a_conjunction_binds_as_one_program_and_evaluates_consistently() {
    let [x, y, s] = conjunct_columns();
    let bound = Expr::binary(BinaryOp::Eq, x, int(1));
    let unbound = unbound_dividing(&y, &s);
    let schema = conjunct_rows(&[], &MemoryBudget::new(1 << 20)).0;
    assert!(rtdb_eval::Program::bind_builtin(&bound, &schema).is_ok());
    assert!(rtdb_eval::Program::bind_builtin(&unbound, &schema).is_ok());
    let rows = [(Some(1), Some(2), Some("a")), (Some(2), Some(0), Some("a")), (Some(1), Some(20), Some("a")), (None, Some(5), None), (Some(1), Some(0), Some("zz"))];
    let (predicates, staged, row_path) = staged_and_whole(&[bound, unbound], &rows).await;
    assert_eq!(predicates.compiled.len(), 1, "the conjunction binds whole as one stage");
    let staged = staged.unwrap();
    assert_eq!(staged, row_path.unwrap());
    assert_eq!(staged.len(), 2);
}

#[tokio::test]
async fn a_conjunct_that_can_fail_is_not_reached_where_an_earlier_one_is_unknown() {
    let [x, y, s] = conjunct_columns();
    let bound = Expr::binary(BinaryOp::Eq, x.clone(), int(1));
    let unbound = unbound_dividing(&y, &s);
    let rows = [(Some(1), Some(2), Some("a")), (None, Some(0), Some("a"))];
    let (_, staged, row_path) = staged_and_whole(&[bound.clone(), unbound.clone()], &rows).await;
    let expected = row_path.expect_err("the conjunction divides by zero where `x` is unknown");
    assert_eq!(expected.code.name, "rtdb.lang/division-by-zero");
    assert_eq!(staged.unwrap().len(), 1, "the scan divides only for the row that `x` passes");

    let rows = [(Some(2), Some(0), Some("a")), (None, Some(5), None), (Some(1), Some(2), None)];
    let (_, staged, row_path) = staged_and_whole(&[bound, unbound.clone()], &rows).await;
    assert_eq!(staged.unwrap(), row_path.unwrap(), "a false conjunct keeps a later one from its row");

    let bound_dividing = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(8), x), int(1));
    let rows = [(Some(2), Some(2), Some("a")), (Some(0), None, None)];
    let (predicates, staged, row_path) = staged_and_whole(&[unbound, bound_dividing], &rows).await;
    assert_eq!(predicates.compiled.len(), 1, "the conjunction binds whole as one stage");
    let expected = row_path.expect_err("the conjunction divides by zero where the earlier conjunct is unknown");
    assert_eq!(expected.code.name, "rtdb.lang/division-by-zero");
    assert_eq!(staged.unwrap().len(), 1);
}

#[tokio::test]
async fn a_folded_same_column_and_binds_through_program() {
    let [x, _, s] = conjunct_columns();
    let length = Expr::call(rtdb_plan::ScalarId::Length, vec![s.clone()]).unwrap();
    let reversed = Expr::call(rtdb_plan::ScalarId::Reverse, vec![s.clone()]).unwrap();
    let unbound = Expr::binary(BinaryOp::Or,
        Expr::binary(BinaryOp::Eq, reversed, Expr::Literal(Value::Utf8("zz".into()))),
        Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(10), length), int(1)));
    let bound = Expr::binary(BinaryOp::NotEq, s.clone(), Expr::Literal(Value::Utf8("b".into())));
    let schema = conjunct_rows(&[], &MemoryBudget::new(1 << 20)).0;
    assert!(rtdb_eval::Program::bind_builtin(&bound, &schema).is_ok());
    assert!(rtdb_eval::Program::bind_builtin(&unbound, &schema).is_ok());
    let folded = Expr::binary(BinaryOp::And, bound.clone(), unbound.clone());

    let rows = [(Some(1), None, Some("a")), (Some(2), None, Some("b")), (Some(3), None, None), (Some(4), None, Some("zz")), (None, None, Some("abcdefghijklmnop"))];
    let (predicates, staged, row_path) = staged_and_whole(std::slice::from_ref(&folded), &rows).await;
    assert_eq!(predicates.compiled.len(), 1, "the conjunction binds whole as one stage");
    let staged = staged.unwrap();
    assert_eq!(staged, row_path.unwrap());
    assert_eq!(staged.len(), 2);

    let conjuncts = [folded, Expr::binary(BinaryOp::Gt, x, int(0))];
    let rows = [(Some(1), None, Some("a")), (Some(-1), None, Some("")), (Some(1), None, Some("b"))];
    let (_, staged, row_path) = staged_and_whole(&conjuncts, &rows).await;
    let expected = row_path.expect_err("the folded AND divides by zero at the empty `s`");
    assert_eq!(staged.expect_err("so do the stages").code, expected.code);
}

#[tokio::test]
async fn arrow_wave4_selected_boolean_projection_and_filter_match_scalar_evaluation() {
    use {rtdb_columnar::{BatchCursor, Column, ColumnBatch, SelectedColumn}, super::BatchExpressions};
    let execution = execution();
    let context = &execution.context;
    let ty = LogicalType::Scalar(ScalarType::F32).maybe();
    let field = field(0, ty.clone());
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let predicate = Expr::binary(BinaryOp::Lt, field.expression(), Expr::Literal(Value::F32(0.0)));
    let array = Arc::new(arrow_array::Float32Array::from(vec![Some(-0.0), None, Some(1.0)]));
    let nullable = Arc::new(rtdb_columnar::to_field(&field.name, &ty).unwrap());
    let column = Column::Selected(SelectedColumn::new(
        vec![Some((array, nullable, Some(ty), None)), None],
        Arc::new(vec![(1, 0), (0, 2), (0, 0), (0, 1)]),
    ));
    let batch = ColumnBatch::settled(vec![column], 4, context.memory().reserve(4096).unwrap()).unwrap();
    let scope = execution.scope().unwrap();
    let mut expected = Vec::new();
    for row in 0..batch.len {
        expected.push(execution.evaluate(&scope, &predicate, &schema, &[batch.columns[0].value(row).unwrap()]).await.unwrap());
        scope.reset().unwrap();
    }
    let mask = typed_predicate_mask(&batch, &predicate, &schema, &execution).unwrap();
    assert_eq!(mask, expected.iter().map(|value| *value == Value::Bool(true)).collect::<Vec<_>>());
    let input = super::super::single_batch(Some(batch), context.clone());
    let mut projections = BatchExpressions::new(input, schema, vec![predicate], execution.clone()).unwrap();
    let output = projections.next_batch().await.unwrap().unwrap();
    assert!(matches!(&output.columns[0], Column::Arrow { array, .. } if array.data_type() == &arrow_schema::DataType::Boolean));
    assert_eq!((0..output.len).map(|row| output.columns[0].value(row).unwrap()).collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn arrow_wave4_selected_checked_arithmetic_reports_overflow() {
    use {rtdb_columnar::{BatchCursor, Column, ColumnBatch, SelectedColumn}, super::BatchExpressions};
    let execution = execution();
    let context = &execution.context;
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let field = field(0, ty.clone());
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let expression = Expr::binary(BinaryOp::Add, field.expression(), Expr::Literal(Value::I64(2)));
    let array = Arc::new(arrow_array::Int64Array::from(vec![Some(40), None, Some(i64::MAX)]));
    let nullable = Arc::new(rtdb_columnar::to_field(&field.name, &ty).unwrap());
    let batch = |rows: Vec<(usize, usize)>| {
        let len = rows.len();
        let column = Column::Selected(SelectedColumn::new(
            vec![Some((array.clone(), nullable.clone(), Some(ty.clone()), None)), None],
            Arc::new(rows),
        ));
        ColumnBatch::settled(vec![column], len, context.memory().reserve(4096).unwrap()).unwrap()
    };
    let selected = batch(vec![(1, 0), (0, 0), (0, 1)]);
    let (result, _owner) = execution.eval_expr_column(&expression, &schema, &selected).unwrap();
    let expected = [Value::Null, Value::I64(42), Value::Null];
    assert_eq!((0..selected.len).map(|row| result.value(row).unwrap()).collect::<Vec<_>>(), expected);
    let selected = batch(vec![(0, 1), (0, 2), (0, 0)]);
    let input = super::super::single_batch(Some(selected), context.clone());
    let mut projection = BatchExpressions::new(input, schema.clone(), vec![expression.clone(), invalid_pattern()], execution.clone()).unwrap();
    let scope = execution.scope().unwrap();
    let expected = execution.evaluate(&scope, &expression, &schema, &[Value::I64(i64::MAX)]).await.unwrap_err();
    let error = projection.next_batch().await.err().unwrap();
    assert_eq!(error.code, expected.code);
}
