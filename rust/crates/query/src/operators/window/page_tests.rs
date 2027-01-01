use super::*;
use rtdb_plan::Relation;
use super::super::EmittedRelation;
use std::collections::VecDeque;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Field;
use rtdb_storage_encoding::value::Value;
use super::super::aggregate::fixtures::{TestExecution, TestOptions};

struct Input { pages: VecDeque<Vec<Vec<Value>>>,memory: Arc<MemoryBudget> }
#[async_trait]
impl BatchCursor for Input {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(rows) = self.pages.pop_front() else { return Ok(None); };
        if rows.is_empty() { return ColumnBatch::empty_with_width(2, &self.memory).map(Some); }
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}
fn execution(batch_rows: usize) -> Arc<TestExecution> {
    Arc::new(TestExecution::new(TestOptions { batch_rows, ..Default::default() }, 1 << 26))
}
fn schema() -> Schema {
    Schema::new((0..2).map(|id|Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type: LogicalType::Scalar(ScalarType::I64) }).collect()).unwrap()
}
fn input(pages: Vec<Vec<Vec<Value>>>,execution: &TestExecution) -> BoxBatchCursor { Box::new(Input { pages: pages.into(),memory: Arc::clone(&execution.context.memory) }) }
fn row(group: i64,value: i64) -> Vec<Value> { vec![Value::I64(group),Value::I64(value)] }
fn expressions(functions: &[WindowFunction]) -> Vec<WindowExpr> {
    functions.iter().enumerate().map(|(index,function)|WindowExpr { field: Field { id: ColumnId(index as u32 + 2),name: format!("w{index}"),qualifier: None,qualified_only: false,unnamed: false,data_type: function.result_type(&schema()).unwrap() },function: function.clone() }).collect()
}

#[test]
fn selected_partition_keys_keep_the_numbers_of_earlier_flat_pages() {
    let work = execution(4);
    let memory = &work.context.memory;
    let baseline = memory.used_bytes();
    {
        let mut partitions = WindowPartitions::new(&schema(), &[ColumnId(1)], work.as_ref()).unwrap();
        let first = ColumnBatch::from_rows(&[row(0, 9), row(1, 4), row(2, 9)], memory).unwrap();
        let later = ColumnBatch::from_rows(&[row(3, 5), row(4, 9), row(5, 4)], memory).unwrap();
        let picks = Arc::new(vec![(0, 1), (0, 2), (0, 0), (0, 0)]);
        let columns = later.columns.iter().enumerate().map(|(index, column)| {
            let Column::Arrow { array, field, logical } = column else { panic!("expected an Arrow column"); };
            let source = (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(later.column_reservation(index))));
            Column::Selected(rtdb_columnar::SelectedColumn::new(vec![Some(source)], Arc::clone(&picks)))
        }).collect();
        let selected = ColumnBatch::settled(columns, picks.len(), memory.reserve(1024).unwrap()).unwrap();
        let mut tagged = ColumnBatch::from_rows(&[row(6, 9), row(7, 7)], memory).unwrap();
        for column in &mut tagged.columns {
            let Column::Arrow { field, .. } = column else { panic!("expected an Arrow column"); };
            Arc::make_mut(field).metadata_mut().insert("test", "partition");
        }
        let mut seen = Vec::new();
        for (page, flat) in [(&first, true), (&selected, true), (&later, true), (&tagged, false), (&selected, false)] {
            partitions.identify(page, BatchShape::Native, &work, |_, group, new| {
                seen.push((group, new));
                Ok(())
            }).unwrap();
            assert_eq!(matches!(partitions.index, GroupIndex::Vectorized(_)), flat);
        }
        assert_eq!(seen, [
            (0, true), (1, true), (0, false), (0, false), (1, false), (2, true), (2, false),
            (2, false), (0, false), (1, false), (0, false), (3, true),
            (0, false), (1, false), (2, false), (2, false),
        ]);
    }
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn window_shift_keeps_identity_and_cross_page_spans_after_cursor_drop() {
    let execution = execution(4);
    let baseline = execution.context.memory.used_bytes();
    let functions = [
        WindowFunction::Lag { column: ColumnId(1), offset: 0 },
        WindowFunction::Lead { column: ColumnId(1), offset: 2 },
        WindowFunction::Lag { column: ColumnId(1), offset: 2 },
    ];
    let expressions = expressions(&functions);
    assert!(expressions.iter().all(|expr| expr.field.data_type.nullable()));
    let pages = vec![
        vec![row(1, 10), row(1, 20)],
        vec![row(1, 30), row(1, 40), row(1, 50), row(1, 60)],
        vec![row(1, 70), row(1, 80)],
    ];
    let mut cursor = BatchWindow::new(BatchInput::native(input(pages, &execution)), schema(), &[], vec![], &expressions, execution.clone(), false).unwrap();
    let first = cursor.next_batch().await.unwrap().unwrap();
    let middle = cursor.next_batch().await.unwrap().unwrap();
    let last = cursor.next_batch().await.unwrap().unwrap();
    let (source, ..) = middle.columns[1].arrow_cell(0).unwrap().unwrap();
    for row in 0..2 {
        let (original, ..) = first.columns[1].arrow_cell(row).unwrap().unwrap();
        let (identity, _, _, offset) = first.columns[2].arrow_cell(row).unwrap().unwrap();
        assert!(std::ptr::eq(identity, original));
        assert_eq!(offset, row);
        let (lead, _, _, offset) = first.columns[3].arrow_cell(row).unwrap().unwrap();
        assert!(std::ptr::eq(lead, source));
        assert_eq!(offset, row);
        let (lag, _, _, offset) = last.columns[4].arrow_cell(row).unwrap().unwrap();
        assert!(std::ptr::eq(lag, source));
        assert_eq!(offset, row + 2);
    }
    let values = |batch: &ColumnBatch, position: usize| {
        (0..batch.len).map(|row| batch.columns[position].value(row).unwrap()).collect::<Vec<_>>()
    };
    assert_eq!(values(&middle, 3), [Value::I64(50), Value::I64(60), Value::I64(70), Value::I64(80)]);
    assert_eq!(values(&first, 4), [Value::Null, Value::Null]);
    assert_eq!(values(&last, 3), [Value::Null, Value::Null]);
    drop((cursor, middle));
    assert_eq!(values(&first, 3), [Value::I64(30), Value::I64(40)]);
    assert_eq!(values(&last, 4), [Value::I64(50), Value::I64(60)]);
    drop((first, last));
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn window_shifts_keep_compact_runs_and_unpolled_source_pages_alive() {
    let execution = execution(1024);
    let baseline = execution.context.memory.used_bytes();
    let functions = [
        WindowFunction::Lead { column: ColumnId(1), offset: 256 },
        WindowFunction::Lag { column: ColumnId(1), offset: 65 },
    ];
    let pages = [0..2, 2..258, 258..322, 322..386, 386..450].into_iter()
        .map(|rows| rows.map(|value| row(1, value)).collect()).collect();
    let mut cursor = BatchWindow::new(
        BatchInput::native(input(pages, &execution)), schema(), &[], vec![], &expressions(&functions), execution.clone(), false,
    ).unwrap();
    let first = cursor.next_batch().await.unwrap().unwrap();
    let shifted = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!((first.len, shifted.len), (2, 256));
    let lag_source = Arc::downgrade(first.column_reservation(1));
    for position in [2, 3] {
        assert!(shifted.column_reservation(position).bytes() < 2048);
    }
    drop((first, cursor));
    assert!(lag_source.upgrade().is_some());
    let lead = &shifted.columns[2];
    let lag = &shifted.columns[3];
    for index in 0..shifted.len {
        assert_eq!(lead.value(index).unwrap(), if index < 192 { Value::I64(258 + index as i64) } else { Value::Null });
        assert_eq!(lag.value(index).unwrap(), if index < 63 { Value::Null } else { Value::I64(index as i64 - 63) });
    }
    drop(shifted);
    assert!(lag_source.upgrade().is_none());
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn window_shifts_keep_both_partition_edges_within_one_output_page() {
    let execution = execution(3);
    let baseline = execution.context.memory.used_bytes();
    let functions = [
        WindowFunction::Lead { column: ColumnId(1), offset: 1 },
        WindowFunction::Lag { column: ColumnId(1), offset: 1 },
    ];
    let pages = [0..3, 3..6, 6..9, 9..10].into_iter()
        .map(|rows| rows.map(|value| row(value / 5, value)).collect()).collect();
    let mut cursor = BatchWindow::new(
        BatchInput::native(input(pages, &execution)), schema(), &[ColumnId(0)], vec![], &expressions(&functions), execution.clone(), false,
    ).unwrap();
    let first = cursor.next_batch().await.unwrap().unwrap();
    let boundary = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!((first.len, boundary.len), (3, 3));
    let preceding = Arc::downgrade(first.column_reservation(1));
    drop((first, cursor));
    assert!(preceding.upgrade().is_some());
    let values = |position: usize| (0..boundary.len).map(|row| boundary.columns[position].value(row).unwrap()).collect::<Vec<_>>();
    assert_eq!(values(1), [Value::I64(3), Value::I64(4), Value::I64(5)]);
    assert_eq!(values(2), [Value::I64(4), Value::Null, Value::I64(6)]);
    assert_eq!(values(3), [Value::I64(2), Value::I64(3), Value::Null]);
    drop(boundary);
    assert!(preceding.upgrade().is_none());
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn window_shift_gathers_mixed_source_layouts_in_order() {
    let execution = execution(4);
    let functions = [WindowFunction::Lead { column: ColumnId(1), offset: 2 }];
    let mut fields = schema().fields().to_vec();
    fields[1].data_type = fields[1].data_type.join(&Value::Bool(true).logical_type());
    let schema = Schema::new(fields).unwrap();
    let mut shifts = expressions(&functions);
    shifts[0].field.data_type = functions[0].result_type(&schema).unwrap();
    let pages = vec![vec![row(1, 0), row(1, 1)], vec![row(1, 2)], vec![vec![Value::I64(1), Value::Bool(true)]]];
    let mut cursor = BatchWindow::new(BatchInput::native(input(pages, &execution)), schema, &[], vec![], &shifts, execution.clone(), false).unwrap();
    let first = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert_eq!(first.len, 2);
    assert_eq!(first.columns[2].value(0).unwrap(), Value::I64(2));
    assert_eq!(first.columns[2].value(1).unwrap(), Value::Bool(true));
}

#[tokio::test]
async fn window_shift_packs_only_the_borrowed_evaluated_span() {
    struct Batches(VecDeque<ColumnBatch>);
    #[async_trait]
    impl BatchCursor for Batches {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.pop_front()) }
    }

    let execution = execution(4);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let mut value = schema().fields()[1].clone();
    value.data_type = LogicalType::Scalar(ScalarType::Utf8)
        .join(&LogicalType::Scalar(ScalarType::Bool)).maybe();
    let schema = Schema::new(vec![value]).unwrap();
    let function = WindowFunction::Lead { column: ColumnId(1), offset: 3 };
    let mut shifts = expressions(&[function]);
    shifts[0].field.data_type = function.result_type(&schema).unwrap();
    let batch = |values: Vec<Value>| {
        let len = values.len();
        let (column, charge) = rtdb_columnar::pack_evaluated_column(&values, memory).unwrap();
        ColumnBatch::settled(vec![column], len, charge).unwrap()
    };
    let text = Value::Utf8("borrowed".repeat(64));
    let first = batch(vec![Value::Null, Value::Null]);
    let second = batch(vec![Value::Bool(true), text.clone(), Value::Null, Value::Bool(false)]);
    let source = Arc::downgrade(second.column_reservation(0));
    let input = Box::new(Batches(VecDeque::from([first, second])));
    let mut cursor = BatchWindow::new(BatchInput::native(input), schema, &[], vec![], &shifts, execution.clone(), false).unwrap();
    let first = cursor.next_batch().await.unwrap().unwrap();
    let second = cursor.next_batch().await.unwrap().unwrap();
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop((second, cursor));
    assert!(source.upgrade().is_none());
    assert_eq!(first.len, 2);
    assert!(matches!(&first.columns[1], Column::Arrow { array, .. } if array.data_type() == &arrow_schema::DataType::Utf8));
    assert_eq!(first.columns[1].value(0).unwrap(), text);
    assert_eq!(first.columns[1].value(1).unwrap(), Value::Null);
    assert!(memory.used_bytes() > baseline);
    drop(first);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn columnar_window_validates_unprojected_bottom_cells_before_emitting_ordinals() {
    use arrow_array::NullArray;
    use rtdb_columnar::Column;
    struct Batches(Option<ColumnBatch>);
    #[async_trait]
    impl BatchCursor for Batches {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.take()) }
    }

    let execution = execution(1);
    let baseline = execution.context.memory.used_bytes();
    let logical = LogicalType::Nothing;
    let field = rtdb_columnar::to_field("bottom", &logical).unwrap();
    let column = Column::Arrow { array: Arc::new(NullArray::new(1)), field: Arc::new(field), logical: Some(logical) };
    let batch = ColumnBatch::settled(vec![column], 1, execution.context.memory.reserve(1024).unwrap()).unwrap();
    let mut cursor = BatchWindow::new(BatchInput::native(Box::new(Batches(Some(batch)))), Schema::default(), &[], vec![],
        &expressions(&[WindowFunction::RowNumber]), execution.clone(), false).unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.columnar/zero-leg-read");
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn window_columns_share_complete_partitioned_input_and_publish_once() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
        let order = vec![SortExpr { expr: schema().fields()[1].expression(),descending: false,nulls_first: false }];
        let functions = [WindowFunction::RowNumber,WindowFunction::Lead { column: ColumnId(1),offset: 1 },WindowFunction::Lag { column: ColumnId(1),offset: 1 }];
        let mut cursor = BatchWindow::new(BatchInput::native(input(vec![vec![row(1,3),row(2,4)],vec![],vec![row(1,1),row(2,2)]],&execution)),schema(), &[ColumnId(0)], order, &expressions(&functions), execution.clone(), false).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
        }
        drop(cursor);execution.context.spill_release().await;
        assert_eq!(actual, [
            vec![Value::I64(1),Value::I64(1),Value::I64(1),Value::I64(3),Value::Null],
            vec![Value::I64(1),Value::I64(3),Value::I64(2),Value::Null,Value::I64(1)],
            vec![Value::I64(2),Value::I64(2),Value::I64(1),Value::I64(4),Value::Null],
            vec![Value::I64(2),Value::I64(4),Value::I64(2),Value::Null,Value::I64(2)],
        ]);
        assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[tokio::test]
async fn later_window_column_overflow_discards_completed_prior_column_and_sorted_input() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let functions = [WindowFunction::RowNumber,WindowFunction::Lead { column: ColumnId(1),offset: i64::MAX as u64 }];
    let mut cursor = BatchWindow::new(BatchInput::native(input(vec![vec![row(1,1)],vec![row(1,2)]],&execution)),schema(), &[], vec![], &expressions(&functions), execution.clone(), false).unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query/window-offset");
    assert!(cursor.next_batch().await.unwrap().is_none());drop(cursor);
    execution.context.spill_release().await;assert_eq!(execution.context.memory.used_bytes(),baseline);
}


#[tokio::test]
async fn partition_hash_precedes_cross_unit_timestamp_equality() {
    use rtdb_storage_encoding::logical::TimeUnit;

    let execution = execution(1);
    let first = Value::instant(i64::MAX, TimeUnit::Second, "UTC");
    let second = Value::instant(0, TimeUnit::Millisecond, "UTC");
    let mut key = schema().fields()[0].clone();
    key.data_type = first.logical_type().join(&second.logical_type());
    let schema = Schema::new(vec![key]).unwrap();
    let input = input(vec![vec![vec![first], vec![second]]], &execution);
    let mut window = BatchWindow::new(BatchInput::native(input), schema, &[ColumnId(0)], vec![],
        &expressions(&[WindowFunction::RowNumber]), execution.clone(), false).unwrap();
    let mut ranks = Vec::new();
    while let Some(batch) = window.next_batch().await.unwrap() {
        ranks.extend((0..batch.len).map(|row| batch.columns[1].value(row).unwrap()));
    }
    assert_eq!(ranks, [Value::I64(1), Value::I64(1)]);
}

#[tokio::test]
async fn window_assigns_nullable_composite_partitions_in_first_seen_order() {
    let execution = execution(2);
    let baseline = execution.context.memory.used_bytes();
    let pages = vec![
        vec![vec![Value::I64(7), Value::Null], row(8, 4)],
        vec![row(7, 4), vec![Value::I64(7), Value::Null], row(8, 4)],
    ];
    let mut fields = schema().fields().to_vec();
    fields[1].data_type = fields[1].data_type.clone().maybe();
    let schema = Schema::new(fields).unwrap();
    let mut cursor = BatchWindow::new(
        BatchInput::native(input(pages, &execution)), schema, &[ColumnId(1), ColumnId(0)], vec![],
        &expressions(&[WindowFunction::RowNumber]), execution.clone(), false,
    ).unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        actual.extend((0..batch.len).map(|row| batch.columns.iter()
            .map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
    }
    assert_eq!(actual, [
        vec![Value::I64(7), Value::Null, Value::I64(1)],
        vec![Value::I64(7), Value::Null, Value::I64(2)],
        vec![Value::I64(8), Value::I64(4), Value::I64(1)],
        vec![Value::I64(8), Value::I64(4), Value::I64(2)],
        vec![Value::I64(7), Value::I64(4), Value::I64(1)],
    ]);
    drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn incompatible_physical_window_order_key_replays_the_prefix_and_tail() {
    use rtdb_plan::{Expr, Relation, RelationNode};

    let execution = execution(1);
    let baseline = execution.context.memory.used_bytes();
    let schema = schema();
    let [partition, value] = schema.fields() else { unreachable!() };
    let sort_key = |expr| SortExpr { expr, descending: false, nulls_first: false };
    let partition_by = [partition.id];
    let order_by = vec![sort_key(value.expression())];
    let source = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
        rows: vec![vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(10))]],
    }).unwrap());
    let plan = Arc::new(Relation::new(schema.clone(), RelationNode::Sort {
        input: source, order_by: vec![sort_key(partition.expression()), order_by[0].clone()],
    }).unwrap());
    let runtime = EmittedRelation::derive(plan, execution.expressions.parameters.types(), &execution.context.memory).unwrap();
    let planned = rtdb_plan::WindowInputOrder::plan(runtime.physical(), &partition_by, &order_by).unwrap();
    let proof = InputOrder::from_plan(&planned, &execution.context.memory).unwrap();
    let pages = vec![vec![row(1, 10)], vec![vec![Value::I64(1), Value::I32(2)]], vec![row(2, 3)]];
    let mut cursor = BatchWindow::with_input_order(
        BatchInput::native(input(pages, &execution)), schema, &partition_by, order_by, &expressions(&[WindowFunction::RowNumber]), execution.clone(), false, Some(proof),
    ).unwrap();
    let mut result = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        result.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
    }
    assert_eq!(result, [
        vec![Value::I64(1), Value::I32(2), Value::I64(1)],
        vec![Value::I64(1), Value::I64(10), Value::I64(2)],
        vec![Value::I64(2), Value::I64(3), Value::I64(1)],
    ]);
    drop((cursor, runtime));
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn later_nonempty_page_after_a_short_page_replays_the_same_keyed_stream() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_plan::{Expr, RelationNode};

    struct CountedInput {
        cursor: BoxBatchCursor,
        pulls: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl BatchCursor for CountedInput {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            self.pulls.fetch_add(1, Ordering::Relaxed);
            self.cursor.next_batch().await
        }
    }

    for sort_memory_bytes in [1, 64 << 20] {
        let execution = Arc::new(TestExecution::new(TestOptions { batch_rows: 2, sort_memory_bytes }, 1 << 26));
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let schema = schema();
        let order_by = vec![SortExpr { expr: schema.fields()[0].expression(), descending: false, nulls_first: false }];
        let pages = vec![vec![row(2, 20), row(2, 21)], vec![row(2, 22)], vec![], vec![row(1, 10), row(2, 23)], vec![row(3, 30)]];
        let source = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
            rows: pages.iter().flatten().map(|row| row.iter().cloned().map(Expr::Literal).collect()).collect(),
        }).unwrap());
        let sorted = Arc::new(Relation::new(schema.clone(), RelationNode::Sort { input: source, order_by: order_by.clone() }).unwrap());
        let runtime = EmittedRelation::derive(sorted, execution.expressions.parameters.types(), memory).unwrap();
        let planned = rtdb_plan::WindowInputOrder::plan(runtime.physical(), &[], &order_by).unwrap();

        for try_reuse in [false, true] {
            let proof = try_reuse.then(|| InputOrder::from_plan(&planned, memory).unwrap());
            let pulls = Arc::new(AtomicUsize::new(0));
            let source = Box::new(CountedInput { cursor: input(pages.clone(), &execution), pulls: Arc::clone(&pulls) });
            let mut cursor = BatchWindow::with_input_order(BatchInput::native(source), schema.clone(), &[], order_by.clone(),
                &expressions(&[WindowFunction::RowNumber]), execution.clone(), false, proof).unwrap();
            let mut rows = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                rows.extend((0..batch.len).map(|row| (batch.columns[1].value(row).unwrap(), batch.columns[2].value(row).unwrap())));
            }
            let expected = [10, 20, 21, 22, 23, 30].into_iter().zip(1..=6)
                .map(|(value, position)| (Value::I64(value), Value::I64(position))).collect::<Vec<_>>();
            assert_eq!(rows, expected, "{try_reuse}, {sort_memory_bytes}");
            assert_eq!(pulls.load(Ordering::Relaxed), pages.len() + 1, "{try_reuse}, {sort_memory_bytes}");
            execution.context.spill_release().await;
            assert_eq!(execution.context.spill_peak_bytes() > 0, sort_memory_bytes == 1);
        }
        drop(runtime);
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn late_window_inventory_refusal_reaches_replay_reservation_before_the_tail() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_plan::{Expr, RelationNode};

    struct PressuredInput {
        pages: VecDeque<ColumnBatch>,
        pulls: Arc<AtomicUsize>,
        memory: Arc<MemoryBudget>,
        _pressure: Option<Arc<MemoryReservation>>,
    }

    #[async_trait]
    impl BatchCursor for PressuredInput {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            if self.pulls.fetch_add(1, Ordering::Relaxed) == 1 {
                self._pressure = Some(self.memory.reserve(self.memory.available_bytes())?);
            }
            Ok(self.pages.pop_front())
        }
    }

    let execution = execution(1);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let schema = schema();
    let order_by = vec![SortExpr { expr: schema.fields()[0].expression(), descending: false, nulls_first: false }];
    let rows = [row(1, 10), row(2, 20), row(3, 30)];
    let pages = rows.iter().map(|row| ColumnBatch::from_rows(std::slice::from_ref(row), memory).unwrap()).collect::<VecDeque<_>>();
    let source = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
        rows: rows.into_iter().map(|row| row.into_iter().map(Expr::Literal).collect()).collect(),
    }).unwrap());
    let sorted = Arc::new(Relation::new(schema.clone(), RelationNode::Sort { input: source, order_by: order_by.clone() }).unwrap());
    let runtime = EmittedRelation::derive(sorted, execution.expressions.parameters.types(), memory).unwrap();
    let planned = rtdb_plan::WindowInputOrder::plan(runtime.physical(), &[], &order_by).unwrap();
    let proof = InputOrder::from_plan(&planned, memory).unwrap();
    assert!(pages.iter().all(|page| proof.admits(page)));
    let pulls = Arc::new(AtomicUsize::new(0));
    let input = PressuredInput { pages, pulls: Arc::clone(&pulls), memory: Arc::clone(memory), _pressure: None };
    let mut cursor = BatchWindow::with_input_order(BatchInput::native(Box::new(input)), schema, &[], order_by,
        &expressions(&[WindowFunction::RowNumber]), execution.clone(), false, Some(proof)).unwrap();

    let error = cursor.next_batch().await.err().expect("the replay reservation must refuse before ranks are emitted");
    assert_eq!(error.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
    let limit = memory.limit_bytes();
    let replay_reservation = format!("Cannot reserve 256 bytes from budget {limit} with ");
    assert!(error.message.as_deref().is_some_and(|message| message.starts_with(&replay_reservation)), "{error:?}");
    assert!(cursor.next_batch().await.unwrap().is_none());
    assert_eq!(pulls.load(Ordering::Relaxed), 2);
    assert_eq!(execution.context.spill_peak_bytes(), 0);
    drop((cursor, runtime));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn later_selected_window_key_checks_each_backing_layout_before_any_output() {
    use rtdb_columnar::{EXTENSION_NAME_KEY, gather_column_cells};
    use rtdb_plan::{WindowInputOrder, WindowKeyLayout};
    use rtdb_storage_encoding::id::Keyword;

    struct Pages(VecDeque<ColumnBatch>);
    #[async_trait]
    impl BatchCursor for Pages {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.pop_front()) }
    }

    for sort_memory_bytes in [1, 64 << 20] {
        let execution = Arc::new(TestExecution::new(TestOptions { batch_rows: 2, sort_memory_bytes }, 1 << 26));
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let mut fields = schema().fields().to_vec();
        fields[0].data_type = LogicalType::Scalar(ScalarType::Utf8);
        let schema = Schema::new(fields).unwrap();
        let order_by = vec![SortExpr { expr: schema.fields()[0].expression(), descending: false, nulls_first: false }];
        let start = ColumnBatch::from_rows(&[
            vec![Value::Utf8("a".into()), Value::I64(10)], vec![Value::Utf8("b".into()), Value::I64(11)],
        ], memory).unwrap();
        let backings = [
            ColumnBatch::from_rows(&[vec![Value::Utf8("c".into())]], memory).unwrap(),
            ColumnBatch::from_rows(&[vec![Value::Keyword(Keyword::from_name("d"))]], memory).unwrap(),
        ];
        let (key, owner) = gather_column_cells(|index| &backings[index], [Some((0, 0)), Some((1, 0))].into_iter(), 2, 0, true, memory).unwrap();
        let Column::Selected(selected) = &key else { panic!("expected a selected window key") };
        assert_eq!(selected.source_layouts().map(|(_, field, _)| field.metadata().contains_key(EXTENSION_NAME_KEY)).collect::<Vec<_>>(), [false, true]);
        let mut later = ColumnBatch::with_column_capacity(2, 2, memory).unwrap();
        later.append_funded_column(key, owner, memory).unwrap();
        let ids = ColumnBatch::from_rows(&[vec![Value::I64(12)], vec![Value::I64(13)]], memory).unwrap();
        later.append_funded_column(ids.columns[0].duplicate(), Arc::clone(ids.column_reservation(0)), memory).unwrap();
        let mut failures = Vec::new();
        for try_reuse in [false, true] {
            let proof = try_reuse.then(|| InputOrder::from_plan(&WindowInputOrder { keys: vec![(0, WindowKeyLayout::Utf8)] }, memory).unwrap());
            let pages = [start.try_clone(memory).unwrap(), later.try_clone(memory).unwrap()];
            let mut cursor = BatchWindow::with_input_order(BatchInput::native(Box::new(Pages(pages.into()))), schema.clone(), &[], order_by.clone(),
                &expressions(&[WindowFunction::RowNumber]), execution.clone(), false, proof).unwrap();
            let error = cursor.next_batch().await.err().expect("the mixed key storage must refuse before ranks are emitted");
            assert_eq!(error.code, rtdb_lang::errors::FUNCTION_TYPE_MISMATCH);
            failures.push(error);
            assert!(cursor.next_batch().await.unwrap().is_none());
        }
        assert_eq!(failures[0], failures[1], "{sort_memory_bytes}");
        drop((start, later, backings, ids));
        execution.context.spill_release().await;
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn timestamp_partition_order_reuses_stable_peers_across_pages() {
    let time = |value| Value::instant(value, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC");
    partition_order_is_reused([time(-1), time(-1), time(-1), time(0)]).await;
}

#[tokio::test]
async fn float_partition_order_reuses_one_partition_of_both_zeros() {
    partition_order_is_reused([-0.0, 0.0, -0.0, 1.0].map(Value::F64)).await;
    partition_order_is_reused([2.0, 2.0, 2.0, f64::NAN].map(Value::F64)).await;
}

/// Reuses the sorted order of `keys`, the first three of which are one partition.
async fn partition_order_is_reused(keys: [Value; 4]) {
    use rtdb_plan::{Expr, Relation, RelationNode};

    let execution = execution(2);
    let baseline = execution.context.memory.used_bytes();
    let mut fields = schema().fields().to_vec();
    fields[0].data_type = keys[0].logical_type();
    let schema = Schema::new(fields).unwrap();
    let partition = &schema.fields()[0];
    let partition_by = [partition.id];
    let [first, second, third, last] = keys;
    let pages = vec![
        vec![vec![first, Value::I64(12)], vec![second, Value::I64(11)]],
        vec![vec![third, Value::I64(10)], vec![last, Value::I64(9)]],
    ];
    let source = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
        rows: pages.iter().flatten().map(|row| row.iter().cloned().map(Expr::Literal).collect()).collect(),
    }).unwrap());
    let sorted = Arc::new(Relation::new(schema.clone(), RelationNode::Sort {
        input: source, order_by: vec![SortExpr { expr: partition.expression(), descending: false, nulls_first: false }],
    }).unwrap());
    let runtime = EmittedRelation::derive(sorted, execution.expressions.parameters.types(), &execution.context.memory).unwrap();
    let planned = rtdb_plan::WindowInputOrder::plan(runtime.physical(), &partition_by, &[]).unwrap();
    let proof = InputOrder::from_plan(&planned, &execution.context.memory).unwrap();
    struct ReusedObservation(std::sync::atomic::AtomicU64);
    impl super::super::trace::OperatorObservation for ReusedObservation {
        fn set_value(&self, counter: super::super::trace::OperatorCounter, value: u64) {
            if counter == super::super::trace::OperatorCounter::InputOrderReused {
                self.0.store(value, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    let observation = Arc::new(ReusedObservation(std::sync::atomic::AtomicU64::new(0)));
    let mut cursor = BatchWindow::with_input_order(
        BatchInput::native(input(pages, &execution)), schema, &partition_by, vec![], &expressions(&[WindowFunction::RowNumber]), execution.clone(), true, Some(proof),
    ).unwrap().observing(Arc::clone(&observation) as Arc<dyn super::super::trace::OperatorObservation>);
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        rows.extend((0..batch.len).map(|row| (batch.columns[1].value(row).unwrap(), batch.columns[2].value(row).unwrap())));
    }
    assert_eq!(observation.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(rows, [(Value::I64(12), Value::I64(1)), (Value::I64(11), Value::I64(2)), (Value::I64(10), Value::I64(3)), (Value::I64(9), Value::I64(1))]);
    drop((cursor, runtime));
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}
