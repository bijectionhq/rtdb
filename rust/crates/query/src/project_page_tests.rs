use super::*;
use {rtdb_query_columnar::{BatchCursor, ColumnBatch}, crate::columnar::{BatchExpressions, BatchFilter}, rtdb_query_columnar::BatchProject};
use rtdb_plan::{OwnedPage, OwnedRow, PageBuilder, PageCursor};
use rtdb_columnar::MemoryBudget;
use rtdb_plan::{BinaryOp,ColumnId,Field};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{LogicalType,ScalarType,Timestamp};
use tokio_util::sync::CancellationToken;
use rtdb_query_functions::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions,context::OuterRows};

struct Input { rows: Option<Vec<i64>>,memory: Arc<MemoryBudget> }
#[async_trait]
impl PageCursor for Input {
    async fn next_page(&mut self) -> Result<Option<OwnedPage>> {
        let Some(rows) = self.rows.take() else { return Ok(None); };
        let mut page = PageBuilder::new(rows.len(),&self.memory)?;
        for row in rows { page.push(OwnedRow::new(vec![Value::I64(row)],&self.memory)?)?; }
        Ok(Some(page.finish()))
    }
}
fn execution() -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()),1 << 20)), rtdb_index_reader::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)]),false).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 26),Timestamp(0),"UTC",QueryOptions { batch_rows: 1,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}
fn field(id: u32,data_type: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type } }
fn cursor(rows: Option<Vec<i64>>, expressions: Vec<Expr>, execution: &Execution) -> BatchExpressions {
    let schema = Schema::new(vec![field(0,LogicalType::Scalar(ScalarType::I64))]).unwrap();
    BatchExpressions::new(
        Box::new(BatchInput(Input { rows, memory: Arc::clone(&execution.context.memory) })),
        schema, expressions, execution.clone(),
    )
}

struct BatchInput(Input);
#[async_trait]
impl BatchCursor for BatchInput {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.0.next_page().await?.map(|page| ColumnBatch::from_page(&page, &self.0.memory)).transpose()
    }
}

fn int(value: i64) -> Expr { Expr::Literal(Value::I64(value)) }
fn invalid_pattern() -> Expr {
    Expr::regex_replace(Expr::Literal(Value::Utf8("value".into())),rtdb_plan::RegexReplacement {
        pattern: raw_literal(Value::Utf8("[".into())),
        replacement: raw_literal(Value::Utf8("replacement".into())),
        ..Default::default()
    })
}

#[tokio::test]
async fn utf8_concat_writes_join_selections_within_the_output_page_budget() {
    use arrow_array::{Array, RecordBatch, StringArray};
    use {rtdb_query_columnar::Column, rtdb_query_columnar::single_batch};

    let execution = execution();
    let memory = &execution.context.memory;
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
        ColumnBatch::from_owned(rtdb_columnar::OwnedBatch::new(record, memory).unwrap()).unwrap()
    };
    let batch = ColumnBatch::cross(&page(&names), &page(&labels), names.len() * labels.len(), &execution.context).unwrap();
    let pressure = memory.reserve(memory.available_bytes() - (64 << 10)).unwrap();
    let expression = Expr::binary(BinaryOp::Concat, left.expression(), right.expression());
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut cursor = BatchExpressions::new(input, schema, vec![expression], execution.clone());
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
        Expr::Cast {
            expr: Box::new(Expr::binary(BinaryOp::Divide, int(1), int(0))),
            target: rtdb_plan::CastTarget::fixed(LogicalType::Scalar(ScalarType::Utf8)),
        });
    let mut cursor = cursor(Some(vec![1]), vec![binary, nullable], &execution);
    let output = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(output.columns[0].value(0).unwrap(), Value::Binary(vec![0, 255, 128, 0]));
    assert_eq!(output.columns[1].value(0).unwrap(), Value::Null);
}

#[tokio::test]
async fn utf8_concat_supplies_grouping_top_k_and_spilling_sort_keys() {
    use arrow_schema::DataType;
    use rtdb_sql::PrepareOptions;
    use crate::PreparedQuery;

    let mut execution = execution();
    Arc::get_mut(&mut execution.context).unwrap().options.sort_memory_bytes = 1;
    let fixture = "WITH acc AS (SELECT 1 AS _id, 'z' AS name UNION ALL SELECT 2, 'é' \
        UNION ALL SELECT 3, '🦀' UNION ALL SELECT 4, NULL), \
        small AS (SELECT '' AS label UNION ALL SELECT 'β' UNION ALL SELECT 'β' UNION ALL SELECT NULL) ";
    let query = |sql| {
        let sql = format!("{fixture}{sql}");
        let prepared = rtdb_sql::prepare(&sql, &execution.context.catalog, &PrepareOptions::default()).unwrap();
        PreparedQuery::from_prepared(prepared, &execution.context.memory).unwrap()
    };
    let text = |value: &str| Value::Utf8(value.into());
    let cases = [
        ("SELECT a._id, a.name || b.label AS nn FROM acc a JOIN small b ON true ORDER BY nn DESC NULLS LAST LIMIT 5",
            vec![DataType::Int64, DataType::Utf8],
            vec![vec![Value::I64(3), text("🦀β")], vec![Value::I64(3), text("🦀β")], vec![Value::I64(3), text("🦀")],
                vec![Value::I64(2), text("éβ")], vec![Value::I64(2), text("éβ")]]),
        ("SELECT a.name || b.label AS k, COUNT(*) FROM acc a JOIN small b ON true GROUP BY a.name || b.label \
            ORDER BY 2 DESC, 1 NULLS LAST LIMIT 5",
            vec![DataType::Utf8, DataType::Int64],
            vec![vec![Value::Null, Value::I64(7)], vec![text("zβ"), Value::I64(2)], vec![text("éβ"), Value::I64(2)],
                vec![text("🦀β"), Value::I64(2)], vec![text("z"), Value::I64(1)]]),
        ("SELECT COUNT(*) FROM (SELECT a.name || b.label AS nn FROM acc a JOIN small b ON true ORDER BY nn DESC OFFSET 10) x",
            vec![DataType::Int64], vec![vec![Value::I64(6)]]),
    ];
    for (sql, types, expected) in cases {
        let mut cursor = query(sql).execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
        let mut actual = Vec::new();
        while let Some(output) = cursor.next_batch().await.unwrap() {
            let batch = output.batch();
            let schema = batch.schema();
            assert!(schema.fields().iter().map(|field| field.data_type()).eq(&types));
            for row in 0..batch.num_rows() {
                actual.push(schema.fields().iter().zip(batch.columns()).map(|(field, array)| {
                    rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()
                }).collect::<Vec<_>>());
            }
        }
        assert_eq!(actual, expected, "{sql}");
    }
    assert!(execution.context.spill_peak_bytes() > 0);
}

#[tokio::test]
async fn sql_concat_and_str_keep_empty_null_and_formatted_parts() {
    use rtdb_sql::PrepareOptions;
    use crate::PreparedQuery;

    let execution = execution();
    let sql = "SELECT CONCAT(s, 'β', NULL), CONCAT(s), STR(s), CONCAT(s, 42), s || 'β' \
        FROM (VALUES (1, '🦀'), (2, NULL), (3, '')) AS t(i, s) ORDER BY i";
    let prepared = rtdb_sql::prepare(sql, &execution.context.catalog, &PrepareOptions::default()).unwrap();
    let query = PreparedQuery::from_prepared(prepared, &execution.context.memory).unwrap();
    let mut cursor = query.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
    let mut actual = Vec::new();
    while let Some(output) = cursor.next_batch().await.unwrap() {
        let batch = output.batch();
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            actual.push(schema.fields().iter().zip(batch.columns()).map(|(field, array)| {
                rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()
            }).collect::<Vec<_>>());
        }
    }
    let text = |value: &str| Value::Utf8(value.into());
    assert_eq!(actual, [
        vec![text("🦀β"), text("🦀"), text("🦀"), text("🦀42"), text("🦀β")],
        vec![text("β"), text(""), text(""), text("42"), Value::Null],
        vec![text("β"), text(""), text(""), text("42"), text("β")],
    ]);
}

#[tokio::test]
async fn projection_evaluates_every_row_of_the_first_column_before_the_second_column() {
    let execution = execution();
    let first = Expr::binary(BinaryOp::Divide,int(10),Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)));
    let second = Expr::Cast { expr: Box::new(Expr::Literal(Value::Utf8("invalid integer".into()))),target: rtdb_plan::CastTarget::fixed(LogicalType::Scalar(ScalarType::I64)) };
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = cursor(Some(vec![1,0]),vec![first,second],&execution);
    assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb.expression/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn empty_projection_pages_still_admit_each_expression_column() {
    let execution = execution();
    let expression = Expr::binary(BinaryOp::Eq,Expr::Literal(Value::Set(vec![])),Expr::Literal(Value::Set(vec![])));
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = cursor(Some(vec![]),vec![expression],&execution);
    assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb.expression/set-equality");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn preceding_column_payload_failure_precedes_later_column_pattern_compilation() {
    let execution = execution();
    let first = Expr::binary(BinaryOp::Divide,int(10),Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)));
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = cursor(Some(vec![1,0]),vec![first,invalid_pattern()],&execution);
    assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb.expression/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn empty_projection_page_compiles_pattern_but_absent_page_does_not() {
    let execution = execution();
    let baseline = execution.context.memory.used_bytes();
    let mut empty = cursor(Some(vec![]),vec![invalid_pattern()],&execution);
    assert_eq!(empty.next_batch().await.err().unwrap().code,"xtdb.expression/illegal-argument-exception");
    drop(empty);assert_eq!(execution.context.memory.used_bytes(),baseline);
    let mut absent = cursor(None,vec![invalid_pattern()],&execution);
    assert!(absent.next_batch().await.unwrap().is_none());
    drop(absent);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn filter_prepares_pattern_for_an_empty_child_page() {
    let execution = execution();
    let baseline = execution.context.memory.used_bytes();
    let predicate = Expr::binary(BinaryOp::Eq,invalid_pattern(),Expr::Literal(Value::Utf8("x".into())));
    let input = Box::new(BatchInput(Input { rows: Some(vec![]), memory: Arc::clone(&execution.context.memory) }));
    let schema = Schema::new(vec![field(0, LogicalType::Scalar(ScalarType::I64))]).unwrap();
    let mut filter = BatchFilter::new(input, schema, predicate, execution.clone());
    assert_eq!(filter.next_batch().await.err().unwrap().code,"xtdb.expression/illegal-argument-exception");
    drop(filter);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn projection_publishes_complete_rows_with_retained_cell_charges() {
    let execution = execution();
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = cursor(Some(vec![1,2]),vec![Expr::column(ColumnId(0),LogicalType::Scalar(ScalarType::I64)),Expr::Literal(Value::Utf8("text".into()))],&execution);
    let page = cursor.next_batch().await.unwrap().unwrap();
    drop(cursor);
    assert_eq!(page.len,2);
    for (row, value) in [1, 2].into_iter().enumerate() {
        let values = page.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, [Value::I64(value), Value::Utf8("text".into())]);
    }
    drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn passthrough_aliases_reuse_selections_and_charge_value_copies() {
    use arrow_array::StringArray;
    use {rtdb_query_columnar::{Column, SelectedColumn}, rtdb_query_columnar::single_batch};

    let execution = execution();
    let memory = &execution.context.memory;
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
    batch.append_column(Column::Values(vec![Value::Utf8(copied.clone())]), memory.reserve(0).unwrap(), memory).unwrap();
    let kept = memory.used_bytes();
    batch.append_column(Column::Values(vec![Value::Utf8("unused".repeat(1 << 14))]), memory.reserve(0).unwrap(), memory).unwrap();

    let pressure = memory.reserve(memory.available_bytes() - (16 << 10)).unwrap();
    let input = single_batch(Some(batch), Arc::clone(&execution.context));
    let mut project = BatchProject::new(input, vec![1, 0, 0, 1], Arc::clone(memory));
    let page = project.next_batch().await.unwrap().unwrap();
    drop(pressure);
    assert!(memory.used_bytes() >= kept + copied.len());
    assert!(memory.used_bytes() < kept + (16 << 10));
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
    use {rtdb_query_columnar::Column, rtdb_query_columnar::single_batch};

    let execution = execution();
    let memory = &execution.context.memory;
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
    let mut project = BatchExpressions::new(input, schema, projections, execution.clone());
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
    use {rtdb_query_columnar::Column, rtdb_query_columnar::single_batch};

    let execution = execution();
    let memory = &execution.context.memory;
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
    let mut project = BatchExpressions::new(input, schema, vec![expr], execution.clone());
    let page = project.next_batch().await.unwrap().unwrap();
    drop(pressure);
    let Column::Arrow { array, field, logical } = &page.columns[0] else { panic!("Expected an Arrow child"); };
    assert!(field.is_nullable());
    assert_eq!(*logical, Some(LogicalType::Scalar(ScalarType::Utf8).maybe()));
    let child = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(child.value_data().as_ptr(), address);
    assert_eq!(child.iter().collect::<Vec<_>>(), [Some("keep"), None, None]);
}

#[tokio::test]
async fn cancellation_in_a_later_column_releases_the_unpublished_page() {
    rtdb_session::install_expression_effects();
    let execution = execution();
    let sleep = Expr::Call { name: "sleep".into(),args: vec![Expr::Literal(Value::Duration { value: 1000, unit: rtdb_types::TimeUnit::Millisecond })],return_type: LogicalType::Null };
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = cursor(Some(vec![1,2]),vec![Expr::Literal(Value::Utf8("retained".repeat(1024))),sleep],&execution);
    let mut pending = Box::pin(cursor.next_batch());
    assert!(matches!(futures::poll!(pending.as_mut()),std::task::Poll::Pending));
    execution.context.cancellation.cancel();
    assert_eq!(pending.await.err().unwrap().code,"xtdb/query-cancelled");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

fn raw_build(emit: impl FnOnce(&mut rtdb_plan::RegexFormBuilder<'_>) -> rtdb_types::Result<()>) -> rtdb_plan::RegexForm {
    let mut builder = rtdb_plan::RegexFormBuilder::new_untracked();
    emit(&mut builder).unwrap();
    builder.finish().unwrap()
}
fn raw_literal(value: rtdb_types::Value) -> rtdb_plan::RegexForm { raw_build(|builder| builder.literal(&value)) }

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
    (schema, ColumnBatch::from_owned(rtdb_columnar::OwnedBatch::new(record, memory).unwrap()).unwrap())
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
    -> (rtdb_query_operators::Predicates, Result<Vec<Vec<Value>>>, Result<Vec<Vec<Value>>>) {
    use rtdb_query_columnar::single_batch;
    let execution = execution();
    let memory = &execution.context.memory;
    let (schema, batch) = conjunct_rows(rows, memory);
    let predicates = rtdb_query_operators::Predicates::conjunction(Arc::new(schema.clone()), conjuncts).unwrap();
    let staged = drained(BatchFilter::admitted(single_batch(Some(batch), Arc::clone(&execution.context)), &predicates, execution.clone())).await;
    let whole = conjuncts.iter().cloned().reduce(|left, right| Expr::binary(BinaryOp::And, left, right)).unwrap();
    let (schema, batch) = conjunct_rows(rows, memory);
    let row_path = drained(BatchFilter::new(single_batch(Some(batch), Arc::clone(&execution.context)), schema, whole, execution.clone())).await;
    (predicates, staged, row_path)
}

fn conjunct_columns() -> [Expr; 3] {
    let integer = LogicalType::Scalar(ScalarType::I64).maybe();
    [Expr::column(ColumnId(0), integer.clone()), Expr::column(ColumnId(1), integer), Expr::column(ColumnId(2), LogicalType::Scalar(ScalarType::Utf8).maybe())]
}

/// `reverse(s) = 'zz' OR 10 / y > 1`, which binds nowhere but the row evaluator, and divides by zero where `s` leaves it open.
fn unbound_dividing(y: &Expr, s: &Expr) -> Expr {
    let reversed = Expr::Call { name: "reverse".into(), args: vec![s.clone()], return_type: LogicalType::Scalar(ScalarType::Utf8).maybe() };
    Expr::binary(BinaryOp::Or,
        Expr::binary(BinaryOp::Eq, reversed, Expr::Literal(Value::Utf8("zz".into()))),
        Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(10), y.clone()), int(1)))
}

#[tokio::test]
async fn a_conjunct_that_binds_is_evaluated_over_columns_beside_one_that_does_not() {
    let [x, y, s] = conjunct_columns();
    let bound = Expr::binary(BinaryOp::Eq, x, int(1));
    let unbound = unbound_dividing(&y, &s);
    let schema = conjunct_rows(&[], &MemoryBudget::new(1 << 20)).0;
    assert!(rtdb_query_functions::Predicate::bind(&bound, &schema).is_some());
    assert!(rtdb_query_functions::Predicate::bind(&unbound, &schema).is_none());
    let rows = [(Some(1), Some(2), Some("a")), (Some(2), Some(0), Some("a")), (Some(1), Some(20), Some("a")), (None, Some(5), None), (Some(1), Some(0), Some("zz"))];
    let (predicates, staged, row_path) = staged_and_whole(&[bound, unbound], &rows).await;
    assert!(predicates.stages.len() > 1, "the conjunction does not bind whole, so its conjuncts are staged");
    assert!(predicates.compiled[0].is_some(), "the conjunct that binds keeps its binding as a stage");
    let staged = staged.unwrap();
    assert_eq!(staged, row_path.unwrap());
    assert_eq!(staged.len(), 2);
}

#[tokio::test]
async fn a_later_conjunct_is_reached_where_an_earlier_one_is_unknown_as_the_conjunction_reaches_it() {
    let [x, y, s] = conjunct_columns();
    let bound = Expr::binary(BinaryOp::Eq, x.clone(), int(1));
    let unbound = unbound_dividing(&y, &s);
    let rows = [(Some(1), Some(2), Some("a")), (None, Some(0), Some("a"))];
    let (_, staged, row_path) = staged_and_whole(&[bound.clone(), unbound.clone()], &rows).await;
    let expected = row_path.expect_err("the conjunction divides by zero where `x` is unknown");
    assert_eq!(staged.expect_err("so do the stages").code, expected.code);

    let rows = [(Some(2), Some(0), Some("a")), (None, Some(5), None), (Some(1), Some(2), None)];
    let (_, staged, row_path) = staged_and_whole(&[bound, unbound.clone()], &rows).await;
    assert_eq!(staged.unwrap(), row_path.unwrap(), "a false conjunct keeps a later one from its row");

    let bound_dividing = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(8), x), int(1));
    let rows = [(Some(2), Some(2), Some("a")), (Some(0), None, None)];
    let (predicates, staged, row_path) = staged_and_whole(&[unbound, bound_dividing], &rows).await;
    assert!(predicates.compiled[1].is_some());
    let expected = row_path.expect_err("the conjunction divides by zero where the unbound conjunct is unknown");
    assert_eq!(staged.expect_err("so do the stages").code, expected.code);
}

#[tokio::test]
async fn a_folded_same_column_and_keeps_its_bindable_side_bound() {
    let [x, _, s] = conjunct_columns();
    let length = Expr::Call { name: "length".into(), args: vec![s.clone()], return_type: rtdb_plan::function_type_with_args("length", &[s.clone()]).unwrap() };
    let reversed = Expr::Call { name: "reverse".into(), args: vec![s.clone()], return_type: LogicalType::Scalar(ScalarType::Utf8).maybe() };
    // `reverse(s) = 'zz' OR 10 / length(s) > 1`, which divides by zero at an empty `s` the bound side leaves open.
    let unbound = Expr::binary(BinaryOp::Or,
        Expr::binary(BinaryOp::Eq, reversed, Expr::Literal(Value::Utf8("zz".into()))),
        Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, int(10), length), int(1)));
    let bound = Expr::binary(BinaryOp::NotEq, s.clone(), Expr::Literal(Value::Utf8("b".into())));
    let schema = conjunct_rows(&[], &MemoryBudget::new(1 << 20)).0;
    assert!(rtdb_query_functions::Predicate::bind(&bound, &schema).is_some());
    assert!(rtdb_query_functions::Predicate::bind(&unbound, &schema).is_none());
    let folded = Expr::binary(BinaryOp::And, bound.clone(), unbound.clone());

    let rows = [(Some(1), None, Some("a")), (Some(2), None, Some("b")), (Some(3), None, None), (Some(4), None, Some("zz")), (None, None, Some("abcdefghijklmnop"))];
    let (predicates, staged, row_path) = staged_and_whole(std::slice::from_ref(&folded), &rows).await;
    assert!(predicates.stages.len() > 1, "the folded AND is staged as its own conjuncts");
    assert!(predicates.compiled[0].is_some(), "its bindable side keeps its binding as the first stage");
    let staged = staged.unwrap();
    assert_eq!(staged, row_path.unwrap());
    assert_eq!(staged.len(), 2);

    let conjuncts = [folded, Expr::binary(BinaryOp::Gt, x, int(0))];
    let rows = [(Some(1), None, Some("a")), (Some(-1), None, Some("")), (Some(1), None, Some("b"))];
    let (predicates, staged, row_path) = staged_and_whole(&conjuncts, &rows).await;
    assert_eq!(predicates.stages.len(), 5, "the folded AND's two conjuncts and the third, then the two earlier again");
    let expected = row_path.expect_err("the folded AND divides by zero at the empty `s`");
    assert_eq!(staged.expect_err("so do the stages").code, expected.code);
}

#[tokio::test]
async fn a_conjunct_no_row_reaches_is_still_prepared_as_the_conjunction_is() {
    let [x, ..] = conjunct_columns();
    let conjuncts = [Expr::binary(BinaryOp::Eq, x, int(1)), Expr::binary(BinaryOp::Eq, invalid_pattern(), Expr::Literal(Value::Utf8("x".into())))];
    let (predicates, staged, row_path) = staged_and_whole(&conjuncts, &[(Some(2), None, None)]).await;
    assert!(predicates.stages.len() > 1);
    let expected = row_path.expect_err("the conjunction compiles its pattern");
    assert_eq!(staged.expect_err("so do the stages").code, expected.code);
}

async fn sql_rows(execution: &Execution, query: &crate::PreparedQuery) -> Vec<Vec<Value>> {
    let mut cursor = query.execute(Arc::clone(&execution.context), vec![]).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            rows.push(batch.schema().fields().iter().zip(batch.columns())
                .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()).collect());
        }
    }
    rows
}

#[tokio::test]
async fn sql_negative_numeric_literals_reach_the_kernels_that_take_literals_and_answer_as_their_negations() {
    fn bindings(relation: &rtdb_plan::Relation, filters: &mut Vec<bool>, calls: &mut Vec<(String, bool)>) {
        match relation.node() {
            RelationNode::Filter { input, predicate } => filters.push(rtdb_query_functions::Predicate::bind(predicate, input.schema()).is_some()),
            RelationNode::Project { input, expressions } | RelationNode::Extend { input, expressions } => for named in expressions {
                if let Expr::Call { name, .. } = &named.expr {
                    calls.push((name.to_ascii_lowercase(), rtdb_query_functions::Projection::bind(&named.expr, input.schema()).is_some()));
                }
            },
            _ => {}
        }
        for child in relation.children() { bindings(child, filters, calls); }
    }
    let execution = execution();
    let prepare = |sql: &str| crate::PreparedQuery::from_prepared(
        rtdb_sql::prepare(sql, &execution.context.catalog, &rtdb_sql::PrepareOptions::default()).unwrap(), &execution.context.memory).unwrap();
    let rows = "(VALUES (1.5, 1234), (-1.0, 7), (2.5, -5), (149.0, -4)) AS t(f, x)";
    let literal = prepare(&format!("SELECT NULLIF(f, -1), ROUND(f, -2) FROM {rows} WHERE x > -5"));
    let computed = prepare(&format!("SELECT NULLIF(f, 0 - 1), ROUND(f, 0 - 2) FROM {rows} WHERE x > 0 - 5"));
    let (mut filters, mut calls) = (Vec::new(), Vec::new());
    bindings(literal.relation(), &mut filters, &mut calls);
    assert_eq!(filters, [true]);
    calls.sort();
    assert_eq!(calls, [("nullif".to_owned(), true), ("round".to_owned(), true)]);
    let expected = sql_rows(&execution, &computed).await;
    assert_eq!(expected.len(), 3);
    assert_eq!(sql_rows(&execution, &literal).await, expected);
}

#[tokio::test]
async fn arrow_wave4_selected_boolean_projection_and_filter_match_scalar_evaluation() {
    use {rtdb_query_columnar::{BatchCursor, Column, ColumnBatch, SelectedColumn}, crate::columnar::BatchExpressions};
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
    let batch = ColumnBatch::settled(vec![column], 4, context.memory.reserve(4096).unwrap()).unwrap();
    let scope = execution.scope().unwrap();
    let mut expected = Vec::new();
    for row in 0..batch.len {
        expected.push(execution.evaluate(&scope, &predicate, &schema, &[batch.columns[0].value(row).unwrap()]).await.unwrap());
        scope.reset().unwrap();
    }
    let mask = crate::columnar::typed_predicate_mask(&batch, &predicate, &schema, execution.parameters.evaluator()).unwrap().unwrap();
    assert_eq!(mask, expected.iter().map(|value| *value == Value::Bool(true)).collect::<Vec<_>>());
    let input = rtdb_query_columnar::single_batch(Some(batch), context.clone());
    let mut projections = BatchExpressions::new(input, schema, vec![predicate], execution.clone());
    let output = projections.next_batch().await.unwrap().unwrap();
    assert!(matches!(&output.columns[0], Column::Arrow { array, .. } if array.data_type() == &arrow_schema::DataType::Boolean));
    assert_eq!((0..output.len).map(|row| output.columns[0].value(row).unwrap()).collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn arrow_wave4_selected_checked_arithmetic_falls_back_at_the_first_failing_row() {
    use {rtdb_query_columnar::{BatchCursor, Column, ColumnBatch, SelectedColumn}, crate::columnar::BatchExpressions};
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
        ColumnBatch::settled(vec![column], len, context.memory.reserve(4096).unwrap()).unwrap()
    };
    let selected = batch(vec![(1, 0), (0, 0), (0, 1)]);
    let result = rtdb_query_functions::column(&expression, &schema, &selected, execution.parameters.evaluator(), &context.memory).unwrap().unwrap();
    let expected = [Value::Null, Value::I64(42), Value::Null];
    assert_eq!((0..selected.len).map(|row| result.value(row).unwrap()).collect::<Vec<_>>(), expected);
    let selected = batch(vec![(0, 1), (0, 2), (0, 0)]);
    let input = rtdb_query_columnar::single_batch(Some(selected), context.clone());
    let mut projection = BatchExpressions::new(input, schema.clone(), vec![expression.clone(), invalid_pattern()], execution.clone());
    let scope = execution.scope().unwrap();
    let expected = execution.evaluate(&scope, &expression, &schema, &[Value::I64(i64::MAX)]).await.unwrap_err();
    let error = projection.next_batch().await.err().unwrap();
    assert_eq!((error.code, error.message), (expected.code, expected.message));
}

#[tokio::test]
async fn sql_entity_sort_key_borrows_exact_bound_ids_without_caching_scalar_values() {
    use rtdb_query_operators::EmittedRelation;
    use arrow_array::RecordBatch;
    use rtdb_columnar::{OwnedBatch, build_array, execution_type, to_field};
    use rtdb_sql::PrepareOptions;
    use rtdb_types::{EntityId, Keyword};

    let sql = "SELECT ENTITY_SORT_KEY($1) AS sort_key FROM (VALUES (0), (1)) AS t(i)";
    let cases = [
        (Value::Utf8("outside".into()), Value::Utf8("東京".into())),
        (Value::I16(7), Value::I16(-128)),
        (Value::U8(7), Value::U8(u8::MAX)),
        (
            Value::Keyword(Keyword::from_name("outside")),
            Value::Keyword(Keyword::from_name(":ns/東京")),
        ),
        (Value::Uuid([0; 16]), Value::Uuid([0xa5; 16])),
        (Value::Utf8("outside".into()), Value::Null),
        (Value::Binary(vec![0]), Value::Binary(vec![4])),
    ];
    for (outside, selected) in cases {
        let mut execution = execution();
        let memory = &execution.context.memory;
        let catalog = &execution.context.catalog;
        let prepared = rtdb_sql::prepare(sql, catalog, &PrepareOptions::default()).unwrap();
        let query = crate::PreparedQuery::from_prepared(prepared, memory).unwrap();
        assert!(!query.is_parameter_projection());
        let ty = outside.logical_type().maybe();
        let expected = match &selected {
            Value::Null => Ok(Value::Null),
            Value::U8(value) => Ok(Value::Binary(
                EntityId::Integer(i64::from(*value as i8)).handle_bytes(),
            )),
            value => value.entity_id().map(|id| Value::Binary(id.handle_bytes())),
        };
        let fields = arrow_schema::Schema::new(vec![to_field("arg", &ty).unwrap()]);
        let array = build_array(&ty, &[outside, selected]).unwrap();
        let arguments = OwnedBatch::new(
            RecordBatch::try_new(Arc::new(fields), vec![array]).unwrap(),
            memory,
        )
        .unwrap();
        execution.parameters = Arc::new(
            BoundParameters::from_arrow(arguments, 1, vec![execution_type(&ty)], memory).unwrap(),
        );
        let runtime = EmittedRelation::derive(
            Arc::clone(query.relation()),
            catalog,
            execution.parameters.types(),
            memory,
        )
        .unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution.clone())
            .await
            .unwrap()
            .unwrap();
        match expected {
            Ok(expected) => {
                let mut rows = 0;
                while let Some(batch) = cursor.next_batch().await.unwrap() {
                    for row in 0..batch.len {
                        assert_eq!(batch.columns[0].value(row).unwrap(), expected);
                        rows += 1;
                    }
                }
                assert_eq!(rows, 2);
                assert!(execution.parameters.evaluator().known(0).is_none());
            }
            Err(expected) => {
                let error = cursor.next_batch().await.err().unwrap();
                assert_eq!(
                    (error.code, error.message),
                    (expected.code, expected.message)
                );
            }
        }
    }
}
