use async_trait::async_trait;
use super::*;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch};
use std::{collections::VecDeque,sync::atomic::{AtomicUsize,Ordering}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{ColumnId,Field};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use rtdb_eval::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions};
use crate::operators::BatchInput;
use crate::operators::{RuntimeSchema, expression_execution::OuterRows};

struct Input { pages: VecDeque<Vec<i64>>,polls: Arc<AtomicUsize>,failure: Option<usize>,memory: Arc<MemoryBudget> }
#[async_trait]
impl BatchCursor for Input {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let poll = self.polls.fetch_add(1,Ordering::SeqCst);
        if self.failure == Some(poll) { return Err(rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("test/page", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Source page failed")); }
        let Some(rows) = self.pages.pop_front() else { return Ok(None); };
        let rows: Vec<Vec<Value>> = rows.into_iter().map(|value| vec![Value::I64(value)]).collect();
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}
fn execution(batch_rows: usize) -> Execution { execution_with_memory(batch_rows, 1 << 26) }

fn execution_with_memory(batch_rows: usize, bytes: usize) -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(bytes),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions { batch_rows,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}
fn input(pages: Vec<Vec<i64>>,execution: &Execution) -> (BoxBatchCursor,Arc<AtomicUsize>) {
    let polls = Arc::new(AtomicUsize::new(0));
    (Box::new(Input { pages: pages.into(),polls: Arc::clone(&polls),failure: None,memory: Arc::clone(&execution.context.memory) }),polls)
}
fn values(batch: ColumnBatch) -> Vec<i64> {
    (0..batch.len).map(|row| rtdb_storage_encoding::numeric::integer(&batch.columns[0].value(row).unwrap()).unwrap() as i64).collect()
}
fn schema() -> Schema { Schema::new(vec![Field { id: ColumnId(0),name: "n".into(),qualifier: None,qualified_only: false,unnamed: false,data_type: LogicalType::Scalar(ScalarType::I64) }]).unwrap() }
fn table(rows: &[i64]) -> Arc<Relation> {
    Arc::new(Relation::new(schema(),RelationNode::Values { rows: rows.iter().map(|value|vec![Expr::Literal(Value::I64(*value))]).collect() }).unwrap())
}

#[tokio::test]
async fn computed_unnest_lends_reached_text_and_marks_only_outer_rows_without_ordinality() {
    use arrow_array::{Array, ListArray, StringArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field as ArrowField};
    use {rtdb_columnar::Column, crate::operators::single_batch};

    let execution = execution(1);
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let source_memory = MemoryBudget::new(1 << 20);
    let values = StringArray::from(vec![Some("alpha"), None, Some("unreached")]);
    let address = values.value(0).as_ptr();
    let child = Arc::new(ArrowField::new("item", DataType::Utf8, true));
    let lists = ListArray::new(child, OffsetBuffer::new(vec![0_i32, 2, 2, 3].into()),
        Arc::new(values), Some(NullBuffer::from(vec![true, true, false])));
    let physical = Arc::new(ArrowField::new("items", lists.data_type().clone(), true));
    let data_type = rtdb_columnar::from_field(&physical).unwrap();
    let items = Field {
        id: ColumnId(0), name: "items".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: data_type.clone(),
    };
    let schema = Schema::new(vec![items.clone()]).unwrap();
    let input = ColumnBatch::settled(vec![Column::Arrow { array: Arc::new(lists), field: physical, logical: Some(data_type) }],
        3, source_memory.reserve(4096).unwrap()).unwrap();
    let expr = Expr::Case {
        branches: vec![(Expr::Literal(Value::Bool(true)), items.expression())],
        otherwise: Box::new(Expr::Literal(Value::Null)),
    };
    let mut cursor = BatchUnnest::new(
        BatchInput::native(single_batch(Some(input), Arc::clone(&execution.context))), expr, schema,
        Some("n".into()), true, execution.expressions(),
    );
    let result = cursor.next_batch().await.unwrap().unwrap();
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop(cursor);

    let Column::Selected(elements) = &result.columns[1] else { panic!("Expected selected child spans"); };
    let ((array, _, logical), range) = elements.fragment_source(0..2).unwrap();
    assert_eq!(range, 0..2);
    assert_eq!(logical, Some(LogicalType::Scalar(ScalarType::Utf8).maybe()));
    let string = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(string.value(0).as_ptr(), address);
    let output = (0..result.len).map(|row| [result.columns[1].value(row).unwrap(), result.columns[2].value(row).unwrap()])
        .collect::<Vec<_>>();
    assert_eq!(output, [
        [Value::Utf8("alpha".into()), Value::I32(1)],
        [Value::Null, Value::I32(2)],
        [Value::Null, Value::Null],
        [Value::Null, Value::Null],
    ]);
    assert!(source_memory.used_bytes() > 0);
    drop((array, result));
    assert_eq!(source_memory.used_bytes(), 0);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn computed_unnest_interleaves_compatible_text_columns_into_one_child_vector() {
    use arrow_array::StringArray;
    use arrow_schema::{DataType, Field as ArrowField};
    use {rtdb_columnar::Column, crate::operators::single_batch};

    let execution = execution(1);
    let memory = &execution.context.memory;
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let fields = [output_field(0, ty.clone()), output_field(1, ty.clone())];
    let schema = Schema::new(fields.to_vec()).unwrap();
    let columns = [vec![Some("a"), Some("c")], vec![None, Some("d")]].into_iter().zip(&fields).map(|(values, field)| {
        Column::Arrow {
            array: Arc::new(StringArray::from(values)),
            field: Arc::new(ArrowField::new(&field.name, DataType::Utf8, true)),
            logical: Some(ty.clone()),
        }
    }).collect();
    let batch = ColumnBatch::settled(columns, 2, memory.reserve(4096).unwrap()).unwrap();
    let expr = Expr::List(fields.iter().map(Field::expression).collect());
    let mut cursor = BatchUnnest::new(
        BatchInput::native(single_batch(Some(batch), Arc::clone(&execution.context))), expr, schema,
        Some("n".into()), false, execution.expressions(),
    );
    let result = cursor.next_batch().await.unwrap().unwrap();
    let Column::Selected(elements) = &result.columns[2] else { panic!("Expected selected child spans"); };
    let ((array, _, logical), rows) = elements.fragment_source(0..result.len).unwrap();
    assert_eq!((logical, rows), (Some(ty), 0..4));
    let values = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(values.iter().collect::<Vec<_>>(), [Some("a"), None, Some("c"), Some("d")]);
    let ordinals = (0..result.len).map(|row| result.columns[3].value(row).unwrap()).collect::<Vec<_>>();
    assert_eq!(ordinals, [Value::I32(1), Value::I32(2), Value::I32(1), Value::I32(2)]);
}

#[tokio::test]
async fn top_slices_source_pages_and_does_not_pull_after_its_limit() {
    for batch_rows in [1,128] {
        let execution = execution(batch_rows);
        let (input,polls) = input(vec![vec![],vec![0,1,2],vec![3,4,5],vec![6]],&execution);
        let baseline = execution.context.memory.used_bytes();
        let mut cursor = BatchLimit::new(input, 1, Some(4), Arc::clone(&execution.context) as Arc<dyn rtdb_columnar::BatchWork + Send>);
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[1,2]);
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[3,4]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        assert_eq!(polls.load(Ordering::SeqCst),3);
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[tokio::test]
async fn zero_limit_without_offset_does_not_advance_its_input() {
    let execution = execution(1);
    let (input,polls) = input(vec![vec![1]],&execution);
    let mut cursor = BatchLimit::new(input, 0, Some(0), Arc::clone(&execution.context) as Arc<dyn rtdb_columnar::BatchWork + Send>);
    assert!(cursor.next_batch().await.unwrap().is_none());
    assert_eq!(polls.load(Ordering::SeqCst),0);
}

async fn open_zero_fetch(input: Arc<Relation>, sorted: bool, execution: &Execution) -> Opened {
    let fetch = Some(Expr::Literal(Value::I64(0)));
    let node = if sorted {
        RelationNode::SortLimit {
            input, offset: None, fetch,
            order_by: vec![SortExpr { expr: schema().fields()[0].expression(), descending: false, nulls_first: false }],
        }
    } else {
        RelationNode::Limit { input, offset: None, fetch }
    };
    let relation = Arc::new(Relation::new(schema(), node).unwrap());
    let runtime = EmittedRelation::derive(relation, execution.parameters.types(), &execution.context.memory).unwrap();
    build_columns(runtime, execution.clone()).await
}

#[tokio::test]
async fn zero_fetch_preserves_child_open_errors() {
    let mut execution = execution(1);
    execution.parameters = Arc::new(rtdb_eval::parameters::BoundParameters::infer(vec![Value::I64(-1)], &execution.context.memory).unwrap());
    let child = Arc::new(Relation::new(schema(), RelationNode::Limit {
        input: table(&[1]), offset: None, fetch: Some(Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) }),
    }).unwrap());
    for sorted in [false, true] {
        let error = open_zero_fetch(Arc::clone(&child), sorted, &execution).await.err().unwrap();
        assert_eq!(error.code, rtdb_lang::errors::EXPECTED_NUMBER);
    }
}

#[tokio::test]
async fn zero_fetch_checks_scan_scope_visibility_partitions_and_deadline() {
    use rtdb_domain::scope::{ScopeFilter, ScopeTagColumn};
    use rtdb_fold_persisted::{PartitionState, meta::BranchTable, read::{over_bare_snapshot, read}};
    use rtdb_plan::{QualifiedTable, Scan, TableBinding, TemporalFilter};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_storage_encoding::id::TableRef;

    let docs = TableRef::new("public", "docs");
    let scan = |table| Arc::new(Relation::scan(Scan {
        table: TableBinding::new(
            QualifiedTable { database: "xtdb".into(), table }, None,
            [("n".into(), LogicalType::Scalar(ScalarType::I64))].into(),
        ),
        columns: schema().fields().to_vec(), access: Default::default(), predicates: vec![],
        valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
        clamp_valid_time: false, nullness: Default::default(), includes_expired: false,
    }).unwrap());
    let missing = execution(1);
    let state = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let head = over_bare_snapshot(state.value().snapshot()).into_head();
    let cut = TimedCut { basis: Cut::new([0; 16], 1), system_time: Timestamp(100) };
    let definition = BranchTable {
        visibility: Some(ScopeTagColumn { column: "label".into() }), ..BranchTable::default()
    };
    let meta = head.meta.advance(cut).unwrap().define(docs.clone(), definition, Timestamp::MIN).unwrap();
    let read = read(&head.with_meta(Arc::new(meta)), None, cut).unwrap();
    let clock = rtdb_effects::system::monotonic();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, Arc::clone(&clock)));
    let database = DatabaseSnapshot::from_read(read, storage, crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let decision = |scope: ScopeFilter, deadline| {
        let mut execution = execution(1);
        let mut settings = crate::ReadSettings::at(
            Timestamp(100), "UTC", crate::Asker::nobody(), scope.for_decision(),
            crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal),
        );
        settings.deadline = deadline;
        let cancel = CancellationToken::new();
        execution.context = QueryContext::hosted(
            catalog.clone(), crate::QueryHost::detached(), crate::Observation::unobserved(), settings,
            Arc::clone(&execution.context.memory), QueryOptions::default(), &cancel, &cancel,
        ).unwrap();
        execution
    };
    let restricted = decision(ScopeFilter::Denied, None);
    let expired = decision(ScopeFilter::Database, Some(clock.now()));
    let admitted = decision(ScopeFilter::Database, None);
    for sorted in [false, true] {
        for (execution, table, expected) in [
            (&missing, docs.clone(), crate::errors::NO_PARTITION),
            (&admitted, rtdb_index::generation::router_generations_table(), crate::errors::SCAN_SCOPE),
            (&restricted, docs.clone(), rtdb_value::error::public::PROTECTED_ROW_UNREADABLE.code()),
            (&expired, docs.clone(), crate::errors::DEADLINE_EXCEEDED),
        ] {
            let error = open_zero_fetch(scan(table), sorted, execution).await.err().unwrap();
            assert_eq!(error.code, expected);
        }
        let mut cursor = open_zero_fetch(scan(docs.clone()), sorted, &admitted).await.unwrap().unwrap();
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn zero_limit_with_positive_offset_consumes_complete_pages_until_the_offset() {
    let execution = execution(1);
    let (input,polls) = input(vec![vec![0,1,2,3],vec![4,5,6,7],vec![8,9,10,11],vec![12]],&execution);
    let mut cursor = BatchLimit::new(input, 10, Some(0), Arc::clone(&execution.context) as Arc<dyn rtdb_columnar::BatchWork + Send>);
    assert!(cursor.next_batch().await.unwrap().is_none());
    assert_eq!(polls.load(Ordering::SeqCst),3);
}

#[tokio::test]
async fn zero_limit_with_positive_offset_preserves_input_errors_before_the_offset() {
    let execution = execution(1);
    let polls = Arc::new(AtomicUsize::new(0));
    let input = Box::new(Input { pages: vec![vec![0,1,2]].into(),polls: Arc::clone(&polls),failure: Some(1),memory: Arc::clone(&execution.context.memory) });
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = BatchLimit::new(input, 10, Some(0), Arc::clone(&execution.context) as Arc<dyn rtdb_columnar::BatchWork + Send>);
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"test/page");
    assert_eq!(polls.load(Ordering::SeqCst),2);
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn union_and_distinct_keep_complete_nonempty_source_selections() {
    let execution = execution(1);
    let (left,_) = input(vec![vec![],vec![1,1,2],vec![2]],&execution);
    let (right,_) = input(vec![vec![],vec![2,3,4],vec![4]],&execution);
    let runtime = RuntimeSchema::fixed(&schema(), &execution.context.memory).unwrap();
    let baseline = execution.context.memory.used_bytes();
    let input = Box::new(BatchUnion::new(left, right));
    let mut cursor = BatchDistinct::new(BatchInput::native(input), Arc::clone(&runtime), Arc::clone(&execution.context) as Arc<dyn crate::operators::keys::KeyWork + Send>, execution.context.spill_access()).unwrap();
    assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[1,2]);
    assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[3,4]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn intersection_and_difference_preserve_left_pages_and_multiplicities() {
    let execution = execution(1);
    for (operator,all,expected) in [
        (SetOperator::Intersect,true,vec![vec![1,2]]),
        (SetOperator::Except,true,vec![vec![2,3],vec![2,4]]),
        (SetOperator::Intersect,false,vec![vec![1,2]]),
        (SetOperator::Except,false,vec![vec![3],vec![4]]),
    ] {
        let relation = Arc::new(Relation::new(schema(),RelationNode::Set { left: Arc::new(Relation::empty(schema())),right: Arc::new(Relation::empty(schema())),operator,all }).unwrap());
        let runtime = EmittedRelation::derive(Arc::clone(&relation),execution.parameters.types(),&execution.context.memory).unwrap();
        let (left,_) = input(vec![vec![1,2,2,3],vec![2,4]],&execution);
        let (right,_) = input(vec![vec![],vec![1,2]],&execution);
        let baseline = execution.context.memory.used_bytes();
        let mut cursor = BatchSet::new(
            BatchInput::native(left), BatchInput::native(right), operator, all, Arc::clone(&runtime), Arc::clone(&execution.context) as Arc<dyn crate::operators::keys::KeyWork + Send>,
            execution.context.spill_access(),
        );
        let mut observed = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() { observed.push(values(page)); }
        assert_eq!(observed,expected);
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn distinct_spill_never_reemits_a_key_from_a_streamed_page() {
    let execution = execution_with_memory(128, 512 << 10);
    let context = &execution.context;
    let runtime = RuntimeSchema::fixed(&schema(), &context.memory).unwrap();
    let baseline = context.memory.used_bytes();
    let keys = (0..4096).collect::<Vec<_>>();
    let pages = keys.chunks(128).map(<[i64]>::to_vec).chain(keys.chunks(128).map(<[i64]>::to_vec)).collect();
    let (source, polls) = input(pages, &execution);
    let mut distinct = BatchDistinct::new(BatchInput::native(source), runtime.clone(), context.clone(), context.spill_access()).unwrap();
    let mut actual = values(distinct.next_batch().await.unwrap().unwrap());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(actual, keys[..128]);
    while let Some(page) = distinct.next_batch().await.unwrap() { actual.extend(values(page)); }
    actual.sort_unstable();
    assert_eq!(actual, keys);
    assert!(context.spill_peak_bytes() > 0);
    drop(distinct);
    crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn set_operations_spill_under_tight_memory_and_preserve_multiplicities() {
    let pages = |range: std::ops::Range<i64>, repeat| {
        let values = range.flat_map(|value| std::iter::repeat_n(value, repeat)).collect::<Vec<_>>();
        values.chunks(128).map(<[i64]>::to_vec).collect()
    };
    for (operator, all) in [
        (SetOperator::Intersect, true), (SetOperator::Intersect, false),
        (SetOperator::Except, true), (SetOperator::Except, false),
    ] {
        let execution = execution_with_memory(128, 512 << 10);
        let context = &execution.context;
        let relation = Arc::new(Relation::new(schema(), RelationNode::Set {
            left: Arc::new(Relation::empty(schema())), right: Arc::new(Relation::empty(schema())), operator, all,
        }).unwrap());
        let runtime = EmittedRelation::derive(relation, execution.parameters.types(), &context.memory).unwrap();
        let baseline = context.memory.used_bytes();
        let (left, _) = input(pages(0..4096, 2), &execution);
        let (right, _) = input(pages(2048..6144, 1), &execution);
        let mut cursor = BatchSet::new(BatchInput::native(left), BatchInput::native(right), operator, all, Arc::clone(&runtime),
            context.clone(), context.spill_access());
        let mut actual = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() { actual.extend(values(page)); }
        actual.sort_unstable();
        let expected = match (operator, all) {
            (SetOperator::Intersect, _) => (2048..4096).collect(),
            (SetOperator::Except, false) => (0..2048).collect(),
            (SetOperator::Except, true) => (0..4096).flat_map(|value| std::iter::repeat_n(value, if value < 2048 { 2 } else { 1 })).collect::<Vec<_>>(),
            _ => unreachable!(),
        };
        assert_eq!(actual, expected);
        assert!(context.spill_peak_bytes() > 0);
        drop(cursor);
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(context.memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn retained_selection_outlives_cursor_and_cancellation_prevents_the_next_page() {
    let execution = execution(1);
    let (input,_) = input(vec![vec![1,2],vec![3]],&execution);
    let baseline = execution.context.memory.used_bytes();
    let mut cursor = BatchLimit::new(input, 0, None, Arc::clone(&execution.context) as Arc<dyn rtdb_columnar::BatchWork + Send>);
    let page = cursor.next_batch().await.unwrap().unwrap();
    execution.context.cancellation.cancel();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");
    drop(cursor);assert!(execution.context.memory.used_bytes() > baseline);
    assert_eq!(values(page),[1,2]);assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn production_construction_keeps_set_and_top_pages_independent_of_client_batches() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);
        let set = Arc::new(Relation::new(schema(),RelationNode::Set { left: table(&[1,1,2]),right: table(&[2,3,4]),operator: SetOperator::Union,all: false }).unwrap());
        let relation = Arc::new(Relation::new(schema(),RelationNode::Limit { input: set,offset: Some(Expr::Literal(Value::I64(1))),fetch: Some(Expr::Literal(Value::I64(2))) }).unwrap());
        let runtime = EmittedRelation::derive(Arc::clone(&relation),execution.parameters.types(),&execution.context.memory).unwrap();
        let baseline = execution.context.memory.used_bytes();
        let mut cursor = build_columns(Arc::clone(&runtime),execution.clone()).await.unwrap().unwrap();
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[2]);
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),[3]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn sort_and_top_k_emit_ordered_arrow_pages_through_spills() {
    for threshold in [1, usize::MAX] {
        let mut execution = execution(1);
        Arc::get_mut(&mut execution.context).unwrap().options.sort_memory_bytes = threshold;
        let baseline = execution.context.memory.used_bytes();
        for (offset, fetch, expected) in [
            (None, None, vec![1, 2, 3, 4, 5]),
            (Some(1), Some(2), vec![2, 3]),
        ] {
            let literal = |value| Expr::Literal(Value::I64(value));
            let relation = Arc::new(Relation::new(schema(), RelationNode::SortLimit {
                input: table(&[5, 1, 4, 2, 3]),
                order_by: vec![rtdb_plan::SortExpr { expr: schema().fields()[0].expression(), descending: false, nulls_first: false }],
                offset: offset.map(literal), fetch: fetch.map(literal),
            }).unwrap());
            let mut cursor = open(relation, &execution).await;
            let mut actual = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                assert!(batch.columns[0].expression_cell(0).is_some());
                actual.extend(values(batch));
            }
            assert_eq!(actual, expected);
            drop(cursor);
            assert_eq!(execution.context.memory.used_bytes(), baseline);
            crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        }
        assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 1);
    }
}

fn output_field(id: u32,data_type: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type } }
fn apply(input: Arc<Relation>,dependent_values: Vec<Expr>) -> Arc<Relation> {
    let output = output_field(1,LogicalType::Scalar(ScalarType::I64));
    let dependent = Arc::new(Relation::new(Schema::new(vec![output.clone()]).unwrap(),RelationNode::Values { rows: dependent_values.into_iter().map(|value|vec![value]).collect() }).unwrap());
    Arc::new(Relation::new(input.schema().concat(dependent.schema()).unwrap(),RelationNode::Apply {
        input,dependent,arguments: vec![(0,schema().fields()[0].expression())],kind: ApplyKind::Inner,output: None,
    }).unwrap())
}
fn unnest(input: Arc<Relation>,expr: Expr) -> Arc<Relation> {
    let element = output_field(1,LogicalType::Scalar(ScalarType::I64));
    let ordinality = output_field(2,LogicalType::Scalar(ScalarType::I32));
    let schema = input.schema().concat(&Schema::new(vec![element.clone(),ordinality.clone()]).unwrap()).unwrap();
    Arc::new(Relation::new(schema,RelationNode::Unnest { input,expr,element,ordinality: Some(ordinality),outer: false }).unwrap())
}
async fn open(relation: Arc<Relation>,execution: &Execution) -> BoxBatchCursor {
    let runtime = EmittedRelation::derive(Arc::clone(&relation),execution.parameters.types(),&execution.context.memory).unwrap();
    build_columns(Arc::clone(&runtime),execution.clone()).await.unwrap().unwrap()
}

#[tokio::test]
async fn apply_and_unnest_expand_each_complete_independent_page() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);
        let independent = Arc::new(Relation::new(schema(),RelationNode::Set { left: table(&[1,2]),right: table(&[3]),operator: SetOperator::Union,all: true }).unwrap());
        let parameter = Expr::Parameter { index: 0,data_type: LogicalType::Scalar(ScalarType::I64) };
        let applied = apply(Arc::clone(&independent),vec![parameter.clone(),Expr::binary(rtdb_plan::BinaryOp::Add,parameter,Expr::Literal(Value::I64(10)))]);
        let column = schema().fields()[0].expression();
        let expanded = unnest(independent,Expr::List(vec![column.clone(),Expr::binary(rtdb_plan::BinaryOp::Add,column,Expr::Literal(Value::I64(10)))]));
        let baseline = execution.context.memory.used_bytes();
        for relation in [applied,expanded] {
            let mut cursor = open(relation,&execution).await;
            let first = cursor.next_batch().await.unwrap().unwrap();assert_eq!(first.len,4);
            let selected = (0..first.len).map(|row| first.columns[1].value(row).unwrap()).collect::<Vec<_>>();
            assert_eq!(selected,[Value::I64(1),Value::I64(11),Value::I64(2),Value::I64(12)]);
            let second = cursor.next_batch().await.unwrap().unwrap();assert_eq!(second.len,2);
            assert_eq!(second.columns[1].value(0).unwrap(),Value::I64(3));assert_eq!(second.columns[1].value(1).unwrap(),Value::I64(13));
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(first);drop(second);drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        }
    }
}

#[tokio::test]
async fn downstream_limit_does_not_hide_a_later_error_in_the_same_expansion_page() {
    let execution = execution(1);
    let parameter = Expr::Parameter { index: 0,data_type: LogicalType::Scalar(ScalarType::I64) };
    let applied = apply(table(&[1,0]),vec![Expr::binary(rtdb_plan::BinaryOp::Divide,Expr::Literal(Value::I64(1)),parameter)]);
    let expanded = unnest(table(&[1,0]),Expr::List(vec![Expr::binary(rtdb_plan::BinaryOp::Divide,Expr::Literal(Value::I64(1)),schema().fields()[0].expression())]));
    let baseline = execution.context.memory.used_bytes();
    for input in [applied,expanded] {
        let relation = Arc::new(Relation::new(input.schema().clone(),RelationNode::Limit { input,offset: None,fetch: Some(Expr::Literal(Value::I64(1))) }).unwrap());
        let mut cursor = open(relation,&execution).await;
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn apply_and_unnest_do_not_evaluate_a_dependent_expression_for_empty_input() {
    let execution = execution(1);
    let input = Arc::new(Relation::new(schema(), RelationNode::LiteralPages { pages: vec![vec![]] }).unwrap());
    let fails = Expr::binary(rtdb_plan::BinaryOp::Divide, Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(0)));
    let mut applied = open(apply(input, vec![fails]), &execution).await;
    assert!(applied.next_batch().await.unwrap().is_none());
    let mut expanded = open(unnest(table(&[1]),Expr::List(vec![])),&execution).await;
    assert!(expanded.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn empty_values_have_no_callback_but_unit_has_one_zero_column_row() {
    let execution = execution(1);
    let mut empty = open(table(&[]),&execution).await;
    assert!(empty.next_batch().await.unwrap().is_none());
    let mut unit = open(Arc::new(Relation::unit()),&execution).await;
    let page = unit.next_batch().await.unwrap().unwrap();assert_eq!(page.len,1);assert!(page.columns.is_empty());
    assert!(unit.next_batch().await.unwrap().is_none());
    let mut applied = open(apply(table(&[]),vec![Expr::Literal(Value::I64(1))]),&execution).await;
    assert!(applied.next_batch().await.unwrap().is_none());
}

fn grouped_count(input: Arc<Relation>,filter: Option<Expr>,global: bool) -> Arc<Relation> {
    let groups = if global { vec![] } else { vec![NamedExpr { field: output_field(1,LogicalType::Scalar(ScalarType::I64)),expr: schema().fields()[0].expression() }] };
    let aggregate = rtdb_plan::AggregateExpr { field: output_field(2,LogicalType::Scalar(ScalarType::I64)),function: rtdb_plan::AggregateFunction::CountStar,argument: None,distinct: false,filter,order_by: vec![] };
    let schema = Schema::new(groups.iter().map(|group|group.field.clone()).chain([aggregate.field.clone()]).collect()).unwrap();
    Arc::new(Relation::new(schema,RelationNode::Aggregate { input,groups,aggregates: vec![aggregate] }).unwrap())
}
fn row_numbers(input: Arc<Relation>) -> Arc<Relation> {
    let expression = rtdb_plan::WindowExpr { field: output_field(1,LogicalType::Scalar(ScalarType::I64)),function: rtdb_plan::WindowFunction::RowNumber };
    let schema = input.schema().concat(&Schema::new(vec![expression.field.clone()]).unwrap()).unwrap();
    Arc::new(Relation::new(schema,RelationNode::Window { input,partition_by: vec![],order_by: vec![],expressions: vec![expression] }).unwrap())
}

#[tokio::test]
async fn aggregate_and_window_publish_one_complete_result_page() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
        for (relation,count) in [(grouped_count(table(&[1,2,1]),None,false),2),(row_numbers(table(&[1,2,3])),3)] {
            let mut cursor = open(relation,&execution).await;
            let page = cursor.next_batch().await.unwrap().unwrap();assert_eq!(page.len,count);
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(cursor);drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        }
    }
}

#[tokio::test]
async fn aggregate_and_window_empty_results_preserve_global_count_row_only() {
    let execution = execution(1);
    for relation in [grouped_count(table(&[]),None,false),row_numbers(table(&[]))] {
        let mut cursor = open(relation,&execution).await;assert!(cursor.next_batch().await.unwrap().is_none());
    }
    let mut global = open(grouped_count(table(&[]),None,true),&execution).await;
    let page = global.next_batch().await.unwrap().unwrap();assert_eq!(values(page),[0]);
    assert!(global.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn limit_cannot_hide_a_filter_error_in_a_later_aggregate_result_group() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    let filter = Expr::binary(rtdb_plan::BinaryOp::Eq,Expr::binary(rtdb_plan::BinaryOp::Divide,Expr::Literal(Value::I64(1)),schema().fields()[0].expression()),Expr::Literal(Value::I64(1)));
    let input = grouped_count(table(&[1,0]),Some(filter),false);
    let relation = Arc::new(Relation::new(input.schema().clone(),RelationNode::Limit { input,offset: None,fetch: Some(Expr::Literal(Value::I64(1))) }).unwrap());
    let mut cursor = open(relation,&execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn evaluated_values_feed_the_batch_executor_as_arrow() {
    let execution = execution(2);
    let rows = [1, 3].map(|value| vec![Expr::binary(
        rtdb_plan::BinaryOp::Add, Expr::Literal(Value::I64(value)), Expr::Literal(Value::I64(1)),
    )]);
    let relation = Arc::new(Relation::new(schema(), RelationNode::Values { rows: rows.into() }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut batches = build_columns(runtime, execution).await.unwrap().unwrap();
    let batch = batches.next_batch().await.unwrap().unwrap();
    let [rtdb_columnar::Column::Arrow { array, .. }] = batch.columns.as_slice() else {
        panic!("expected computed Arrow column");
    };
    let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(values.values().as_ref(), [2, 4]);
}

#[tokio::test]
async fn single_row_values_keeps_bound_text_backing_alongside_a_computed_cell() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::Schema as ArrowSchema;
    use rtdb_columnar::Column;
    use rtdb_columnar::FundedBatch;
    use rtdb_plan::BinaryOp;

    let mut execution = execution(2);
    let source = MemoryBudget::new(1 << 20);
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let text = StringArray::from(vec![None, Some("bound é")]);
    let address = text.value(1).as_ptr();
    let args = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![rtdb_columnar::to_field("arg", &ty).unwrap()])),
        vec![Arc::new(text)],
    ).unwrap();
    let args = FundedBatch::admit_raw(args, &source).unwrap();
    execution.parameters = Arc::new(BoundParameters::from_arrow(args, 1, vec![ty.clone()], &execution.context.memory).unwrap());
    let fields = Schema::new(vec![schema().fields()[0].clone(), Field {
        id: ColumnId(1), name: "label".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: ty.clone(),
    }]).unwrap();
    let rows = vec![vec![
        Expr::binary(BinaryOp::Add, Expr::Literal(Value::I64(2)), Expr::Literal(Value::I64(3))),
        Expr::Parameter { index: 0, data_type: ty },
    ]];
    let relation = Arc::new(Relation::new(fields, RelationNode::Values { rows }).unwrap());
    let runtime = EmittedRelation::derive(relation, execution.parameters.types(), &execution.context.memory).unwrap();
    let mut batches = build_columns(runtime, execution.clone()).await.unwrap().unwrap();
    assert!(execution.parameters.known_value(0).is_none());
    drop(execution);
    let batch = batches.next_batch().await.unwrap().unwrap();
    drop(batches);

    let [number, Column::Arrow { array, field, .. }] = batch.columns.as_slice() else { panic!("Expected a bound Arrow text cell"); };
    assert_eq!(number.value(0).unwrap(), Value::I64(5));
    assert!(!field.is_nullable());
    let text = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(text.value(0), "bound é");
    assert_eq!(text.value(0).as_ptr(), address);
    assert!(source.used_bytes() > 0);
    drop(batch);
    assert_eq!(source.used_bytes(), 0);
}

#[tokio::test]
async fn mixed_values_copies_exact_bound_columns_without_decoding_their_parameters() {
    use arrow_array::{Array, BinaryArray, Float32Array, RecordBatch, StringArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use rtdb_columnar::Column;
    use rtdb_plan::{BinaryOp, CastTarget};

    let mut execution = execution(3);
    let source = MemoryBudget::new(1 << 20);
    let memory = Arc::clone(&execution.context.memory);
    let arrow = ArrowSchema::new(vec![
        ArrowField::new("text", DataType::Utf8, false),
        ArrowField::new("null_text", DataType::Utf8, true),
        ArrowField::new("binary", DataType::Binary, false),
        ArrowField::new("number_as_text", DataType::Utf8, false),
        ArrowField::new("float", DataType::Float32, false),
    ]);
    let types = arrow.fields().iter().map(|field| rtdb_columnar::from_field(field).unwrap()).collect::<Vec<_>>();
    let hidden = StringArray::from(vec!["unused", "hidden"]);
    let args = RecordBatch::try_new(Arc::new(arrow), vec![
        Arc::new(StringArray::from(vec!["unused", "é"])),
        Arc::new(StringArray::new(hidden.offsets().clone(), hidden.values().clone(), Some(NullBuffer::from(vec![true, false])))),
        Arc::new(BinaryArray::from_vec(vec![b"unused", b"\0\xff"])),
        Arc::new(StringArray::from(vec!["unused", "41"])),
        Arc::new(Float32Array::from(vec![1.0, -0.0])),
    ]).unwrap();
    let bound = rtdb_columnar::FundedBatch::admit_raw(args, &source).unwrap();
    execution.parameters = Arc::new(BoundParameters::from_arrow(bound, 1, types.clone(), &memory).unwrap());

    let param = |index: usize| Expr::Parameter { index, data_type: types[index].clone() };
    let int = LogicalType::Scalar(ScalarType::I64);
    let num = |offset| Expr::binary(BinaryOp::Add,
        Expr::cast_target(param(3), CastTarget::fixed(int.clone())),
        Expr::Literal(Value::I64(offset)),
    );
    let rows = vec![
        vec![param(0), num(1), param(2), param(1), param(4)],
        vec![param(1), num(0), param(2), param(1), param(4)],
        vec![param(0), num(2), param(2), param(1), param(4)],
    ];
    for (position, values) in [
        (0, vec![Value::Utf8("é".into()), Value::Null, Value::Utf8("é".into())]),
        (2, vec![Value::Binary(vec![0, 255]); 3]),
        (3, vec![Value::Null; 3]),
        (4, vec![Value::F32(-0.0); 3]),
    ] {
        let baseline = memory.used_bytes();
        let nulls = crate::operators::literals::bound_values_nulls(&rows, position, &execution.expressions()).unwrap().unwrap();
        let (column, charge) = crate::operators::literals::pack_bound_values_column(&rows, position, nulls, &execution.expressions()).unwrap();
        assert!(memory.used_bytes() > baseline);
        for (row, value) in values.iter().enumerate() {
            assert_eq!(column.value(row).unwrap(), *value);
        }
        drop((column, charge));
        assert_eq!(memory.used_bytes(), baseline);
    }
    let schema = Schema::new([types[1].clone(), int, types[2].clone(), types[1].clone(), types[4].clone()]
        .into_iter().enumerate().map(|(index, data_type)| Field {
            id: ColumnId(index as u32), name: format!("c{index}"), qualifier: None, qualified_only: false, unnamed: false, data_type,
        }).collect()).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Values { rows }).unwrap());
    let runtime = EmittedRelation::derive(relation, execution.parameters.types(), &memory).unwrap();
    let mut cursor = build_columns(runtime, execution.clone()).await.unwrap().unwrap();
    let batch = cursor.next_batch().await.unwrap().unwrap();
    assert!([0, 1, 2, 4].into_iter().all(|slot| execution.parameters.known_value(slot).is_none()));
    drop((cursor, execution));
    assert_eq!(source.used_bytes(), 0);

    let [Column::Arrow { array: text, field: text_field, .. }, computed, binary,
        Column::Arrow { array: nulls, logical: Some(LogicalType::Null), .. },
        Column::Arrow { array: float, .. }] = batch.columns.as_slice() else { panic!("Expected Arrow result columns"); };
    let text = text.as_any().downcast_ref::<StringArray>().unwrap();
    assert!(text_field.is_nullable());
    assert_eq!(text.iter().collect::<Vec<_>>(), [Some("é"), None, Some("é")]);
    assert_eq!(text.value_data(), "éé".as_bytes());
    assert_eq!(nulls.data_type(), &DataType::Null);
    let floats = float.as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(floats.values().iter().map(|value| value.to_bits()).collect::<Vec<_>>(), [(-0.0_f32).to_bits(); 3]);
    for (row, number) in [42, 41, 43].into_iter().enumerate() {
        assert_eq!(computed.value(row).unwrap(), Value::I64(number));
        assert_eq!(binary.value(row).unwrap(), Value::Binary(vec![0, 255]));
    }
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn mixed_values_reports_computed_errors_in_row_and_field_order() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::Schema as ArrowSchema;
    use rtdb_plan::BinaryOp;

    let mut execution = execution(2);
    let memory = &execution.context.memory;
    let ty = LogicalType::Scalar(ScalarType::Utf8);
    let args = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![rtdb_columnar::to_field("arg", &ty).unwrap()])),
        vec![Arc::new(StringArray::from(vec!["bound"]))],
    ).unwrap();
    let bound = rtdb_columnar::FundedBatch::admit_raw(args, memory).unwrap();
    execution.parameters = Arc::new(BoundParameters::from_arrow(bound, 0, vec![ty.clone()], memory).unwrap());
    let baseline = memory.used_bytes();
    let param = || Expr::Parameter { index: 0, data_type: ty.clone() };
    let int = |value| Expr::Literal(Value::I64(value));
    let divide = || Expr::binary(BinaryOp::Divide, int(1), int(0));
    let overflow = || Expr::binary(BinaryOp::Add, int(i64::MAX), int(1));
    for (first, code) in [
        (vec![param(), int(0), divide()], "rtdb.lang/division-by-zero"),
        (vec![param(), overflow(), divide()], "rtdb.lang/overflow-error"),
    ] {
        let rows = [first, vec![param(), overflow(), int(0)]];
        let error = super::materialize_columns(&rows, 3, &execution.expressions()).await.err().unwrap();
        assert_eq!(error.code.name, code);
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn numeric_list_batch_unnest_shares_one_child_array_across_parents() {
    use rtdb_plan::BinaryOp;

    let execution = execution(128);
    let baseline = execution.context.memory.used_bytes();
    let input = table(&[2, 3]);
    let parent = input.schema().fields()[0].expression();
    let element_type = LogicalType::from_legs([LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::F32), LogicalType::Null]);
    let element = Field { id: ColumnId(1), name: "element".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: element_type };
    let ordinal = Field { id: ColumnId(2), name: "ordinal".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I32) };
    let expr = Expr::List(vec![
        Expr::binary(BinaryOp::Add, parent, Expr::Literal(Value::I64(7))),
        Expr::Literal(Value::F32(-0.0)),
        Expr::Literal(Value::Null),
    ]);
    let schema = Schema::new(vec![input.schema().fields()[0].clone(), element.clone(), ordinal.clone()]).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Unnest { input, expr, element, ordinality: Some(ordinal), outer: false }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut batches = build_columns(runtime, execution.clone()).await.unwrap().unwrap();
    let batch = batches.next_batch().await.unwrap().unwrap();
    assert!(batches.next_batch().await.unwrap().is_none());
    drop(batches);
    assert_eq!(batch.len, 6);
    let (child, ..) = batch.columns[1].arrow_cell(0).unwrap().unwrap();
    assert_eq!(child.len(), 6);
    let expected = [
        (2, Value::I64(9), 1), (2, Value::F32(-0.0), 2), (2, Value::Null, 3),
        (3, Value::I64(10), 1), (3, Value::F32(-0.0), 2), (3, Value::Null, 3),
    ];
    for (row, (parent, element, ordinal)) in expected.into_iter().enumerate() {
        let (array, ..) = batch.columns[1].arrow_cell(row).unwrap().unwrap();
        assert!(std::ptr::eq(array, child));
        assert_eq!(batch.columns[0].value(row).unwrap(), Value::I64(parent));
        let actual = batch.columns[1].value(row).unwrap();
        assert_eq!(actual, element);
        if let Value::F32(value) = actual { assert_eq!(value.to_bits(), (-0.0f32).to_bits()); }
        assert_eq!(batch.columns[2].value(row).unwrap(), Value::I32(ordinal));
    }
    drop(batch);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn numeric_list_batch_projection_retains_the_list_and_element_layout() {
    use arrow_array::{Array, ListArray};
    use rtdb_plan::{BinaryOp, NamedExpr};

    let execution = execution(128);
    let input = table(&[2, 3]);
    let parent = input.schema().fields()[0].expression();
    let expr = Expr::List(vec![
        Expr::binary(BinaryOp::Add, parent, Expr::Literal(Value::I64(7))),
        Expr::Literal(Value::Null),
    ]);
    let field = Field { id: ColumnId(1), name: "items".into(), data_type: expr.data_type(), ..input.schema().fields()[0].clone() };
    let relation = Arc::new(input.project(vec![NamedExpr { field, expr }]).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut batches = build_columns(runtime, execution).await.unwrap().unwrap();
    let batch = batches.next_batch().await.unwrap().unwrap();
    let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[0] else { panic!("expected one list array"); };
    let array = array.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(array.value_offsets(), [0, 2, 4]);
    assert_eq!(array.null_count(), 0);
    assert_eq!(batch.columns[0].value(0).unwrap(), Value::list(vec![Value::I64(9), Value::Null]));
    assert_eq!(batch.columns[0].value(1).unwrap(), Value::list(vec![Value::I64(10), Value::Null]));
}

#[tokio::test]
async fn numeric_list_batch_unnest_reports_the_first_reached_element_error() {
    use rtdb_plan::BinaryOp;

    let execution = execution(128);
    let baseline = execution.context.memory.used_bytes();
    let input = table(&[0, 1]);
    let element = Field { id: ColumnId(1), name: "element".into(), ..input.schema().fields()[0].clone() };
    let parent = input.schema().fields()[0].expression();
    let expr = Expr::List(vec![
        Expr::binary(BinaryOp::Add, Expr::Literal(Value::I64(i64::MAX)), parent.clone()),
        Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), parent),
    ]);
    let schema = Schema::new(vec![input.schema().fields()[0].clone(), element.clone()]).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Unnest { input, expr, element, ordinality: None, outer: false }).unwrap());
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut batches = build_columns(runtime, execution.clone()).await.unwrap().unwrap();
    assert_eq!(batches.next_batch().await.err().unwrap().code.name, "rtdb.lang/division-by-zero");
    drop(batches);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn coalescing_keeps_semantic_batch_order_and_drops_partial_output_on_failure() {
    let execution = execution(60);
    let context = &execution.context;
    let pages = (0..5).map(|page| (page * 60..(page + 1) * 60).collect::<Vec<i64>>()).collect::<Vec<_>>();
    let (input, _) = input(pages.clone(), &execution);
    let mut cursor = crate::operators::coalesce_pages(input, Arc::clone(context));
    for span in [0..60, 60..120, 120..240, 240..300] {
        let batch = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(values(batch), span.collect::<Vec<_>>());
    }
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop(cursor);

    let input = Box::new(Input {
        pages: pages.into(), polls: Arc::new(AtomicUsize::new(0)), failure: Some(3), memory: Arc::clone(&context.memory),
    });
    let baseline = context.memory.used_bytes();
    let mut cursor = crate::operators::coalesce_pages(input, Arc::clone(context));
    drop(cursor.next_batch().await.unwrap().unwrap());
    drop(cursor.next_batch().await.unwrap().unwrap());
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "test/page");
    drop(cursor);
    assert_eq!(context.memory.used_bytes(), baseline);
}

#[tokio::test]
async fn batch_analysis_counts_arrow_rows() {
    let mut execution = execution(128);
    let relation = table(&[2, 3, 5]);
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let analysis = crate::analysis::AnalysisNode::new(runtime.physical(), &execution.context).unwrap();
    execution.analysis = Some(Arc::clone(&analysis));
    let mut batches = build_columns(runtime, execution).await.unwrap().unwrap();
    assert_eq!(batches.next_batch().await.unwrap().unwrap().len, 3);
    assert!(batches.next_batch().await.unwrap().is_none());
    let summary = analysis.rows(0).unwrap();
    assert_eq!(summary[0][6], Value::I64(1));
    assert_eq!(summary[0][7], Value::I64(3));
}
