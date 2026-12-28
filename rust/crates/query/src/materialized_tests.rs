use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch};
use rtdb_plan::{ColumnId, Expr, Field, MaterializedBinding, Relation, RelationNode, Schema};
use rtdb_query_operators::materialized::{BindingInput, BindingScope, ColumnReference, MaterializedWork, ScanDemand};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{
    error::Result,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    value::Value,
}};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};

struct GateInput {
    emitted: bool,
    started: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
    closed: Arc<AtomicBool>,
    memory: Arc<MemoryBudget>,
}

#[async_trait]
impl BatchCursor for GateInput {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if !self.emitted {
            self.emitted = true;
            return ColumnBatch::from_rows(&[vec![Value::I64(1)]], &self.memory).map(Some);
        }
        if let Some(started) = self.started.take() { let _ = started.send(()); }
        let _ = (&mut self.release).await;
        Ok(None)
    }
}
impl Drop for GateInput { fn drop(&mut self) { self.closed.store(true, Ordering::SeqCst); } }

struct Pages { pages: VecDeque<Vec<i64>>, polls: Arc<AtomicUsize>, memory: Arc<MemoryBudget> }

#[async_trait]
impl BatchCursor for Pages {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        let Some(values) = self.pages.pop_front() else { return Ok(None); };
        if values.is_empty() { return ColumnBatch::empty_with_width(1, &self.memory).map(Some); }
        let rows: Vec<Vec<Value>> = values.into_iter().map(|value| vec![Value::I64(value)]).collect();
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}

fn context(batch_rows: usize) -> Arc<QueryContext> {
    context_with_options(QueryOptions { batch_rows, ..Default::default() })
}

fn context_with_options(options: QueryOptions) -> Arc<QueryContext> {
    let catalog = CatalogSnapshot::new(
        "xtdb",
        BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source))])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 24), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, options, &CancellationToken::new()).unwrap()
}

fn definition() -> Arc<MaterializedBinding> {
    let field = Field { id: ColumnId(0), name: "n".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    Arc::new(MaterializedBinding { name: "c.1".into(), relation: Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values { rows: vec![] }).unwrap()) })
}

#[tokio::test]
async fn lexical_lookup_accepts_equal_definitions_and_stops_at_a_shadow() {
    let context = context(1);
    let outer = definition();
    let schema = outer.relation.schema().clone();
    let inner = Arc::new(MaterializedBinding {
        name: outer.name.clone(),
        relation: Arc::new(Relation::new(schema.clone(), RelationNode::Values {
            rows: vec![vec![Expr::Literal(Value::I64(9))]],
        }).unwrap()),
    });
    let scope = |binding, parent, pages| {
        let input = Pages { pages, polls: Arc::new(AtomicUsize::new(0)), memory: context.memory.clone() };
        BindingScope::columns(binding, BindingInput::Opened(Box::new(input)), schema.clone(), parent, context.clone()).unwrap()
    };
    let parent = scope(outer.clone(), None, VecDeque::new());
    let equivalent = definition();
    assert!(!Arc::ptr_eq(&outer, &equivalent));
    let mut empty = parent.open_columns(&equivalent, ScanDemand::Rows).await.unwrap();
    assert!(empty.next_batch().await.unwrap().is_none());
    let child = scope(inner.clone(), Some(parent), VecDeque::from([vec![9]]));
    let error = child.open_columns(&outer, ScanDemand::AdmissionOnly).await.err().unwrap();
    assert_eq!(error.code, crate::errors::MATERIALIZED_BINDING);
    let mut cursor = child.open_columns(&inner, ScanDemand::Rows).await.unwrap();
    assert_eq!(cursor.next_batch().await.unwrap().unwrap().columns[0].value(0).unwrap(), Value::I64(9));
}

#[tokio::test]
async fn an_admission_check_leaves_a_deferred_input_to_the_reference_that_reads_it() {
    let context = context(1);
    let definition = definition();
    let demands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (asked, memory) = (Arc::clone(&demands), Arc::clone(&context.memory));
    let input = BindingInput::Deferred(Box::new(move |demand| {
        asked.lock().unwrap().push(demand == ScanDemand::Rows);
        let pages = Pages { pages: VecDeque::from([vec![9]]), polls: Arc::new(AtomicUsize::new(0)), memory: Arc::clone(&memory) };
        let opening: std::pin::Pin<Box<dyn Future<Output = Result<BoxBatchCursor>> + Send>> = Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(Box::new(pages) as BoxBatchCursor)
        });
        opening
    }));
    let scope = BindingScope::columns(Arc::clone(&definition), input, definition.relation.schema().clone(), None, context.clone()).unwrap();
    let (checked, read) = tokio::join!(
        biased;
        scope.open_columns(&definition, ScanDemand::AdmissionOnly),
        scope.open_columns(&definition, ScanDemand::Rows),
    );
    assert!(checked.unwrap().next_batch().await.unwrap().is_none());
    assert_eq!(read.unwrap().next_batch().await.unwrap().unwrap().columns[0].value(0).unwrap(), Value::I64(9));
    assert_eq!(*demands.lock().unwrap(), [false, true], "the check ends before the input is taken");
    scope.open_columns(&definition, ScanDemand::AdmissionOnly).await.unwrap();
    assert_eq!(demands.lock().unwrap().len(), 2, "a settled input is not opened again");
}

#[tokio::test]
async fn independent_references_replay_original_pages_including_empty_pages() {
    for (batch_rows, materialized_spill_rows) in [(1, 100), (1024, 2)] {
        let context = context_with_options(QueryOptions { batch_rows, materialized_spill_rows, ..Default::default() });
        let definition = definition();
        let polls = Arc::new(AtomicUsize::new(0));
        let input = Box::new(Pages { pages: VecDeque::from([vec![1, 2], vec![], vec![3]]), polls: Arc::clone(&polls), memory: Arc::clone(&context.memory) });
        let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), definition.relation.schema().clone(), None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
        let mut first = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 4);
        assert_eq!(context.spill_bytes() > 0, materialized_spill_rows < 3);
        let mut second = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 4);
        drop(scope);
        for cursor in [&mut first, &mut second] {
            let page = cursor.next_batch().await.unwrap().unwrap();
            assert_eq!(page.len, 2);
            assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(1));
            assert_eq!(page.columns[0].value(1).unwrap(), Value::I64(2));
            let empty = cursor.next_batch().await.unwrap().unwrap();
            assert_eq!((empty.len, empty.columns.len()), (0, 1));
            assert_eq!(cursor.next_batch().await.unwrap().unwrap().columns[0].value(0).unwrap(), Value::I64(3));
            assert!(cursor.next_batch().await.unwrap().is_none());
        }
        drop(first);
        drop(second);
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn materialized_arrow_replay_keeps_the_record_fields_present_in_each_page() {
    use arrow_array::RecordBatch;
    use rtdb_columnar::{FundedBatch, copy_array, to_field};
    use rtdb_storage_encoding::ordered::StructFields;

    let context = context_with_options(QueryOptions { materialized_spill_rows: 0, ..Default::default() });
    let value = Value::Struct(StructFields::from([("a".into(), Value::I64(3))]));
    let actual = value.logical_type();
    let declared = LogicalType::Struct(StructFields::from([
        ("a".into(), LogicalType::Scalar(ScalarType::I64)),
        ("b".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
    ]));
    let schema = Schema::new(vec![Field {
        id: ColumnId(0), name: "doc".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: declared,
    }]).unwrap();
    let definition = Arc::new(MaterializedBinding {
        name: "nested".into(),
        relation: Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap()),
    });
    let array = copy_array(&actual, std::slice::from_ref(&value)).unwrap();
    let input = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![to_field("doc", &actual).unwrap()])), vec![array]).unwrap();
    let input = ColumnBatch::from_funded(FundedBatch::admit_raw(input, &context.memory).unwrap(), &context.memory).unwrap();
    let input = rtdb_query_operators::single_batch(Some(input), Arc::clone(&context));
    let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), schema, None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
    let mut cursor = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert!(matches!(page.columns[0], Column::Arrow { .. }));
    assert_eq!(page.columns[0].value(0).unwrap(), value);
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn a_binding_spills_past_its_configured_bytes_and_not_for_what_else_holds_its_budget() {
    for (materialized_memory_bytes, crowded, spills) in [(1, false, true), (64 << 20, true, false)] {
        let context = context_with_options(QueryOptions { materialized_memory_bytes, ..Default::default() });
        let definition = definition();
        let _other = crowded.then(|| context.memory.reserve(context.memory.available_bytes() - (1 << 20)).unwrap());
        let pages = VecDeque::from(vec![vec![1, 2]; 64]);
        let input = Box::new(Pages { pages, polls: Arc::new(AtomicUsize::new(0)), memory: Arc::clone(&context.memory) });
        let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), definition.relation.schema().clone(), None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
        let mut reader = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
        assert_eq!(context.spill_bytes() > 0, spills, "{materialized_memory_bytes}");
        let mut rows = 0;
        while let Some(page) = reader.next_batch().await.unwrap() { rows += page.len; }
        assert_eq!(rows, 128);
    }
}

#[tokio::test]
async fn a_materialized_empty_page_keeps_its_columns_under_a_tight_spill_limit() {
    let context = context_with_options(QueryOptions { spill_limit_bytes: 96, ..Default::default() });
    let definition = definition();
    let schema = definition.relation.schema().clone();
    let memory = &context.memory;
    let batch = ColumnBatch::empty_with_width(1, memory).unwrap();
    let input = rtdb_query_operators::single_batch(Some(batch), Arc::clone(&context));
    let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), schema, None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
    let mut reader = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
    let page = reader.next_batch().await.unwrap().unwrap();
    assert_eq!(page.columns.len(), 1);
    assert_eq!(page.len, 0);
    assert!(reader.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn column_references_replay_empty_and_zero_column_pages() {
    #[derive(Default)]
    struct Batches(VecDeque<ColumnBatch>);
    #[async_trait]
    impl BatchCursor for Batches {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.pop_front()) }
    }

    let context = context(1);
    let schema = Schema::default();
    let relation = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let definition = Arc::new(MaterializedBinding { name: "empty-fields".into(), relation });
    let input = [0, 2].into_iter().map(|count| {
        ColumnBatch::settled(vec![], count, context.memory.reserve(0).unwrap()).unwrap()
    }).collect::<VecDeque<_>>();
    let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(Box::new(Batches(input))), schema, None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
    let mut first = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
    let mut second = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
    drop(scope);
    for cursor in [&mut first, &mut second] {
        for len in [0, 2] {
            let batch = cursor.next_batch().await.unwrap().unwrap();
            assert!(batch.columns.is_empty());
            assert_eq!(batch.len, len);
        }
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
    drop((first, second));
    crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn replayed_arrow_pages_share_funding_after_both_readers_and_the_binding_close() {
    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_columnar::SelectedColumn;

    let rows = 1024;
    for selected in [false, true] {
        let context = context(1);
        let memory = &context.memory;
        let definition = definition();
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows).map(|row| row as i64)));
        let array_bytes = array.get_array_memory_size();
        let field = Arc::new(ArrowField::new("n", DataType::Int64, false));
        let logical = Some(LogicalType::Scalar(ScalarType::I64));
        let (column, shared_bytes) = if selected {
            let owner = memory.reserve(array_bytes).unwrap();
            let picks = (0..rows).rev().map(|row| (0, row)).collect::<Vec<_>>();
            let shared_bytes = array_bytes + picks.len() * std::mem::size_of::<(usize, usize)>();
            let selection = SelectedColumn::new(
                vec![Some((array, field, logical, Some(owner)))], Arc::new(picks),
            );
            (Column::Selected(selection), shared_bytes)
        } else {
            (Column::Arrow { array, field, logical }, array_bytes)
        };
        let mut batch = ColumnBatch::settled(vec![], rows, memory.reserve(256).unwrap()).unwrap();
        batch.append_column(column, memory.reserve(shared_bytes).unwrap(), memory).unwrap();
        let input = rtdb_query_operators::single_batch(Some(batch), Arc::clone(&context));
        let scope = BindingScope::columns(
            Arc::clone(&definition), BindingInput::Opened(input), definition.relation.schema().clone(), None, Arc::clone(&context) as Arc<dyn MaterializedWork>,
        ).unwrap();
        let mut first = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
        let mut second = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;

        let pressure = memory.reserve(memory.available_bytes() - 4096).unwrap();
        let first_page = first.next_batch().await.unwrap().unwrap();
        let last_page = second.next_batch().await.unwrap().unwrap();
        assert_eq!((first_page.len, last_page.len), (rows, rows));
        assert!(first.next_batch().await.unwrap().is_none());
        assert!(second.next_batch().await.unwrap().is_none());
        drop((pressure, first, second, scope, first_page));

        assert!(memory.used_bytes() >= shared_bytes);
        assert_eq!(last_page.working_set_bytes(memory).unwrap(), memory.used_bytes());
        let expected = if selected { (rows - 1) as i64 } else { 0 };
        assert_eq!(last_page.columns[0].value(0).unwrap(), Value::I64(expected));
        drop(last_page);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn canceled_reference_rejects_the_next_page_without_retaining_a_partial_page() {
    let context = context(1);
    let definition = definition();
    let input = Box::new(Pages { pages: VecDeque::from([vec![1], vec![2, 3]]), polls: Arc::new(AtomicUsize::new(0)), memory: Arc::clone(&context.memory) });
    let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), definition.relation.schema().clone(), None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
    let mut cursor = scope.open_columns(&definition, ScanDemand::Rows).await.unwrap();
    drop(cursor.next_batch().await.unwrap().unwrap());
    context.cancellation.cancel();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.query-operators/query-cancelled");
    drop(cursor);
    drop(scope);
    crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn incomplete_framed_spill_is_rejected_without_retaining_output_rows() {
    let context = context(1);
    let mut writer = context.spill.create(&context.memory).await.unwrap();
    writer.write_frame(vec![1]).await.unwrap();
    let file = writer.finish().await.unwrap();
    let manifest_bytes = context.memory.used_bytes();
    let work: Arc<dyn MaterializedWork> = Arc::clone(&context) as Arc<dyn MaterializedWork>;
    let mut cursor = ColumnReference::new(&file, &work, 1).await.unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.query/invalid-spill");
    assert_eq!(context.memory.used_bytes(), manifest_bytes);
    drop(cursor);
    drop(file);
    crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn dropping_materialization_future_closes_input_and_deletes_partial_spill() {
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source))])).unwrap();
    let options = QueryOptions { materialized_spill_rows: 0, ..Default::default() };
    let context = QueryContext::new(catalog, MemoryBudget::new(1 << 24), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, options, &CancellationToken::new()).unwrap();
    let field = Field { id: ColumnId(0), name: "n".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    let definition = Arc::new(MaterializedBinding { name: "c.1".into(), relation: Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1))]] }).unwrap()) });
    let (started, wait_started) = oneshot::channel();
    let (_release, wait_release) = oneshot::channel();
    let closed = Arc::new(AtomicBool::new(false));
    let input = Box::new(GateInput { emitted: false, started: Some(started), release: wait_release, closed: Arc::clone(&closed), memory: Arc::clone(&context.memory) });
    let scope = BindingScope::columns(Arc::clone(&definition), BindingInput::Opened(input), definition.relation.schema().clone(), None, Arc::clone(&context) as Arc<dyn MaterializedWork>).unwrap();
    let opening = tokio::spawn(async move { scope.open_columns(&definition, ScanDemand::Rows).await });
    wait_started.await.unwrap();
    assert!(context.spill_bytes() > 0);
    assert!(!closed.load(Ordering::SeqCst));
    opening.abort();
    match opening.await { Err(error) => assert!(error.is_cancelled()), Ok(_) => panic!("Materialization completed through a closed gate") }
    assert!(closed.load(Ordering::SeqCst));
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while context.spill_bytes() != 0 || context.memory.used_bytes() != 0 {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
}
