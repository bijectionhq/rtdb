use std::{collections::{BTreeMap, VecDeque}, sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}}};
use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchCursor, ColumnBatch};
use rtdb_plan::{ColumnId, Field, PatchEndpoint, Schema};
use rtdb_query_operators::{expression_execution::OuterRows, patch::BatchPatchGaps};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, logical::{LogicalType, ScalarType, TimeUnit}, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;
use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions, execution::Execution};

fn timestamp(value: Timestamp, upper: bool) -> Value {
    if upper && value == Timestamp::MAX { Value::Null }
    else { Value::Timestamp { value: value.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }
}

type InputRow = (u8,i64,i64);
struct Input { pages: VecDeque<Vec<InputRow>>, memory: Arc<MemoryBudget>, polls: Arc<AtomicUsize>, dropped: Arc<AtomicBool>, extra: bool }
#[async_trait]
impl BatchCursor for Input {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.polls.fetch_add(1,Ordering::SeqCst);
        let Some(rows) = self.pages.pop_front() else { return Ok(None); };
        if rows.is_empty() { return ColumnBatch::empty_with_width(4 + usize::from(self.extra), &self.memory).map(Some); }
        let rows: Vec<Vec<Value>> = rows.into_iter().map(|(iid,from,to)| {
            let mut values = vec![Value::FixedSizeBinary(vec![iid;16]),timestamp(Timestamp(from),false),timestamp(Timestamp(to),true),Value::I64(7)];
            if self.extra { values.push(Value::Utf8("unwritten".into())); }
            values
        }).collect();
        ColumnBatch::from_rows(&rows, &self.memory).map(Some)
    }
}
impl Drop for Input { fn drop(&mut self) { self.dropped.store(true,Ordering::SeqCst); } }

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    QueryContext::new(catalog,MemoryBudget::new(1 << 24),Timestamp(0),"UTC", rtdb_value::labels::ReaderScope::Unrestricted,QueryOptions::default(),&CancellationToken::new()).unwrap()
}
async fn cursor(context: &Arc<QueryContext>, pages: Vec<Vec<InputRow>>, from: i64,to: i64) -> (BatchPatchGaps,Arc<AtomicUsize>,Arc<AtomicBool>) {
    cursor_with_extra(context,pages,from,to,false).await
}
async fn cursor_with_extra(context: &Arc<QueryContext>, pages: Vec<Vec<InputRow>>, from: i64,to: i64, extra: bool) -> (BatchPatchGaps,Arc<AtomicUsize>,Arc<AtomicBool>) {
    let polls = Arc::new(AtomicUsize::new(0));let dropped = Arc::new(AtomicBool::new(false));
    let input = Box::new(Input { pages: pages.into(),memory: Arc::clone(&context.memory),polls: Arc::clone(&polls),dropped: Arc::clone(&dropped),extra });
    let mut fields: Vec<_> = [LogicalType::Scalar(ScalarType::FixedSizeBinary(16)),timestamp(Timestamp(0),false).logical_type(),timestamp(Timestamp(0),false).logical_type().maybe(),LogicalType::Scalar(ScalarType::I64)].into_iter().enumerate().map(|(index,data_type)| Field { id: ColumnId(index as u32),name: format!("c{index}"),qualifier: None,qualified_only: false,unnamed: false,data_type }).collect();
    if extra { fields.push(Field { id: ColumnId(4),name: "extra".into(),qualifier: None,qualified_only: false,unnamed: false,data_type: LogicalType::Scalar(ScalarType::Utf8) }); }
    let schema = Schema::new(fields).unwrap();
    let execution = Execution { context: Arc::clone(context),parameters: Arc::new(rtdb_eval::parameters::BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),bindings: None,analysis: None };
    (BatchPatchGaps::new(input,&schema,[ColumnId(0),ColumnId(1),ColumnId(2),ColumnId(3)],PatchEndpoint::at_timestamp(Timestamp(from)),PatchEndpoint::at_timestamp(Timestamp(to)),execution.expressions()).unwrap(),polls,dropped)
}

#[tokio::test]
async fn only_the_four_selected_columns_are_written_on_copied_rows() {
    let context = context();
    let (mut cursor,_,_) = cursor_with_extra(&context,vec![vec![(1,10,20),(2,12,23)]],0,30,true).await;
    let mut ids = Vec::new();
    let mut documents = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        for row in 0..page.len {
            ids.push(page.columns[0].value(row).unwrap());
            assert_eq!(page.columns[4].value(row).unwrap(), Value::Null);
            documents.push(page.columns[3].value(row).unwrap());
        }
    }
    assert_eq!(ids, [1, 1, 1, 2, 2, 2].map(|iid| Value::FixedSizeBinary(vec![iid; 16])));
    assert_eq!(documents, [Value::Null, Value::I64(7), Value::Null, Value::Null, Value::I64(7), Value::Null]);
    drop(cursor);
    assert_eq!(context.memory.used_bytes(), 0);
}
fn intervals(page: ColumnBatch) -> Vec<(i64,i64,bool)> {
    let mut rows = Vec::new();
    for row in 0..page.len {
        rows.push((rtdb_lang::timestamp_micros(&page.columns[1].value(row).unwrap(),"UTC").unwrap().0,match &page.columns[2].value(row).unwrap() { Value::Null => i64::MAX,value => rtdb_lang::timestamp_micros(value,"UTC").unwrap().0 },matches!(page.columns[3].value(row).unwrap(),Value::Null)));
    }
    rows
}

#[tokio::test]
async fn iid_progress_crosses_page_boundaries_and_empty_pages_remain_visible() {
    let context = context();
    let (mut cursor,polls,dropped) = cursor(&context,vec![vec![],vec![(1,10,20)],vec![(1,30,40)]],0,50).await;
    assert!(intervals(cursor.next_batch().await.unwrap().unwrap()).is_empty());
    assert_eq!(intervals(cursor.next_batch().await.unwrap().unwrap()),[(0,10,true),(10,20,false)]);
    assert_eq!(intervals(cursor.next_batch().await.unwrap().unwrap()),[(20,30,true),(30,40,false)]);
    assert_eq!(intervals(cursor.next_batch().await.unwrap().unwrap()),[(40,50,true)]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    assert_eq!(polls.load(Ordering::SeqCst),4);
    drop(cursor);assert!(dropped.load(Ordering::SeqCst));assert_eq!(context.memory.used_bytes(),0);
}

#[tokio::test]
async fn clipped_rows_and_raw_gap_progress_preserve_empty_and_inverted_intervals() {
    let context = context();
    for (bounds,input,expected) in [
        ((5,5),vec![(1,0,10)],vec![(5,5,false)]),
        ((2,3),vec![(1,0,1)],vec![(2,1,false),(1,3,true)]),
        ((0,10),vec![(1,20,30),(1,40,50)],vec![(0,10,true),(20,10,false),(30,10,true),(40,10,false)]),
        ((0,10),vec![(2,5,8),(1,2,4)],vec![(0,5,true),(5,8,false),(8,10,true),(0,2,true),(2,4,false),(4,10,true)]),
        ((0,10),vec![(1,5,3)],vec![(0,5,true),(5,3,false),(3,10,true)]),
    ] {
        let (mut cursor,_,_) = cursor(&context,vec![input],bounds.0,bounds.1).await;
        let mut actual = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            actual.extend(intervals(page));
        }
        assert_eq!(actual, expected);
        drop(cursor);assert_eq!(context.memory.used_bytes(),0);
    }
}

#[tokio::test]
async fn returned_page_outlives_cursor_and_cancellation_does_not_pull_another_page() {
    let context = context();
    let (mut cursor,polls,dropped) = cursor(&context,vec![vec![(1,10,20)],vec![(1,30,40)]],0,50).await;
    let page = cursor.next_batch().await.unwrap().unwrap();
    context.cancellation.cancel();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");
    assert_eq!(polls.load(Ordering::SeqCst),1);
    drop(cursor);assert!(dropped.load(Ordering::SeqCst));assert!(context.memory.used_bytes() > 0);
    drop(page);assert_eq!(context.memory.used_bytes(),0);
}
