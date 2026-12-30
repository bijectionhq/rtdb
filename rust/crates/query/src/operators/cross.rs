use std::sync::Arc;
use async_trait::async_trait;
use rtdb_budget::paid::PaidVec;
use rtdb_value::error::{Anomaly, Result};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, RowExpansion, expanded_column, poll_nested_batch, size_error as column_size_error};

use super::{batch_shape::cross_pair, batches_step::nonempty, invalid};

#[path = "cross_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cross_step;
use cross_step::{Expansion, Failure};

enum State {
    Pending { left: BoxBatchCursor,right: BoxBatchCursor },
    Ready { left: PaidVec<ColumnBatch>,right: BoxBatchCursor,current: Option<ColumnBatch>,next_left: usize },
    Done,
}

pub struct CrossBatchJoin<W> { state: State, work: Arc<W> }

impl<W> CrossBatchJoin<W> {
    pub fn new(left: BoxBatchCursor, right: BoxBatchCursor, work: Arc<W>) -> Self {
        Self { state: State::Pending { left, right }, work }
    }
}

#[async_trait]
impl<W: BatchWork + Send> BatchCursor for CrossBatchJoin<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.work.check_cancelled()?;
        self.state = match std::mem::replace(&mut self.state, State::Done) {
            State::Pending { mut left, mut right } => {
                let Some(pages) = left_pages(&mut left, &mut right, &self.work).await? else { return Ok(None); };
                State::Ready { left: pages, right, current: None, next_left: 0 }
            }
            state => state,
        };
        let State::Ready { left, right, current, next_left } = &mut self.state else { return Ok(None); };
        let (advance, pair) = cross_pair(left, *next_left, current.is_some());
        if advance {
            *current = None;
            *current = right_page(poll_nested_batch(right.as_mut()).await, left, &self.work)?;
            *next_left = 0;
        }
        let Some((left, right, next)) = cross_step::pair(pair, current.as_ref()) else {
            self.state = State::Done;
            return Ok(None);
        };
        let (output, next) = cross_step::delivered(cross_batch(left, right, &self.work), next)?;
        *next_left = next;
        Ok(Some(output))
    }
}

async fn left_pages<W: BatchWork + Send>(
    left: &mut BoxBatchCursor, right: &mut BoxBatchCursor, work: &Arc<W>,
) -> Result<Option<PaidVec<ColumnBatch>>> {
    let mut pages = PaidVec::new(work.memory());
    loop {
        let page = match poll_nested_batch(left.as_mut()).await {
            Ok(Some(page)) => page,
            Ok(None) => return Ok(Some(pages)),
            Err(error) => return left_failed(error, right, work).await.map(|()| None),
        };
        work.check_cancelled()?;
        pages.push(page)?;
    }
}

async fn left_failed<W: BatchWork + Send>(error: Anomaly, right: &mut BoxBatchCursor, work: &Arc<W>) -> Result<()> {
    loop {
        let page = poll_nested_batch(right.as_mut()).await?;
        match cross_step::left_failure(page.as_ref().map(|page| nonempty(page.len))) {
            Failure::ReadMore => continue,
            Failure::Propagate => return Err(error),
            Failure::Empty => return work.check_cancelled(),
        }
    }
}

fn right_page<W: BatchWork + Send>(
    page: Result<Option<ColumnBatch>>, left: &PaidVec<ColumnBatch>, work: &Arc<W>,
) -> Result<Option<ColumnBatch>> {
    let Err(error) = page else { return page; };
    cross_step::right_failure(left.iter().any(|page| nonempty(page.len)), error)?;
    work.check_cancelled()?;
    Ok(None)
}

fn expansion(plan: Expansion) -> RowExpansion {
    match plan {
        Expansion::Each(stride) => RowExpansion::RepeatEach(stride),
        Expansion::Page(stride) => RowExpansion::RepeatPage(stride),
    }
}

pub(crate) fn cross_batch(left: &ColumnBatch, right: &ColumnBatch, context: &dyn BatchWork) -> Result<ColumnBatch> {
    let rows = product(left.len, right.len)?;
    let memory = context.memory();
    let width = super::batch_shape::joined_width(left.columns.len(), right.columns.len()).ok_or_else(column_size_error)?;
    let Some((each, page)) = cross_step::product_layout(nonempty(rows), right.len) else {
        return ColumnBatch::empty_with_width(width, memory);
    };
    let mut output = ColumnBatch::with_column_capacity(rows, width, memory)?;
    for (batch, expansion) in [(left, expansion(each)), (right, expansion(page))] {
        for (position, column) in batch.columns.iter().enumerate() {
            context.check_cancelled()?;
            let (column, custody) = expanded_column(column, batch.column_reservation(position), &expansion, rows, memory)?;
            output.append_column(column, custody, memory)?;
        }
    }
    context.check_cancelled()?;
    Ok(output)
}

fn product(left: usize, right: usize) -> Result<usize> {
    super::batch_shape::product_rows(left, right).ok_or_else(size_error)
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(super::errors::CROSS_JOIN_SIZE,"Cross join page exceeds its supported row or allocation size") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use std::{collections::VecDeque, sync::atomic::{AtomicBool, AtomicUsize, Ordering}};
    use {rtdb_value::error::Anomaly, rtdb_storage_encoding::value::Value};

    struct Input { pages: VecDeque<Vec<i64>>,polls: Arc<AtomicUsize>,closed: Arc<AtomicBool>,memory: Arc<MemoryBudget>,fail_at: Option<usize> }
    #[async_trait]
    impl BatchCursor for Input {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            let poll = self.polls.fetch_add(1,Ordering::SeqCst);
            if self.fail_at == Some(poll) { return Err(Anomaly::from_code(rtdb_value::error::Code::new("test/input", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Input failed")); }
            let Some(values) = self.pages.pop_front() else { return Ok(None); };
            if values.is_empty() { return ColumnBatch::empty_with_width(1, &self.memory).map(Some); }
            let rows: Vec<Vec<Value>> = values.into_iter().map(|value| vec![Value::I64(value)]).collect();
            ColumnBatch::from_rows(&rows, &self.memory).map(Some)
        }
    }
    impl Drop for Input { fn drop(&mut self) { self.closed.store(true,Ordering::SeqCst); } }
    struct Work { memory: Arc<MemoryBudget>, cancelled: AtomicBool }

    impl BatchWork for Work {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
        fn check_cancelled(&self) -> Result<()> {
            if self.cancelled.load(Ordering::Acquire) {
                return Err(Anomaly::from_code(super::super::errors::QUERY_CANCELLED, "Query execution was cancelled"));
            }
            Ok(())
        }
    }

    fn context() -> Arc<Work> {
        Arc::new(Work { memory: MemoryBudget::new(1 << 24), cancelled: AtomicBool::new(false) })
    }

    fn input(pages: Vec<Vec<i64>>, context: &Arc<Work>) -> (Input, Arc<AtomicUsize>, Arc<AtomicBool>) {
        let polls = Arc::new(AtomicUsize::new(0));let closed = Arc::new(AtomicBool::new(false));
        (Input { pages: pages.into(),polls: Arc::clone(&polls),closed: Arc::clone(&closed),memory: Arc::clone(&context.memory),fail_at: None },polls,closed)
    }
    fn values(page: ColumnBatch) -> Vec<Vec<Value>> {
        (0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect()).collect()
    }

    #[tokio::test]
    async fn cross_join_retains_left_pages_and_emits_left_major_rows_for_each_page_pair() {
        let context = context();
        let (left,left_polls,left_closed) = input(vec![vec![1,2],vec![3]],&context);
        let (right,right_polls,right_closed) = input(vec![vec![10,20],vec![30]],&context);
        let mut cursor = CrossBatchJoin::new(Box::new(left),Box::new(right),Arc::clone(&context));
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),vec![vec![Value::I64(1),Value::I64(10)],vec![Value::I64(1),Value::I64(20)],vec![Value::I64(2),Value::I64(10)],vec![Value::I64(2),Value::I64(20)]]);
        assert_eq!(left_polls.load(Ordering::SeqCst),3);assert!(left_closed.load(Ordering::SeqCst));assert_eq!(right_polls.load(Ordering::SeqCst),1);
        assert_eq!(values(cursor.next_batch().await.unwrap().unwrap()),vec![vec![Value::I64(3),Value::I64(10)],vec![Value::I64(3),Value::I64(20)]]);
        assert_eq!(right_polls.load(Ordering::SeqCst),1);
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().len,2);
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().len,1);
        assert!(cursor.next_batch().await.unwrap().is_none());assert!(right_closed.load(Ordering::SeqCst));
        drop(cursor);assert_eq!(context.memory.used_bytes(),0);
    }

    #[tokio::test]
    async fn cross_join_materializes_arrow_columns_in_left_major_order() {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_columnar::Column;

        struct Batches(VecDeque<ColumnBatch>);
        #[async_trait]
        impl BatchCursor for Batches {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.0.pop_front()) }
        }

        let context = context();
        let input = |pages: Vec<Vec<i64>>| {
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
            Box::new(Batches(pages.into_iter().map(|page| {
                let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(page))]).unwrap();
                ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(batch, &context.memory).unwrap(), &context.memory).unwrap()
            }).collect())) as BoxBatchCursor
        };
        let mut cursor = CrossBatchJoin::new(input(vec![vec![1, 2], vec![3]]), input(vec![vec![10, 20]]), Arc::clone(&context));
        for expected in [[vec![1, 1, 2, 2], vec![10, 20, 10, 20]], [vec![3, 3], vec![10, 20]]] {
            let batch = cursor.next_batch().await.unwrap().unwrap();
            for (column, expected) in batch.columns.iter().zip(expected) {
                assert!(matches!(column, Column::Selected(_)));
                let (_, field, logical, _) = column.arrow_cell(0).unwrap().unwrap();
                let (array, _charge) = rtdb_columnar::relayout_output(column, logical.unwrap(), field, &context.memory).unwrap().unwrap();
                assert_eq!(array.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), expected.as_slice());
            }
        }
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop(cursor);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn cross_join_keeps_source_payloads_under_a_charge_independent_of_the_product() {
        use arrow_array::{ArrayRef, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let context = context();
        let input = |values: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
            let batch = RecordBatch::try_new(schema, vec![values]).unwrap();
            ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(batch, &context.memory).unwrap(), &context.memory).unwrap()
        };
        let left_source: ArrayRef = Arc::new(StringArray::from_iter_values((0..256).map(|row| format!("left-{row}"))));
        let right_source: ArrayRef = Arc::new(StringArray::from_iter_values((0..256).map(|row| format!("right-{row}"))));
        let left = input(Arc::clone(&left_source));
        let right = input(Arc::clone(&right_source));
        let before = context.memory.used_bytes();
        let result = cross_batch(&left, &right, &context).unwrap();
        assert!(context.memory.used_bytes() - before < 16 * 1024);
        drop((left, right));

        let result = result.slice(255, 2, &context.memory).unwrap();
        for (column, source, positions) in [
            (&result.columns[0], left_source, [0, 1]),
            (&result.columns[1], right_source, [255, 0]),
        ] {
            for (row, position) in positions.into_iter().enumerate() {
                let (array, _, _, offset) = column.arrow_cell(row).unwrap().unwrap();
                assert_eq!(array.to_data().buffers()[1].as_ptr(), source.to_data().buffers()[1].as_ptr());
                assert_eq!(offset, position);
            }
        }
        assert_eq!(result.working_set_bytes(&context.memory).unwrap(), context.memory.used_bytes());
        drop(result);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn cross_join_checks_the_product_before_expanding() {
        let limit = i32::MAX as usize;
        assert_eq!(product(limit, 1).unwrap(), limit);
        assert_eq!(product(limit, 2).unwrap_err().code.name, "rtdb.query/cross-join-size");
        assert_eq!(product(usize::MAX, 2).unwrap_err().code.name, "rtdb.query/cross-join-size");
    }

    #[test]
    fn cross_join_repeats_null_cells_without_their_hidden_binary_bytes() {
        use arrow_array::{BinaryArray, Int64Array, RecordBatch};
        use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_columnar::Column;

        let context = context();
        let hidden = 1 << 20;
        let bytes = BinaryArray::new(OffsetBuffer::new(vec![0, hidden as i32].into()),
            Buffer::from_vec(vec![b'x'; hidden]), Some(NullBuffer::new_null(1)));
        let left = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("bytes", DataType::Binary, true)])), vec![Arc::new(bytes)]).unwrap();
        let right = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("number", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![0; 8]))]).unwrap();
        let left = ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(left, &context.memory).unwrap(), &context.memory).unwrap();
        let right = ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_raw(right, &context.memory).unwrap(), &context.memory).unwrap();
        let result = cross_batch(&left, &right, &context).unwrap();
        let Column::Selected(_) = &result.columns[0] else { panic!("Expected selected null cells"); };
        drop(left);
        for row in 0..result.len {
            assert_eq!(result.columns[0].value(row).unwrap(), Value::Null);
        }
        let ty = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary).maybe();
        let field = rtdb_columnar::to_field("bytes", &ty).unwrap();
        let (array, _reservation) = rtdb_columnar::relayout_output(&result.columns[0], &ty, &field, &context.memory).unwrap().unwrap();
        assert!(array.as_any().downcast_ref::<BinaryArray>().unwrap().value_data().is_empty());
    }

    #[tokio::test]
    async fn empty_cross_pages_are_emitted_but_absent_left_still_advances_first_right_page() {
        let context = context();
        let (left,_,_) = input(vec![vec![],vec![1]],&context);
        let (right,_,_) = input(vec![vec![],vec![2]],&context);
        let mut cursor = CrossBatchJoin::new(Box::new(left),Box::new(right),Arc::clone(&context));
        let mut sizes = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { sizes.push(page.len); }
        assert_eq!(sizes,[0,0,0,1]);drop(cursor);assert_eq!(context.memory.used_bytes(),0);
        let (left,_,_) = input(vec![],&context);let (right,polls,_) = input(vec![vec![1],vec![2]],&context);
        let mut cursor = CrossBatchJoin::new(Box::new(left),Box::new(right),Arc::clone(&context));
        assert!(cursor.next_batch().await.unwrap().is_none());assert_eq!(polls.load(Ordering::SeqCst),1);
        drop(cursor);assert_eq!(context.memory.used_bytes(),0);
    }

    #[tokio::test]
    async fn later_left_page_failure_precedes_all_output_once_the_right_side_has_a_row() {
        let context = context();let (mut left,_,left_closed) = input(vec![vec![1]],&context);left.fail_at = Some(1);
        let (right,polls,right_closed) = input(vec![vec![], vec![], vec![1], vec![2]],&context);
        let mut cursor = CrossBatchJoin::new(Box::new(left),Box::new(right),Arc::clone(&context));
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"test/input");assert_eq!(polls.load(Ordering::SeqCst),3);
        assert!(left_closed.load(Ordering::SeqCst));assert!(right_closed.load(Ordering::SeqCst));assert_eq!(context.memory.used_bytes(),0);
    }

    #[tokio::test]
    async fn a_failure_of_one_side_counts_only_where_the_other_has_a_row() {
        for left_fails in [true, false] {
            let context = context();
            let (mut left, _, _) = input(vec![vec![]], &context);
            let (mut right, _, _) = input(vec![vec![]], &context);
            if left_fails { left.fail_at = Some(1); } else { right.fail_at = Some(0); }
            let mut cursor = CrossBatchJoin::new(Box::new(left), Box::new(right), Arc::clone(&context));
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(cursor); assert_eq!(context.memory.used_bytes(), 0);
        }
        let context = context();
        let (left, polls, _) = input(vec![vec![], vec![7], vec![]], &context);
        let (mut right, _, _) = input(vec![], &context);
        right.fail_at = Some(0);
        let mut cursor = CrossBatchJoin::new(Box::new(left), Box::new(right), Arc::clone(&context));
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "test/input");
        assert_eq!(polls.load(Ordering::SeqCst), 4);
        drop(cursor);
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn canceled_cross_cursor_releases_retained_inputs_but_returned_page_keeps_its_charge() {
        let context = context();let (left,_,_) = input(vec![vec![1],vec![2]],&context);let (right,_,_) = input(vec![vec![3]],&context);
        let mut cursor = CrossBatchJoin::new(Box::new(left),Box::new(right),Arc::clone(&context));
        let page = cursor.next_batch().await.unwrap().unwrap();context.cancelled.store(true, Ordering::Release);
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");drop(cursor);assert!(context.memory.used_bytes() > 0);
        assert_eq!(values(page),vec![vec![Value::I64(1),Value::I64(3)]]);assert_eq!(context.memory.used_bytes(),0);
    }
}
