//! No writer copies a slot as it lies: a value that became null, or that lies beside the rows of a page, is in none of its bytes.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray, cast::AsArray, types::Float64Type};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{Column, ColumnBatch, FundedBatch};
use rtdb_format::{batch::funded_put_batch, batch_ipc::{FragmentBytes, encode_batch}, ipc::{self, RecordSpans}};
use rtdb_value::{id::Iid, time::{EventHeader, EventOp, Interval}, timestamp::Timestamp};

/// What `a + b` leaves under the null of a row whose `a` is this number and whose `b` is null.
const SECRET: f64 = 731_904.265_625;
const TEXT: &[u8] = b"text-of-the-erased-row";

fn holds_secret(bytes: &[u8]) -> bool {
    bytes.windows(8).any(|window| window == SECRET.to_le_bytes()) || bytes.windows(TEXT.len()).any(|window| window == TEXT)
}

fn sums() -> Float64Array { Float64Array::new(vec![SECRET, 3.0].into(), Some(NullBuffer::from(vec![false, true]))) }

/// Two rows. The first is null in each column, and each column still has the value that the null hides.
fn page() -> RecordBatch {
    let end = TEXT.len() as i32;
    let texts = StringArray::new(OffsetBuffer::new(vec![0, end, end + 1].into()), Buffer::from([TEXT, b"b"].concat()),
        Some(NullBuffer::from(vec![false, true])));
    let parent = StructArray::new(vec![Field::new("value", DataType::Float64, true)].into(),
        vec![Arc::new(Float64Array::from(vec![SECRET, 4.0]))], Some(NullBuffer::from(vec![false, true])));
    RecordBatch::try_from_iter([("sum", Arc::new(sums()) as ArrayRef), ("text", Arc::new(texts)), ("parent", Arc::new(parent))]).unwrap()
}

#[test]
fn no_file_stream_or_record_holds_what_a_null_hides() {
    let memory = MemoryBudget::new(1 << 20);
    let page = page();
    let schema = page.schema();
    let file = ipc::write_file(&schema, std::slice::from_ref(&page)).unwrap();
    assert!(!holds_secret(&file));
    assert!(!holds_secret(&ipc::write_stream(&schema, std::slice::from_ref(&page)).unwrap()));
    assert!(!holds_secret(&ipc::write_arrow_stream(&schema, std::slice::from_ref(&page), IpcWriteOptions::default()).unwrap()));
    for spans in [RecordSpans::exact(&page, 64, &memory).unwrap(), RecordSpans::concat(&[&page, &page], 64, &memory).unwrap()] {
        let mut body = Vec::new();
        spans.unwrap().write_body(&mut body).unwrap();
        assert!(!holds_secret(&body) && !body.is_empty());
    }
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_frame_of_the_log_holds_no_hidden_value() {
    let memory = MemoryBudget::new(1 << 20);
    let page = page();
    let columns = page.schema().fields().iter().zip(page.columns()).map(|(field, array)| Column::Arrow {
        array: Arc::clone(array), field: Arc::clone(field), logical: None,
    }).collect();
    let batch = ColumnBatch::settled(columns, page.num_rows(), memory.reserve(1024).unwrap()).unwrap();
    let mut frame = FragmentBytes::new(&memory);
    encode_batch(&batch, &memory, &mut frame).unwrap();
    assert!(!holds_secret(frame.as_slice()));
}

/// The order of events in which an erased value stayed: the rows of a statement are put as they came, gathered for a
/// flush and written to a file that no erase of the source reaches.
#[test]
fn a_put_that_shares_its_documents_leaves_no_hidden_value_in_the_flushed_file() {
    let memory = MemoryBudget::new(1 << 20);
    let documents = StructArray::from(vec![
        (Arc::new(Field::new("_id", DataType::Int64, false)), Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        (Arc::new(Field::new("c", DataType::Float64, true)), Arc::new(sums())),
    ]);
    let header = |id: u8| EventHeader { position: None, commit_position: 0, iid: Iid([id; 16]), system_from: Timestamp(1),
        valid_time: Interval::new(Timestamp(1), Timestamp::MAX).unwrap(), op: EventOp::Put };
    let put = funded_put_batch(Arc::new(documents), &[header(1), header(2)], &memory).unwrap();
    let operations = put.as_record_batch().column_by_name("op").unwrap().as_union();
    let stored = operations.child(2).as_struct().column_by_name("c").unwrap().as_primitive::<Float64Type>();
    assert!(stored.is_null(0) && stored.values()[0].to_bits() == 0 && stored.value(1) == 3.0);

    let flushed = FundedBatch::interleave_distinct_rows(&[&put], &[(0, 1), (0, 0)], &memory).unwrap();
    let page = flushed.as_record_batch();
    let file = ipc::write_file(page.schema_ref(), std::slice::from_ref(page)).unwrap();
    assert!(!holds_secret(&file));
}

#[test]
fn pages_with_equal_rows_have_equal_bytes() {
    let hidden = page();
    let rows = RecordBatch::try_new(hidden.schema(), vec![
        Arc::new(Float64Array::from(vec![None, Some(3.0)])), Arc::new(StringArray::from(vec![None, Some("b")])),
        Arc::new(StructArray::new(vec![Field::new("value", DataType::Float64, true)].into(),
            vec![Arc::new(Float64Array::from(vec![None, Some(4.0)]))], Some(NullBuffer::from(vec![false, true])))),
    ]).unwrap();
    let write = |page: &RecordBatch| ipc::write_file(&hidden.schema(), std::slice::from_ref(page)).unwrap();
    assert_eq!(write(&hidden), write(&rows));
}
