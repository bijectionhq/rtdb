//! No writer copies a slot as it lies: a value that became null, or that lies beside the rows of a page, is in none of its bytes.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, LargeStringArray, ListArray, RecordBatch, StringArray, StructArray,
    cast::AsArray, types::Float64Type,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use rtdb_arrow_ipc::{CompressionType, writer::{FileWriter, IpcWriteOptions}};
use arrow_schema::{DataType, Field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{Column, ColumnBatch, FundedBatch, page_holds_only_rows};
use rtdb_format::{batch::funded_put_batch, batch_ipc::encode_batch, ipc::ArrowFile};
use rtdb_ipc::fragment::FragmentBytes;
use rtdb_ipc::RecordSpans;
use rtdb_storage_encoding::{id::Iid, time::{EventHeader, EventOp}};
use rtdb_value::{time::Interval, timestamp::Timestamp};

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
    let file = rtdb_ipc::write_file(&schema, std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert!(!holds_secret(&file));
    assert!(!holds_secret(&rtdb_ipc::write_stream(&schema, std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()));
    assert!(!holds_secret(&rtdb_ipc::write_arrow_stream(&schema, std::slice::from_ref(&page), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()));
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
    let file = rtdb_ipc::write_file(page.schema_ref(), std::slice::from_ref(page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
    let write = |page: &RecordBatch| rtdb_ipc::write_file(&hidden.schema(), std::slice::from_ref(page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(write(&hidden), write(&rows));
}

/// Five rows of each column whose buffers can reach past the rows of a slice, at the top, in a struct and in a list.
fn long_page() -> RecordBatch {
    let texts = || StringArray::from(vec![Some("in front"), Some("b"), None, Some("dd"), Some("behind")]);
    let item = Arc::new(Field::new_list_field(DataType::Utf8, true));
    let lists = |values: ArrayRef| ListArray::new(Arc::clone(&item), OffsetBuffer::new(vec![0, 1, 1, 3, 4, 5].into()), values, None);
    let nested = StructArray::from(vec![
        (Arc::new(Field::new("text", DataType::Utf8, true)), Arc::new(texts()) as ArrayRef),
        (Arc::new(Field::new("list", DataType::List(Arc::clone(&item)), true)), Arc::new(lists(Arc::new(texts())))),
    ]);
    RecordBatch::try_from_iter_with_nullable([
        ("text", Arc::new(texts()) as ArrayRef, true),
        ("large", Arc::new(LargeStringArray::from(vec!["in front", "b", "", "dd", "behind"])), true),
        ("bytes", Arc::new(BinaryArray::from_vec(vec![b"in front", b"b", b"", b"dd", b"behind"])), true),
        ("list", Arc::new(lists(Arc::new(texts()))), true),
        ("nested", Arc::new(nested), true),
    ]).unwrap()
}

/// The judgement on reading takes a decoded page for no slice. Whatever part of a column is written, by this crate or by
/// Arrow's own writer, packed or not, read whole or by column, the page that comes back is judged clear.
#[test]
fn a_page_decoded_from_a_slice_is_no_slice() {
    let long = long_page();
    for (start, rows) in [(0, 5), (1, 3), (2, 1), (4, 1), (0, 0), (3, 0), (5, 0)] {
        let page = long.slice(start, rows);
        if rows == 3 { assert!(!page_holds_only_rows(&page).unwrap(), "a slice keeps the texts beside its rows"); }
        let mut files = vec![rtdb_ipc::write_file(&page.schema(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()];
        for packed in [None, Some(CompressionType::LZ4_FRAME), Some(CompressionType::ZSTD)] {
            let options = IpcWriteOptions::default().try_with_compression(packed).unwrap();
            let mut writer = FileWriter::try_new_with_options(Vec::new(), &page.schema(), options).unwrap();
            writer.write(&page).unwrap();
            writer.finish().unwrap();
            files.push(writer.into_inner().unwrap());
        }
        for (writer, file) in files.into_iter().enumerate() {
            for columns in [None, Some(vec![0]), Some(vec![3]), Some(vec![4])] {
                let mut reader = ArrowFile::open(file.clone().into(), columns.clone()).unwrap();
                let read = reader.read_page(0).unwrap();
                assert_eq!(read, columns.as_ref().map_or_else(|| page.clone(), |columns| page.project(columns).unwrap()));
                assert!(page_holds_only_rows(&read).unwrap(), "writer {writer}, rows {start} to {}, columns {columns:?}", start + rows);
            }
        }
    }
}
