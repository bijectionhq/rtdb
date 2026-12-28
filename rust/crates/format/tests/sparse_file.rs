use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field, Schema};
use rtdb_format::ipc::{ArrowFile, PageDecoder, SparseFile};
use rtdb_ipc::{inspect_file_reserved, write_file};

#[test]
fn sparse_reads_use_the_newest_covering_range_and_retain_only_the_requested_suffix() {
    let mut file = SparseFile::new(8);
    file.add(2, Arc::new(vec![10u8, 11, 12, 13]));
    file.add(3, Arc::new(vec![20u8, 21]));
    file.retain_from(usize::MAX);
    let mut byte = [0];
    for (at, expected) in [(2, 10), (3, 20), (4, 21), (5, 13)] {
        file.seek(SeekFrom::Start(at)).unwrap();
        file.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [expected]);
    }
    file.retain_from(1);
    file.seek(SeekFrom::End(-6)).unwrap();
    assert!(file.read(&mut byte).is_err());
    assert_eq!(file.seek(SeekFrom::Current(1)).unwrap(), 3);
    file.read_exact(&mut byte).unwrap();
    assert_eq!(byte, [20]);
    file.retain_from(0);
    assert!(file.read(&mut byte).is_err());
}

#[test]
fn a_refused_relative_seek_preserves_the_sparse_cursor() {
    let mut file = SparseFile::new(u64::MAX);
    assert_eq!(file.seek(SeekFrom::Current(-1)).unwrap_err().kind(), ErrorKind::InvalidInput);
    assert_eq!(file.stream_position().unwrap(), 0);
    assert_eq!(file.seek(SeekFrom::End(0)).unwrap(), u64::MAX);
    assert_eq!(file.seek(SeekFrom::Current(1)).unwrap_err().kind(), ErrorKind::InvalidInput);
    assert_eq!(file.stream_position().unwrap(), u64::MAX);
    assert_eq!(file.seek(SeekFrom::Current(i64::MIN)).unwrap(), i64::MAX as u64);
}

#[test]
fn a_file_opened_from_its_footer_reads_a_page_from_that_page_s_bytes_alone() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let pages = (0..3i64).map(|page| RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from_iter_values(page * 10..page * 10 + 10)) as ArrayRef]).unwrap()).collect::<Vec<_>>();
    let bytes: Arc<Vec<u8>> = Arc::new(write_file(&schema, &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
    let layout = inspect_file_reserved(&mut std::io::Cursor::new(bytes.as_slice()), |bytes| rtdb_budget::memory::MemoryBudget::new(1 << 30).reserve(bytes)).unwrap();
    let length = bytes.len() as u64;
    let footer = length - layout.footer_encoded_bytes as u64;
    let file = SparseFile::new(length);
    file.add(footer, Arc::new(bytes[footer as usize..].to_vec()));
    let mut reader = ArrowFile::from_inspected_reader(file.clone(), None, layout).unwrap();
    let range = reader.page_range(1).unwrap();
    file.retain_from(0);
    file.add(range.start, Arc::new(bytes[range.start as usize..range.end as usize].to_vec()));
    assert_eq!(reader.read_page(1).unwrap(), pages[1]);
    assert!(reader.read_page(0).is_err(), "a page whose bytes were not fetched cannot be read");
}

#[test]
fn a_page_decoder_retains_the_encoded_body_for_compatible_columns() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let page = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![11, 22, 33]))]).unwrap();
    let bytes = write_file(&schema, std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let tail = bytes.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
    let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let range = decoder.page_range(0).unwrap();
    let encoded = Buffer::from(bytes[range.start as usize..range.end as usize].to_vec());
    let address = encoded.as_ptr() as usize;
    let end = address + encoded.len();
    assert!(decoder.page_bound(0, &encoded).is_ok());
    let actual = decoder.decode_page(0, encoded).unwrap();

    assert_eq!(actual, page);
    let data = actual.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert!((address..end).contains(&(data.values().as_ptr() as usize)));
}
