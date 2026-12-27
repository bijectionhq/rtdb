#![allow(unsafe_code)]

use std::borrow::Cow;
use std::io::{Cursor, Read};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedAllocation, FundedBatch, ipc::schema_translation_bound};

use super::{
    *,
    admission::{StreamFrame, stream_message, visit_stream_frames},
    decoded_schema::normalize_stream_slices,
    read::{ProjectionAttempt, ProjectionFallback, block_message, revalidate_normalized_message},
};

#[test]
fn the_deepest_schema_that_is_written_is_the_deepest_that_is_read() {
    let nested = |depth: usize| {
        let leaf = arrow_schema::Field::new("leaf", DataType::Int64, true);
        Schema::new(vec![(0..depth).fold(leaf, |field, _| arrow_schema::Field::new_list("item", field, true))])
    };
    let deepest = nested(rtdb_columnar::ipc::DEEPEST_TYPE);
    let bytes = write_file_pages(&deepest, [&RecordBatch::new_empty(Arc::new(deepest.clone()))], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let tail = bytes.len() - 10;
    let length = i32::from_le_bytes(bytes[tail..tail + 4].try_into().unwrap()) as usize;
    assert!(rtdb_arrow_ipc::root_as_footer(&bytes[tail - length..tail]).is_ok());

    let deeper = nested(rtdb_columnar::ipc::DEEPEST_TYPE + 1);
    let mut encoder = flatbuffers::FlatBufferBuilder::new();
    let schema = rtdb_arrow_ipc::convert::schema_to_fb_offset(&mut encoder, &deeper);
    let mut message = rtdb_arrow_ipc::MessageBuilder::new(&mut encoder);
    message.add_header_type(rtdb_arrow_ipc::MessageHeader::Schema);
    message.add_header(schema.as_union_value());
    let message = message.finish();
    encoder.finish(message, None);
    assert!(rtdb_arrow_ipc::root_as_message(encoder.finished_data()).is_err(), "a reader refuses one level more");
    assert_eq!(schema_translation_bound(&deeper).unwrap_err().code.name, "rtdb.format/invalid-arrow");
}

#[test]
fn standard_ipc_writes_empty_run_slices() {
    use arrow_array::{Array, Int16Array, Int64Array, ListArray, ListViewArray, RunArray, cast::AsArray, types::Int16Type};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Field;

    let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![2, 4]), &Int64Array::from(vec![4, 8])).unwrap();
    let item = Arc::new(Field::new_list_field(runs.data_type().clone(), true));
    let view = ListViewArray::new(
        Arc::clone(&item), vec![0, 2].into(), vec![2, 2].into(), Arc::new(runs.clone()), None,
    );
    let empty = RecordBatch::try_from_iter([
        ("runs", Arc::new(runs.slice(2, 0)) as ArrayRef),
        ("view", Arc::new(view.slice(1, 0)) as ArrayRef),
    ]).unwrap();
    let bytes = write_arrow_stream(empty.schema_ref(), std::slice::from_ref(&empty), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let page = ArrowStream::from_reader(bytes.as_slice(), None).unwrap().next().unwrap().unwrap();
    assert_eq!(page, empty);
    assert!(page.column(0).as_run::<Int16Type>().run_ends().values().is_empty());
    assert!(page.column(1).as_list_view::<i32>().values().as_run::<Int16Type>().run_ends().values().is_empty());

    let nonempty = RecordBatch::try_from_iter([("runs", Arc::new(runs.slice(1, 2)) as ArrayRef)]).unwrap();
    assert!(matches!(normalize_stream_slices(&nonempty, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().0, Cow::Borrowed(_)));

    let lists = ListArray::new(item, OffsetBuffer::new(vec![0, 2, 2, 4].into()), Arc::new(runs), None);
    let nested = RecordBatch::try_from_iter([("list", Arc::new(lists.slice(1, 1)) as ArrayRef)]).unwrap();
    let bytes = write_arrow_stream(nested.schema_ref(), std::slice::from_ref(&nested), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let page = ArrowStream::from_reader(bytes.as_slice(), None).unwrap().next().unwrap().unwrap();
    assert_eq!(page, nested);
    assert!(page.column(0).as_list::<i32>().values().as_run::<Int16Type>().run_ends().values().is_empty());
}

#[test]
fn arrow_stream_retries_interrupted_message_prefix_reads() {
    use arrow_array::Int64Array;
    use std::io::{self, ErrorKind};

    struct InterruptingReader<R> { inner: R, interrupt: bool }
    impl<R: Read> Read for InterruptingReader<R> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            self.interrupt = !self.interrupt;
            if self.interrupt { Err(ErrorKind::Interrupted.into()) } else { self.inner.read(bytes) }
        }
    }

    let page = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![Some(7), None])) as ArrayRef)]).unwrap();
    let bytes = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let end = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
    let without_end = bytes.strip_suffix(&end).unwrap();
    for input in [bytes.as_slice(), without_end] {
        let reader = InterruptingReader { inner: input, interrupt: false };
        let mut stream = ArrowStream::from_reader(reader, None).unwrap();
        assert_eq!(stream.next().unwrap().unwrap(), page);
        assert!(stream.next().is_none());
    }
}

/// A stream may state any length. What it doesn't have is refused, and no memory is taken for it.
#[test]
fn an_arrow_stream_with_a_false_length_is_refused_before_its_memory_is_taken() {
    use arrow_array::Int64Array;

    struct Short<'a> { bytes: &'a [u8], asked: &'a std::cell::Cell<usize> }
    impl Read for Short<'_> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            self.asked.set(self.asked.get().max(out.len()));
            self.bytes.read(out)
        }
    }

    let page = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from_iter_values(0..40_001)) as ArrayRef)]).unwrap();
    let bytes = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut whole = ArrowStream::from_reader(bytes.as_slice(), None).unwrap();
    assert_eq!(whole.next().unwrap().unwrap(), page, "a body in several parts");
    assert!(whole.next().is_none());

    let asked = std::cell::Cell::new(0);
    let stated = [&[255; 4][..], &i32::MAX.to_le_bytes(), &[0; 100]].concat();
    assert!(ArrowStream::from_reader(Short { bytes: &stated, asked: &asked }, None).is_err());
    assert_eq!(asked.get(), 64 * 1024);

    let schema = bytes.len() - {
        let mut rest = bytes.as_slice();
        ArrowStream::from_reader(&mut rest, None).unwrap();
        rest.len()
    };
    // The body is cut in the message: its buffers pass the end of the body that it states.
    let (header, metadata_end) = {
        let length = i32::from_le_bytes(bytes[schema + 4..schema + 8].try_into().unwrap()) as usize;
        (schema + 8..schema + 8 + length, schema + 8 + length)
    };
    let mut cut = bytes[..metadata_end + 64].to_vec();
    let body = (rtdb_arrow_ipc::root_as_message(&bytes[header.clone()]).unwrap().bodyLength()).to_le_bytes();
    let place = cut[header.clone()].windows(8).position(|window| window == body).unwrap() + header.start;
    cut[place..place + 8].copy_from_slice(&64i64.to_le_bytes());
    let retained = ArrowStream::from_bytes(Bytes::from(cut.clone()), None).unwrap().next().unwrap();
    let copied = ArrowStream::from_reader(cut.as_slice(), None).unwrap().next().unwrap();
    assert!(retained.is_err() && copied.is_err());
}

#[test]
fn a_decoded_length_that_zstd_cannot_give_is_refused_before_its_memory_is_taken() {
    use arrow_array::Int64Array;

    let page = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![7; 100_000])) as ArrayRef)]).unwrap();
    let options = IpcWriteOptions::default().try_with_compression(Some(rtdb_arrow_ipc::CompressionType::ZSTD)).unwrap();
    let bytes = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert!(bytes.len() < 100_000, "the values are compressed");
    assert_eq!(ArrowStream::from_reader(bytes.as_slice(), None).unwrap().next().unwrap().unwrap(), page);

    let mut large = bytes.clone();
    let place = large.windows(8).position(|window| window == 800_000i64.to_le_bytes()).unwrap();
    // An allocation of this size would end the process.
    large[place..place + 8].copy_from_slice(&(1i64 << 60).to_le_bytes());
    let error = ArrowStream::from_reader(large.as_slice(), None).unwrap().next().unwrap().unwrap_err();
    assert!(error.to_string().contains("more bytes than it can hold"), "{error}");
}

#[test]
fn native_stream_normalization_rebases_sliced_list_runs_without_copying_values() {
    use arrow_array::{Array, Int16Array, Int64Array, ListArray, RunArray, TimestampMicrosecondArray, cast::AsArray, types::Int16Type};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::Field;

    let details = arrow_array::StructArray::new(
        vec![Field::new("code", DataType::Int64, false)].into(),
        vec![Arc::new(Int64Array::from(vec![Some(10), Some(20), None, Some(40)]))],
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![2, 4, 6, 8]), &details).unwrap();
    let lists = ListArray::new(
        Arc::new(Field::new("item", runs.data_type().clone(), true)),
        OffsetBuffer::new(vec![0, 3, 5, 7, 8].into()),
        Arc::new(runs),
        None,
    ).slice(1, 2);
    let times = TimestampMicrosecondArray::from(vec![83, 85]).with_timezone("");
    let batch = RecordBatch::try_from_iter([
        ("run_lists", Arc::new(lists) as ArrayRef),
        ("observed", Arc::new(times) as ArrayRef),
    ]).unwrap();
    let memory = MemoryBudget::new(16 << 20);
    let input = FundedBatch::admit_raw(batch, &memory).unwrap();
    let batch = input.as_record_batch();
    let reference = write_stream(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let reference = OwnedStream::read(&reference, &memory).unwrap();
    let charge = memory.reserve(schema_translation_bound(batch.schema_ref()).unwrap()).unwrap();
    let normalized = normalize_native_stream_batch(&input, charge).unwrap();
    let normalized = normalized.as_record_batch();
    assert_eq!(normalized, reference.pages()[0].as_record_batch());
    let lists = normalized.column(0).as_list::<i32>();
    assert_eq!(lists.value_offsets(), &[0, 2, 4]);
    let runs = lists.values().as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
    assert_eq!(runs.run_ends().values(), &[1, 3, 4]);
    let before = batch.column(0).as_list::<i32>().values().as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
    let before = before.values().as_struct().column(0).as_primitive::<arrow_array::types::Int64Type>().values();
    let after = runs.values().as_struct().column(0).as_primitive::<arrow_array::types::Int64Type>().values();
    assert_eq!(after.as_ptr(), before[1..].as_ptr());
    assert!(runs.values().as_struct().is_null(1));
}


#[test]
fn stream_reader_borrows_aligned_bodies_with_the_same_batch_memory_size() {
    use arrow_array::Int64Array;

    struct AdmittedBytes {
        bytes: Buffer,
        _charge: Arc<MemoryReservation>,
    }
    impl AsRef<[u8]> for AdmittedBytes {
        fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
    }

    let page = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![3, -5, 7])) as ArrayRef)]).unwrap();
    let options = IpcWriteOptions::try_new(64, false, rtdb_arrow_ipc::MetadataVersion::V5).unwrap();
    let stream = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let reference = ArrowStream::from_reader(stream.as_slice(), None).unwrap().next().unwrap().unwrap();
    let memory = MemoryBudget::new(1 << 20);
    for offset in [0, 1] {
        let mut envelope = vec![0; offset];
        envelope.extend_from_slice(&stream);
        let charge = memory.reserve(envelope.len()).unwrap();
        let bytes = Bytes::from_owner(AdmittedBytes { bytes: Buffer::from_slice_ref(&envelope), _charge: charge }).slice(offset..);
        let source = bytes.as_ptr() as usize;
        let length = bytes.len();
        let mut reader = ArrowStream::from_bytes(bytes, None).unwrap();
        let decoded = reader.next().unwrap().unwrap();
        let values = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert_eq!((source..source + length).contains(&(values.as_ptr() as usize)), offset == 0);
        assert_eq!(decoded.get_array_memory_size(), reference.get_array_memory_size());
        assert!(reader.next().is_none());
        drop(reader);
        assert_eq!(memory.used_bytes(), if offset == 0 { length } else { 0 });
        assert_eq!(decoded, reference);
        drop(decoded);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn stream_reader_borrows_bodies_at_the_alignment_their_schema_needs() {
    use arrow_array::{Decimal128Array, Int64Array};

    struct Aligned(Buffer);
    impl AsRef<[u8]> for Aligned {
        fn as_ref(&self) -> &[u8] { self.0.as_slice() }
    }

    let integers = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![3, -5, 7])) as ArrayRef)]).unwrap();
    let decimals = RecordBatch::try_from_iter([("d", Arc::new(Decimal128Array::from(vec![3, -5, 7])
        .with_precision_and_scale(20, 2).unwrap()) as ArrayRef)]).unwrap();
    let options = IpcWriteOptions::try_new(8, false, rtdb_arrow_ipc::MetadataVersion::V5).unwrap();
    for (page, borrowed_shifts) in [(integers, 2), (decimals, 1)] {
        let stream = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), options.clone(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let reference = ArrowStream::from_reader(stream.as_slice(), None).unwrap().next().unwrap().unwrap();
        let borrowed = (0..16).filter(|&shift| {
            let mut envelope = vec![0; shift];
            envelope.extend_from_slice(&stream);
            let bytes = Bytes::from_owner(Aligned(Buffer::from_slice_ref(&envelope))).slice(shift..);
            let source = bytes.as_ptr_range();
            let decoded = ArrowStream::from_bytes(bytes, None).unwrap().next().unwrap().unwrap();
            assert_eq!(decoded, reference);
            let borrowed = source.contains(&decoded.column(0).to_data().buffers()[0].as_ptr());
            if borrowed { assert_eq!(decoded.get_array_memory_size(), reference.get_array_memory_size()); }
            borrowed
        }).count();
        assert_eq!(borrowed, borrowed_shifts, "{}", page.schema().field(0).data_type());
    }
}

#[test]
fn ordered_index_uncompressed_reader_borrows_retained_ipc_body() {
    use arrow_array::Int64Array;
    use rtdb_arrow_ipc::writer::FileWriter;
    let batch = RecordBatch::try_from_iter([("key", Arc::new(Int64Array::from(vec![3, -5, 7])) as ArrayRef)]).unwrap();
    let mut writer = FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    for _ in 0..8 { writer.write(&batch).unwrap(); }
    let bytes = Buffer::from(writer.into_inner().unwrap());
    let mut cursor = Cursor::new(bytes.as_slice());
    let layout = inspect_file(&mut cursor).unwrap();
    let mut reader = ArrowFile::from_inspected_buffer(bytes.clone(), None, layout).unwrap();
    let decoded = reader.read_page(0).unwrap();
    let source = bytes.as_ptr() as usize;
    let output = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr() as usize;
    assert!((source..source + bytes.len()).contains(&output));
    assert!(decoded.get_array_memory_size() < bytes.len());
    drop((reader, bytes));
    assert_eq!(decoded, batch);
}

#[test]
fn ipc_file_preserves_row_count_with_no_projected_columns() {
    use arrow_array::{Int64Array, RecordBatchOptions};
    use rtdb_arrow_ipc::writer::FileWriter;

    let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![11, 22, 33])) as ArrayRef)]).unwrap();
    let empty = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![],
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows()))).unwrap();

    for (source, projection) in [(&batch, Some(vec![])), (&empty, None)] {
        let mut writer = FileWriter::try_new(Vec::new(), source.schema_ref()).unwrap();
        writer.write(source).unwrap();
        let mut file = ArrowFile::open(writer.into_inner().unwrap().into(), projection).unwrap();
        let page = file.read_page(0).unwrap();

        assert_eq!(page.num_columns(), 0);
        assert_eq!(page.num_rows(), source.num_rows());
    }
}

#[test]
fn ipc_readers_preserve_repeated_projected_columns() {
    use arrow_array::{Int64Array, StringArray};
    use rtdb_arrow_ipc::writer::FileWriter;

    let source = RecordBatch::try_from_iter([
        ("key", Arc::new(Int64Array::from(vec![11, 22, 33])) as ArrayRef),
        ("value", Arc::new(StringArray::from(vec![Some("first"), None, Some("last")])) as ArrayRef),
        ("omitted", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
    ]).unwrap();
    let projection = vec![1, 0, 1];
    let expected = source.project(&projection).unwrap();
    let assert_page = |page: RecordBatch| {
        assert_eq!(page, expected);
        assert!(Arc::ptr_eq(page.column(0), page.column(2)));
    };

    let pages = std::slice::from_ref(&source);
    let stream = write_arrow_stream(source.schema_ref(), pages, IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut reader = ArrowStream::from_bytes(Bytes::from(stream), Some(projection.clone())).unwrap();
    assert_eq!(reader.schema(), expected.schema());
    assert_page(reader.next().unwrap().unwrap());
    assert!(reader.next().is_none());

    let mut writer = FileWriter::try_new(Vec::new(), source.schema_ref()).unwrap();
    writer.write(&source).unwrap();
    let native_file = writer.into_inner().unwrap();
    let java_file = write_file(source.schema_ref(), pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    for bytes in [native_file, java_file] {
        let bytes: Arc<[u8]> = bytes.into();
        let unique = ArrowFile::open(Arc::clone(&bytes), Some(vec![1, 0])).unwrap();
        let mut reader = ArrowFile::open(Arc::clone(&bytes), Some(projection.clone())).unwrap();
        let extra = projection.len() * size_of::<ArrayRef>();
        let range = reader.page_range(0).unwrap();
        let page = &bytes[range.start as usize..range.end as usize];
        assert_eq!(reader.page_allocation_bound(0).unwrap(), unique.page_allocation_bound(0).unwrap() + extra);
        assert_eq!(reader.pages.page_bound(0, page).unwrap(), unique.pages.page_bound(0, page).unwrap() + extra);
        assert_eq!(reader.schema(), expected.schema());
        assert_page(reader.read_page(0).unwrap());
    }
}

#[test]
fn corrupt_persisted_pages_fail_full_decode_validation() {
    use arrow_array::StringArray;
    use rtdb_arrow_ipc::writer::FileWriter;

    let batch = RecordBatch::try_from_iter([("_iid", Arc::new(StringArray::from(vec!["ab", "cd"])) as ArrayRef)]).unwrap();
    let mut writer = FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.write(&batch).unwrap();
    let mut bytes = writer.into_inner().unwrap();
    let offsets: Vec<u8> = [0i32, 2, 4].iter().flat_map(|offset| offset.to_le_bytes()).collect();
    let at = bytes.windows(offsets.len()).position(|window| window == offsets.as_slice()).unwrap();
    // The last offset now points past the two-row values buffer; only full validation notices.
    bytes[at + 8..at + 12].copy_from_slice(&4096i32.to_le_bytes());
    let bytes = Buffer::from(bytes);
    let layout = inspect_file(&mut Cursor::new(bytes.as_slice())).unwrap();
    let file = ArrowFile::from_inspected_buffer(bytes.clone(), None, layout).unwrap();
    let range = file.pages.page_range(0).unwrap();
    let wire = bytes.slice_with_length(range.start as usize, (range.end - range.start) as usize);

    assert!(file.pages.decode_page(0, wire.clone()).is_err());
    assert!(file.pages.decode_iid_page(0, wire.clone()).is_err(), "a corrupt projected page must not be retried in full");
    assert!(file.pages.decode_event_page(0, wire, &[]).is_err());
}

#[test]
fn projected_page_declines_dictionaries_and_mismatched_schemas_before_decode() {
    use arrow_array::{builder::StringDictionaryBuilder, types::Int8Type};
    use rtdb_arrow_ipc::writer::FileWriter;

    let mut values = StringDictionaryBuilder::<Int8Type>::new();
    values.append("selected").unwrap();
    let batch = RecordBatch::try_from_iter([("_iid", Arc::new(values.finish()) as ArrayRef)]).unwrap();
    let mut writer = FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Buffer::from(writer.into_inner().unwrap());
    let layout = inspect_file(&mut Cursor::new(bytes.as_slice())).unwrap();
    let mut file = ArrowFile::from_inspected_buffer(bytes.clone(), None, layout).unwrap();
    let range = file.pages.page_range(0).unwrap();
    let wire = bytes.slice_with_length(range.start as usize, (range.end - range.start) as usize);
    let memory = MemoryBudget::new(1 << 20);

    // The projected decoder has no dictionaries, so a selected dictionary column is declined before decode.
    let attempt = file.pages.decode_projected_buffer_reserved(0, &wire, PageProjection::Iid, |size| memory.reserve(size)).unwrap();
    assert!(matches!(attempt, ProjectionAttempt::Fallback(ProjectionFallback::PlanDeclined)));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(file.read_page(0).unwrap(), batch);

    // Use a mismatched selected schema to make the planner decline before decode.
    file.pages.decoded_schema = Arc::new(Schema::empty());
    let attempt = file.pages.decode_projected_buffer_reserved(0, &wire, PageProjection::PutColumns(&[]), |size| memory.reserve(size)).unwrap();
    assert!(matches!(attempt, ProjectionAttempt::Fallback(ProjectionFallback::PlanDeclined)));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn seekable_event_projection_funds_only_selected_decode_and_wire_with_unknown_null_counts() {
    use crate::event::{StoredEvent, StoredOperation};
    use crate::batch::{EventBatch, build_event_batch};
    use rtdb_value::{id::Iid, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value};

    let event = StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: Iid([4; 16]),
        system_from: Timestamp(7), commit_position: 0, valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("selected".into(), Value::I64(42)),
            ("ignored".into(), Value::Utf8("x".repeat(256 << 10))),
        ])),
    };
    let StoredOperation::Put(document) = &event.operation else { unreachable!() };
    let types = document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
    let batch = build_event_batch(std::slice::from_ref(&event), Some(types), None).unwrap();
    let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.write(&batch).unwrap();
    let mut bytes = writer.into_inner().unwrap();
    let tail = bytes.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
    let pages = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let range = pages.page_range(0).unwrap();
    let block = &bytes[range.start as usize..range.end as usize];
    let (header, _) = block_message(pages.block(0).unwrap(), block).unwrap();
    let message = rtdb_arrow_ipc::root_as_message(&block[header]).unwrap();
    let offsets: Vec<_> = message.header_as_record_batch().unwrap().nodes().unwrap().iter()
        .map(|node| node.0.as_ptr() as usize - bytes.as_ptr() as usize + 8).collect();
    for offset in offsets { bytes[offset..offset + 8].copy_from_slice(&(-1_i64).to_le_bytes()); }
    let mut reader = ArrowFile::from_reader(Cursor::new(bytes), None).unwrap();
    let memory = MemoryBudget::new(512 << 10);
    assert!(reader.encoded_page_size(0).unwrap() + reader.page_allocation_bound(0).unwrap() > memory.limit_bytes(), "the whole page does not fit");
    let (page, charge) = reader.read_event_page_reserved(0, &["selected".into()], &memory).unwrap();
    assert!(memory.used_bytes() >= reader.encoded_page_size(0).unwrap() + charge.bytes());
    let page = EventBatch::new(page).unwrap();
    let actual = page.read_event(0).unwrap();
    assert_eq!(actual.header(), event.header());
    let StoredOperation::Put(fields) = actual.operation else { panic!("Expected the put leg") };
    assert_eq!(fields.get("selected"), Some(&Value::I64(42)));
    assert!(!fields.contains_key("ignored"));
    drop((page, charge));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn legacy_file_range_keeps_funded_backing_after_null_count_normalization() {
    use arrow_array::Int64Array;
    use rtdb_arrow_ipc::{MetadataVersion, writer::FileWriter};

    struct FundedFile {
        bytes: Buffer,
        _charge: Arc<MemoryReservation>,
    }
    impl AsRef<[u8]> for FundedFile {
        fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
    }

    let expected = RecordBatch::try_from_iter([
        ("n", Arc::new(Int64Array::from(vec![Some(3), None, Some(7)])) as ArrayRef),
    ]).unwrap();
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), expected.schema_ref(), options).unwrap();
    writer.write(&expected).unwrap();
    let mut file = writer.into_inner().unwrap();
    let tail = file.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(file[tail..].try_into().unwrap()).unwrap();
    let pages = PageDecoder::from_footer(&file[footer..tail], footer as u64, None).unwrap();
    let range = pages.page_range(0).unwrap();
    let block = &file[range.start as usize..range.end as usize];
    let (header, body_start) = block_message(pages.block(0).unwrap(), block).unwrap();
    let message = rtdb_arrow_ipc::root_as_message(&block[header]).unwrap();
    let nodes = message.header_as_record_batch().unwrap().nodes().unwrap();
    let null_count = nodes.get(0).0.as_ptr() as usize - file.as_ptr() as usize + 8;
    file[null_count..null_count + 8].copy_from_slice(&(-1_i64).to_le_bytes());
    let memory = MemoryBudget::new(1 << 20);
    for shift in [0, 1] {
        let mut envelope = vec![0; shift];
        envelope.extend_from_slice(&file);
        let charge = memory.reserve(envelope.len()).unwrap();
        let funded = charge.bytes();
        let bytes = Bytes::from_owner(FundedFile {
            bytes: Buffer::from_slice_ref(&envelope),
            _charge: charge,
        }).slice(shift..);
        let body = bytes[range.start as usize + body_start..range.end as usize].as_ptr_range();
        let input = bytes.clone();
        // SAFETY: the cursor and retained slices read the same immutable bytes.
        let mut reader = unsafe {
            ArrowFile::from_reader_with_retained_ranges(Cursor::new(bytes), None, move |range| {
                Some(input.slice(range.start as usize..range.end as usize))
            })
        }.unwrap();
        let decoded = reader.read_page(0).unwrap();
        let values = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert_eq!(body.contains(&values.as_ptr().cast()), shift == 0);
        drop(reader);
        assert_eq!(memory.used_bytes(), if shift == 0 { funded } else { 0 });
        assert_eq!(decoded, expected);
        drop(decoded);
        assert_eq!(memory.used_bytes(), 0);
    }
}

/// One page of `batch` in canonical RTDB layout or arrow-rs's own, with its decoder and block range.
#[cfg(test)]
fn single_page_file(batch: &RecordBatch, canonical_layout: bool) -> (Vec<u8>, PageDecoder, Range<usize>) {
    let bytes = if canonical_layout {
        write_file(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    } else {
        let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
        writer.write(batch).unwrap();
        writer.into_inner().unwrap()
    };
    let tail = bytes.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
    let pages = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let range = pages.page_range(0).unwrap();
    let range = range.start as usize..range.end as usize;
    (bytes, pages, range)
}

/// Overwrites the declared length of field node `node` and of buffer `buffer` in page 0's header.
#[cfg(test)]
fn declare_lengths(bytes: &mut [u8], range: &Range<usize>, pages: &PageDecoder, node: Option<(usize, i64)>, buffer: Option<(usize, i64)>) {
    let (node_at, buffer_at) = {
        let block = &bytes[range.clone()];
        let (header, _) = block_message(pages.block(0).unwrap(), block).unwrap();
        let batch = rtdb_arrow_ipc::root_as_message(&block[header]).unwrap().header_as_record_batch().unwrap();
        let base = bytes.as_ptr() as usize;
        (node.map(|(index, _)| batch.nodes().unwrap().get(index).0.as_ptr() as usize - base),
         buffer.map(|(index, _)| batch.buffers().unwrap().get(index).0.as_ptr() as usize - base + 8))
    };
    for (at, value) in [(node_at, node.map(|(_, value)| value)), (buffer_at, buffer.map(|(_, value)| value))] {
        if let (Some(at), Some(value)) = (at, value) { bytes[at..at + 8].copy_from_slice(&value.to_le_bytes()); }
    }
}

#[test]
fn pages_declaring_short_buffers_or_mismatched_children_fail_to_decode() {
    use arrow_array::{Int32Array, Int64Array, StringArray, StructArray};
    use arrow_schema::Field;

    let structure = StructArray::from(vec![
        (Arc::new(Field::new("x", DataType::Int32, true)), Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef),
        (Arc::new(Field::new("y", DataType::Int32, true)), Arc::new(Int32Array::from(vec![Some(4), None, Some(6)])) as ArrayRef),
    ]);
    let integers = || Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef;
    let cases: [(&str, ArrayRef, Option<(usize, i64)>, Option<(usize, i64)>, &[bool]); 6] = [
        ("short integer values", integers(), None, Some((1, 8)), &[true, false]),
        ("integer values past the body", integers(), None, Some((1, 1 << 20)), &[true, false]),
        ("a validity bitmap shorter than its declared nulls", integers(), None, Some((0, 0)), &[true, false]),
        ("a column longer than its validity bitmap", integers(), Some((0, 64)), None, &[true, false]),
        ("short string offsets", Arc::new(StringArray::from(vec![Some("ab"), None, Some("cd")])), None, Some((1, 4)), &[true, false]),
        ("a struct child longer than its struct", Arc::new(structure), Some((2, 4)), Some((4, 16)), &[true, false]),
    ];
    for (case, column, node, buffer, layouts) in cases {
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        for &canonical_layout in layouts {
            let (mut bytes, pages, range) = single_page_file(&batch, canonical_layout);
            declare_lengths(&mut bytes, &range, &pages, node, buffer);
            let decoded = pages.decode_page(0, Buffer::from(bytes[range.clone()].to_vec()));
            assert!(decoded.is_err(), "{case} (canonical layout: {canonical_layout}) decoded as {decoded:?}");
        }
    }
}

#[test]
fn ipc_file_pages_lend_retained_blocks_at_every_eight_byte_alignment() {
    use arrow_array::Int64Array;
    use rtdb_arrow_ipc::{MetadataVersion, writer::{FileWriter, IpcWriteOptions}};

    struct Aligned(Buffer);
    impl AsRef<[u8]> for Aligned {
        fn as_ref(&self) -> &[u8] { self.0.as_slice() }
    }

    let expected = RecordBatch::try_from_iter([
        ("n", Arc::new(Int64Array::from(vec![Some(3), None, Some(7)])) as ArrayRef),
    ]).unwrap();
    let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), expected.schema_ref(), options).unwrap();
    writer.write(&expected).unwrap();
    let file = writer.into_inner().unwrap();
    let tail = file.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(file[tail..].try_into().unwrap()).unwrap();
    let pages = PageDecoder::from_footer(&file[footer..tail], footer as u64, None).unwrap();
    let range = pages.page_range(0).unwrap();
    for shift in 0..16 {
        let mut envelope = vec![0; shift];
        envelope.extend_from_slice(&file);
        let bytes = Bytes::from_owner(Aligned(Buffer::from_slice_ref(&envelope))).slice(shift..);
        let block = bytes[range.start as usize..range.end as usize].as_ptr_range();
        let input = bytes.clone();
        // SAFETY: the cursor and retained slices read the same immutable bytes.
        let mut reader = unsafe {
            ArrowFile::from_reader_with_retained_ranges(Cursor::new(bytes), None, move |range| {
                Some(input.slice(range.start as usize..range.end as usize))
            })
        }.unwrap();
        let decoded = reader.read_page(0).unwrap();
        let values = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values();
        let lent = block.start.align_offset(8) == 0;
        assert_eq!(block.contains(&values.as_ptr().cast()), lent, "block start {} past a 64-byte boundary", block.start as usize % 64);
        assert_eq!(decoded, expected);
    }
}

/// The allocations that the buffers of `batch` hold beside the lent `block`.
fn allocated_beside(batch: &RecordBatch, block: Range<*const u8>) -> usize {
    let mut held = std::collections::BTreeMap::new();
    let mut pending: Vec<_> = batch.columns().iter().map(|column| column.to_data()).collect();
    while let Some(data) = pending.pop() {
        for buffer in data.buffers().iter().chain(data.nulls().map(|nulls| nulls.buffer())) {
            if buffer.capacity() != 0 && !block.contains(&buffer.data_ptr().as_ptr().cast_const()) {
                held.insert(buffer.data_ptr().as_ptr() as usize, buffer.capacity());
            }
        }
        pending.extend(data.child_data().iter().cloned());
    }
    held.into_values().sum()
}

#[test]
fn the_bound_of_a_page_covers_its_decoding_wherever_its_bytes_lie_and_stays_near_their_size() {
    use arrow_array::{Decimal128Array, Int64Array, StringArray};
    use rtdb_arrow_ipc::{MetadataVersion, writer::FileWriter};

    struct Aligned(Buffer);
    impl AsRef<[u8]> for Aligned {
        fn as_ref(&self) -> &[u8] { self.0.as_slice() }
    }

    let expected = RecordBatch::try_from_iter([
        ("n", Arc::new(Int64Array::from(vec![Some(3), None, Some(7)])) as ArrayRef),
        ("text", Arc::new(StringArray::from(vec!["x".repeat(1 << 20), "y".to_owned(), String::new()])) as ArrayRef),
        ("d", Arc::new(Decimal128Array::from(vec![3, -5, 7])) as ArrayRef),
    ]).unwrap();
    for alignment in [8, 64] {
        let options = IpcWriteOptions::try_new(alignment, false, MetadataVersion::V5).unwrap();
        let mut writer = FileWriter::try_new_with_options(Vec::new(), expected.schema_ref(), options).unwrap();
        writer.write(&expected).unwrap();
        let file = writer.into_inner().unwrap();
        let tail = file.len() - 10;
        let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(file[tail..].try_into().unwrap()).unwrap();
        let pages = PageDecoder::from_footer(&file[footer..tail], footer as u64, None).unwrap();
        let range = pages.page_range(0).unwrap();
        let block = &file[range.start as usize..range.end as usize];
        let bound = pages.page_bound(0, block).unwrap();
        assert!(bound < block.len() + block.len() / 8, "{bound} for {} bytes", block.len());
        assert!(inspect_file(&mut Cursor::new(&file)).unwrap().page_decoding_bounds[0] == bound);
        for shift in 0..64 {
            let mut envelope = vec![0; shift];
            envelope.extend_from_slice(block);
            let lent = Bytes::from_owner(Aligned(Buffer::from_slice_ref(&envelope))).slice(shift..);
            let place = lent.as_ptr_range();
            let decoded = pages.decode_page(0, Buffer::from(lent.clone())).unwrap();
            assert_eq!(decoded, expected);
            assert!(allocated_beside(&decoded, place) <= bound, "lent {shift} bytes past an aligned place");
        }
        let owned = pages.own_page(0, block).unwrap();
        let place = owned.as_ptr_range();
        let decoded = pages.decode_page(0, owned).unwrap();
        assert_eq!(decoded, expected);
        assert!(place.contains(&decoded.column(0).to_data().buffers()[0].as_ptr()), "the copy is not copied again");
        let nothing = std::ptr::null();
        assert!(allocated_beside(&decoded, nothing..nothing) <= bound);
    }
}

#[test]
fn ipc_file_pages_decode_dense_unions_from_unaligned_ranges() {
    use arrow_array::{Int64Array, StringArray, UnionArray};
    use arrow_schema::{Field, UnionFields};

    let fields = UnionFields::try_new([0, 1], [
        Field::new("i64", DataType::Int64, false),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap();
    let union = UnionArray::try_new(fields, vec![0, 1, 0].into(), Some(vec![0, 0, 1].into()), vec![
        Arc::new(Int64Array::from(vec![7, -4])), Arc::new(StringArray::from(vec!["hello"])),
    ]).unwrap();
    let expected = RecordBatch::try_from_iter([("value", Arc::new(union) as ArrayRef)]).unwrap();
    let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), expected.schema_ref()).unwrap();
    writer.write(&expected).unwrap();
    let standard = writer.into_inner().unwrap();
    let classic = write_file(expected.schema_ref(), std::slice::from_ref(&expected), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    for file in [standard, classic] {
        let file = Buffer::from_slice_ref(&file);
        let reader = ArrowFile::from_buffer(file.clone(), None).unwrap();
        let range = reader.pages.page_range(0).unwrap();
        let block = file.slice_with_length(range.start as usize, (range.end - range.start) as usize);
        let aligned = reader.pages.decode_page(0, block.clone()).unwrap();
        assert_eq!(aligned, expected);
        let union = aligned.column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert!(block.as_slice().as_ptr_range().contains(&union.offsets().unwrap().as_ptr().cast()));

        let alignment = std::mem::align_of::<i32>();
        let mut response = Vec::<u8>::with_capacity(block.len() + alignment);
        let start = response.as_ptr().align_offset(alignment) + 1;
        response.resize(start, 0);
        response.extend_from_slice(&block);
        let response = Bytes::from(response).slice(start..);
        let range = Buffer::from(response.clone());
        let (_, body_start) = block_message(reader.pages.block(0).unwrap(), &range).unwrap();
        assert_ne!(range[body_start..].as_ptr().align_offset(alignment), 0);
        assert_eq!(reader.pages.decode_page(0, range).unwrap(), expected);

        let memory = MemoryBudget::new(1 << 20);
        let (projected, charge) = reader.pages.decode_projected_page_reserved(
            0, response, PageProjection::PutColumns(&[]), |bound| memory.reserve(bound),
        ).unwrap().expect("a plain dense union is projected rather than declined");
        assert_eq!(projected, expected);
        drop(projected);
        drop(charge);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn ipc_file_decodes_dense_union_dictionaries_from_unaligned_buffers() {
    use arrow_array::{DictionaryArray, Int8Array, Int64Array, StringArray, UnionArray, cast::AsArray, types::Int8Type};
    use arrow_schema::{Field, UnionFields};

    let fields = UnionFields::try_new([0, 1], [
        Field::new("i64", DataType::Int64, false),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap();
    let values = UnionArray::try_new(fields, vec![0, 1, 0].into(), Some(vec![0, 0, 1].into()), vec![
        Arc::new(Int64Array::from(vec![7, -4])), Arc::new(StringArray::from(vec!["hello"])),
    ]).unwrap();
    let dictionary = DictionaryArray::try_new(Int8Array::from(vec![1, 2, 0, 1]), Arc::new(values)).unwrap();
    let expected = RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap();
    let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), expected.schema_ref()).unwrap();
    writer.write(&expected).unwrap();
    let bytes = writer.into_inner().unwrap();

    let aligned = Buffer::from_slice_ref(&bytes);
    let mut file = ArrowFile::from_buffer(aligned.clone(), None).unwrap();
    let batch = file.read_page(0).unwrap();
    assert_eq!(batch, expected);
    let values = batch.column(0).as_dictionary::<Int8Type>().values().as_union();
    assert!(aligned.as_slice().as_ptr_range().contains(&values.offsets().unwrap().as_ptr().cast()));

    let alignment = std::mem::align_of::<i32>();
    let mut unaligned = Vec::<u8>::with_capacity(bytes.len() + alignment);
    let start = unaligned.as_ptr().align_offset(alignment) + 1;
    unaligned.resize(start, 0);
    unaligned.extend_from_slice(&bytes);
    let unaligned = Buffer::from(Bytes::from(unaligned).slice(start..));
    let mut file = ArrowFile::from_buffer(unaligned, None).unwrap();
    assert_eq!(file.read_page(0).unwrap(), expected);
}

#[test]
fn owned_ipc_decodes_dense_unions_from_an_unaligned_envelope() {
    use arrow_array::{Int64Array, StringArray, UnionArray};
    use arrow_schema::{DataType, Field, UnionFields};

    let fields = UnionFields::try_new([0, 1], [
        Field::new("i64", DataType::Int64, false),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap();
    let union = UnionArray::try_new(fields, vec![0, 1, 0].into(), Some(vec![0, 0, 1].into()), vec![
        Arc::new(Int64Array::from(vec![7, -4])), Arc::new(StringArray::from(vec!["hello"])),
    ]).unwrap();
    let page = RecordBatch::try_from_iter([("value", Arc::new(union) as ArrayRef)]).unwrap();
    let mut envelope = vec![0];
    write_stream_to(page.schema_ref(), [&page], &mut envelope, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let bytes = Buffer::from_slice_ref(&envelope).slice(1);
    let mut position = 0;
    stream_message(&bytes, &mut position).unwrap().unwrap();
    let StreamFrame { body, .. } = stream_message(&bytes, &mut position).unwrap().unwrap();
    assert_ne!(bytes[body].as_ptr().align_offset(std::mem::align_of::<i32>()), 0);

    let stream = OwnedStream::read_buffer(bytes, &MemoryBudget::new(1 << 20)).unwrap();
    assert_eq!(stream.pages()[0].as_record_batch(), &page);
}

#[test]
fn owned_stream_frames_accept_both_ipc_end_markers() {
    use arrow_array::Int32Array;

    let page = RecordBatch::try_from_iter([("value", Arc::new(Int32Array::from(vec![Some(17), None])) as ArrayRef)]).unwrap();
    let standard = write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page), IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let standard_end = super::canonical::EOS_MARKER;
    let mut legacy = standard.strip_suffix(&standard_end).unwrap().to_vec();
    legacy.extend_from_slice(&[0; 4]);
    let memory = MemoryBudget::new(1 << 20);

    for (bytes, expected_end) in [(legacy, &[0; 4][..]), (standard, &standard_end[..])] {
        let mut position = 0;
        stream_message(&bytes, &mut position).unwrap().unwrap();
        let schema_end = position;
        stream_message(&bytes, &mut position).unwrap().unwrap();
        assert_eq!(&bytes[position..], expected_end);
        let schema = Buffer::from_slice_ref(&bytes[..schema_end]);
        let record = Buffer::from_slice_ref(&bytes[schema_end..position]);
        let end = Buffer::from_slice_ref(expected_end);

        let stream = OwnedStream::read_frames(&[schema.clone(), record.clone(), end.clone()], &memory).unwrap();
        assert_eq!(stream.pages().len(), 1);
        assert_eq!(stream.pages()[0].as_record_batch(), &page);
        drop(stream);

        let early_end = [schema.clone(), end.clone(), record.clone(), end.clone()];
        assert!(OwnedStream::read_frames(&early_end, &memory).is_err());
        let record_with_end = Buffer::from_slice_ref(&bytes[schema_end..]);
        assert!(OwnedStream::read_frames(&[schema.clone(), record_with_end, end], &memory).is_err());
        let mut end_with_trailing_byte = expected_end.to_vec();
        end_with_trailing_byte.push(0);
        assert!(OwnedStream::read_frames(&[schema, record, Buffer::from_vec(end_with_trailing_byte)], &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn owned_stream_frames_hold_only_the_wire_for_live_dictionary_generations() {
    use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};

    let dictionary_page = |value: &str| {
        let dictionary = DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0]), Arc::new(StringArray::from(vec![value]))).unwrap();
        RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap()
    };
    let first = dictionary_page("first dictionary generation");
    let second = dictionary_page("second dictionary generation");
    let bytes = write_arrow_stream(first.schema_ref(), &[first.clone(), second.clone()], IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let wire = MemoryBudget::new(1 << 20);
    let mut frames = Vec::new();
    let mut position = 0;
    let mut start = 0;
    let mut expected_wire = 0;
    while position < bytes.len() {
        let _frame = stream_message(&bytes, &mut position).unwrap();
        let frame = Buffer::from_slice_ref(&bytes[start..position]);
        let charge = wire.reserve(frame.capacity()).unwrap();
        if frames.len() == 1 { expected_wire = charge.bytes(); }
        frames.push(FundedAllocation::adopt_buffer(&frame, charge, None).0);
        start = position;
    }
    let memory = MemoryBudget::new(1 << 20);
    let stream = OwnedStream::read_frames(&frames, &memory).unwrap();
    assert_eq!(stream.pages()[0].as_record_batch(), &first);
    assert_eq!(stream.pages()[1].as_record_batch(), &second);

    let values = Arc::clone(stream.pages()[0].as_record_batch().column(0)
        .as_any().downcast_ref::<DictionaryArray<Int32Type>>().unwrap().values());
    let all = wire.used_bytes();
    drop(frames);
    assert!(wire.used_bytes() < all);
    drop(stream);
    assert_eq!(wire.used_bytes(), expected_wire);
    assert_eq!(values.as_any().downcast_ref::<StringArray>().unwrap().value(0), "first dictionary generation");
    drop(values);
    assert_eq!(wire.used_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn owned_stream_delta_dictionaries_leave_earlier_pages_unchanged() {
    use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};
    use rtdb_arrow_ipc::writer::DictionaryHandling;

    let dictionary_page = |keys: Vec<i32>, values: Vec<&str>| {
        let dictionary = DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), Arc::new(StringArray::from(values))).unwrap();
        RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap()
    };
    let first = dictionary_page(vec![0], vec!["first"]);
    let second = dictionary_page(vec![1, 0], vec!["first", "second"]);
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let bytes = write_arrow_stream(first.schema_ref(), &[first.clone(), second.clone()], options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut has_delta = false;
    visit_stream_frames(&bytes, true, |frame| {
        has_delta |= frame.message.header_as_dictionary_batch().is_some_and(|dictionary| dictionary.isDelta());
        Ok(())
    }).unwrap();
    assert!(has_delta);
    let memory = MemoryBudget::new(1 << 20);
    let stream = OwnedStream::read(&bytes, &memory).unwrap();
    assert_eq!(stream.pages()[0].as_record_batch(), &first);
    assert_eq!(stream.pages()[1].as_record_batch(), &second);
    drop(stream);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn complete_stream_reports_late_framing_errors_when_its_frame_cache_cannot_be_funded() {
    use arrow_array::Int64Array;

    let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![1])) as ArrayRef)]).unwrap();
    let bytes = write_arrow_stream(batch.schema_ref(), &[batch.clone(), batch.clone()], IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut position = 0;
    stream_message(&bytes, &mut position).unwrap().unwrap();
    stream_message(&bytes, &mut position).unwrap().unwrap();

    let memory = MemoryBudget::new(0);
    let valid = OwnedStream::read(&bytes, &memory).err().unwrap();
    assert_eq!(valid.code.name, "rtdb/memory-budget-exceeded");
    let malformed = OwnedStream::read(&bytes[..position + 1], &memory).err().unwrap();
    assert_eq!(malformed.message.as_deref(), Some("Arrow IPC prefix is truncated"));
    let no_end = &bytes[..bytes.len() - super::canonical::EOS_MARKER.len()];
    let missing = OwnedStream::read(no_end, &memory).err().unwrap();
    assert_eq!(missing.message.as_deref(), Some("IPC stream has no end marker"));
    let mut trailing = bytes;
    trailing.push(1);
    let malformed = OwnedStream::read(&trailing, &memory).err().unwrap();
    assert_eq!(malformed.message.as_deref(), Some("Bytes follow IPC stream end marker"));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_buffer_with_a_negative_number_is_refused_before_its_prefix_is_read() {
    for (offset, length) in [(-8, 16), (8, -16), (i64::MIN, 0)] {
        let buffer = rtdb_arrow_ipc::Buffer::new(offset, length);
        let error = decoded_buffer_span(&buffer, 64, true, |_| panic!("no prefix is read")).unwrap_err();
        assert_eq!(error.message.as_deref(), Some("An Arrow buffer states a negative offset or length, or one too large to address"));
    }
}

#[test]
fn owned_stream_rejects_lz4_output_larger_than_its_declared_buffer() {
    use arrow_array::Int64Array;

    let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![7; 4096])) as ArrayRef)]).unwrap();
    let options = IpcWriteOptions::default().try_with_compression(Some(rtdb_arrow_ipc::CompressionType::LZ4_FRAME)).unwrap();
    let mut bytes = write_arrow_stream(batch.schema_ref(), std::slice::from_ref(&batch), options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let start = {
        let mut position = 0;
        stream_message(&bytes, &mut position).unwrap().unwrap();
        let frame = stream_message(&bytes, &mut position).unwrap().unwrap();
        let batch = frame.message.header_as_record_batch().unwrap();
        let buffer = batch.buffers().unwrap().iter().find(|buffer| buffer.length() > 0).unwrap();
        frame.body.start + buffer.offset() as usize
    };
    bytes[start..start + 8].copy_from_slice(&1i64.to_le_bytes());
    let memory = MemoryBudget::new(72 << 20);
    let error = OwnedStream::read(&bytes, &memory).err().unwrap();
    assert_eq!(error.message.as_deref(), Some("LZ4 data exceeds its declared Arrow buffer length"));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn owned_stream_revalidates_batch_layout_after_normalizing_metadata() {
    use arrow_array::Int64Array;

    let page = |rows| RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![1; rows])) as ArrayRef)]).unwrap();
    let first = page(4);
    let second = page(8);
    let bytes = write_arrow_stream(first.schema_ref(), &[first.clone(), second], IpcWriteOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut position = 0;
    stream_message(&bytes, &mut position).unwrap().unwrap();
    let first = stream_message(&bytes, &mut position).unwrap().unwrap();
    let second = stream_message(&bytes, &mut position).unwrap().unwrap();

    assert!(revalidate_normalized_message(first.message, first.header).is_ok());
    let error = revalidate_normalized_message(first.message, second.header).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Arrow null-count normalization changed the admitted batch layout"));
}

#[test]
fn owned_stream_compressed_batches_fund_decoded_buffers_and_release_on_drop() {
    use arrow_array::Int64Array;

    let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![42; 512])) as ArrayRef)]).unwrap();
    let options = IpcWriteOptions::default().try_with_compression(Some(rtdb_arrow_ipc::CompressionType::ZSTD)).unwrap();
    let bytes = write_arrow_stream(batch.schema_ref(), std::slice::from_ref(&batch), options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(4 << 20);
    let stream = OwnedStream::read(&bytes, &memory).unwrap();
    assert_eq!(stream.pages().len(), 1);
    assert_eq!(stream.pages()[0].as_record_batch(), &batch);
    assert!(memory.used_bytes() > 0);
    drop(stream);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn funded_encoder_messages_match_the_flight_encoder_byte_for_byte() {
    use arrow_array::{Int64Array, builder::StringDictionaryBuilder, types::Int32Type};
    use rtdb_arrow_ipc::{
        MetadataVersion,
        writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, write_message},
    };

    let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
    dictionary.append("first").unwrap();
    dictionary.append("second").unwrap();
    dictionary.append("first").unwrap();
    let dictionary = RecordBatch::try_from_iter([
        ("kind", Arc::new(dictionary.finish()) as ArrayRef),
    ]).unwrap();
    let plain = RecordBatch::try_from_iter([
        ("number", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
    ]).unwrap();

    let memory = MemoryBudget::new(1 << 20);
    let options = IpcWriteOptions::default();
    let framing = IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap();
    for (batch, expected_dictionaries) in [(&dictionary, 1), (&plain, 0)] {
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        let schema = batch.schema_ref();
        let legacy_header = generator.schema_to_bytes_with_dictionary_tracker(schema, &mut tracker, &options);
        let (legacy_dicts, legacy_batch) = generator.encode(
            batch, &mut tracker, &options, &mut CompressionContext::default(),
        ).unwrap();
        assert_eq!(legacy_dicts.len(), expected_dictionaries);

        let header = write_schema_header_with_options(schema, &options).unwrap();
        let messages = funded::Encoder::new(schema, &memory).unwrap()
            .batch(batch, &memory, |header, body| (header, body)).unwrap();
        assert_eq!(messages.len(), expected_dictionaries + 1);

        let observed = std::iter::once((Bytes::from(header), Bytes::new())).chain(messages);
        let legacy = std::iter::once(legacy_header).chain(legacy_dicts).chain(std::iter::once(legacy_batch));
        for ((header, body), represented) in observed.zip(legacy) {
            assert_eq!(header.as_ref(), represented.ipc_message.as_slice());
            assert_eq!(body.as_ref(), represented.arrow_data.as_slice());
            let mut framed = Vec::new();
            write_message(&mut framed, represented, &framing).unwrap();
            assert_eq!(encapsulate(&header, &body, &memory).unwrap().as_ref(), framed.as_slice());
        }
    }
}

#[test]
fn native_stream_keeps_monomorphic_batches_under_a_zero_byte_relayout_budget() {
    use arrow_array::Int64Array;

    let input = RecordBatch::try_from_iter([(
        "v", Arc::new(Int64Array::from(vec![Some(-7), None, Some(42)])) as ArrayRef,
    )]).unwrap().slice(1, 2);
    let input = FundedBatch::admit_raw(input, &MemoryBudget::new(1 << 20)).unwrap();
    let memory = MemoryBudget::new(0);
    let normalized = normalize_native_stream_batch(&input, memory.reserve(0).unwrap()).unwrap();
    assert_eq!(normalized.as_record_batch(), input.as_record_batch());
    assert!(Arc::ptr_eq(normalized.schema(), input.schema()));
    assert!(Arc::ptr_eq(normalized.columns()[0].array(), input.columns()[0].array()));
    assert_eq!(memory.peak_bytes(), 0);
}
