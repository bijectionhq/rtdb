use std::borrow::Cow;
use std::io::Read;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use rtdb_arrow_ipc::writer::IpcWriteOptions;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedAllocation, FundedBatch, ipc::schema_translation_bound};

use rtdb_value::error::Result;

use super::{
    *,
    admission::{StreamFrame, stream_message, visit_stream_frames},
    decoded_schema::normalize_stream_slices,
    read::revalidate_normalized_message,
};

#[test]
fn fragment_writes_report_only_the_new_bytes_and_preserve_the_prefix_on_refusal() {
    use std::io::Write;

    let mut fragment = fragment::FragmentBytes::new(&MemoryBudget::new(1024));
    assert_eq!(fragment.write(b"ab").unwrap(), 2);
    assert_eq!(fragment.write(b"").unwrap(), 0);
    assert_eq!(fragment.write(b"cde").unwrap(), 3);
    assert_eq!(fragment.as_slice(), b"abcde");

    let error = fragment.write(&[0; 1025]).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Other);
    assert_eq!(fragment.as_slice(), b"abcde");
}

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
    let standard_end = crate::canonical::EOS_MARKER;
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
    let no_end = &bytes[..bytes.len() - crate::canonical::EOS_MARKER.len()];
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

/// Rebase sliced runs and their enclosing arrays for a native V5 stream layout.
/// Value buffers pass through with their owners; the rebased offsets are funded by the kernel boundary,
/// whose bound is the input's own size, as a rebased offset buffer is never longer than the one it replaces.
fn normalize_native_stream_batch(batch: &FundedBatch, schema: Arc<MemoryReservation>) -> Result<FundedBatch> {
    if decoded_schema::native_stream_ready(batch.as_record_batch()) {
        return Ok(batch.clone().with_schema_reservation(schema));
    }
    let bound = batch.as_record_batch().get_array_memory_size();
    let normalized = rtdb_columnar::kernel::run_bounded_batch(&[batch], bound, schema.budget(), || {
        decoded_schema::normalize_native_stream(batch.as_record_batch())
    })?;
    Ok(normalized.with_schema_reservation(schema))
}
