use rtdb_value::ordered::StructFields;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use rtdb_format::ipc::{ArrowFileWriter, inspect_file_reserved, write_file, write_stream, write_stream_to};
use rtdb_value::error::Anomaly;

fn page() -> RecordBatch {
    RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap()
}

#[test]
fn uncompressed_ipc_refuses_span_lengths_that_differ_from_the_descriptor() {
    use arrow_schema::ArrowError;
    use rtdb_format::ipc::{UncompressedBuffer::{Slice, Spans}, write_uncompressed_stream_from_buffers};

    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let values = [7u8; 8];
    let mut expected = Vec::new();
    write_uncompressed_stream_from_buffers(&mut expected, &schema, 1, &[1], &mut [Slice(&[]), Slice(&values)]).unwrap();
    let body_start = expected.len() - 64 - 8;

    for (tail, written) in [(&values[..4], 7), (&values[..6], 3)] {
        let mut spans = [&values[..3], tail].into_iter();
        let mut output = Vec::new();
        let error = write_uncompressed_stream_from_buffers(&mut output, &schema, 1, &[1], &mut [
            Slice(&[]), Spans { length: values.len(), spans: &mut spans },
        ]).unwrap_err();
        assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
        assert_eq!(output.as_slice(), &expected[..body_start + written]);
    }
}

#[test]
fn uncompressed_ipc_round_trips_full_decimal_schema_parameters() {
    use arrow_array::Decimal128Array;
    use rtdb_arrow_ipc::{MetadataVersion, writer::IpcWriteOptions};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::ipc::{OwnedStream, UncompressedBuffer::Slice, write_arrow_stream, write_uncompressed_stream_from_buffers};
    use rtdb_value::logical::{LogicalType, ScalarType};

    let ty = LogicalType::Scalar(ScalarType::Decimal { precision: 256, scale: -130, bit_width: 128 });
    let decimal = rtdb_columnar::to_field("amount", &ty).unwrap();
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let decimal_column = Decimal128Array::from(vec![-123i128]).with_data_type(decimal.data_type().clone());
    for (field, array, bytes) in [
        (Field::new("amount", DataType::Int64, false), Arc::new(Int64Array::from(vec![-123i64])) as arrow_array::ArrayRef, (-123i64).to_le_bytes().to_vec()),
        (decimal, Arc::new(decimal_column), (-123i128).to_le_bytes().to_vec()),
    ] {
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let mut encoded = Vec::new();
        write_uncompressed_stream_from_buffers(&mut encoded, &schema, 1, &[1], &mut [Slice(&[]), Slice(&bytes)]).unwrap();
        assert_eq!(encoded, write_arrow_stream(&schema, std::slice::from_ref(&batch), options.clone(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());

        let stream = OwnedStream::read(&encoded, &memory).unwrap();
        assert_eq!(rtdb_columnar::from_field(stream.schema().field(0)).unwrap(), logical);
        assert_eq!(stream.pages()[0].as_record_batch(), &batch);
    }
}

#[test]
fn owned_ipc_reuses_aligned_message_values_and_retains_their_reservation() {
    use arrow_buffer::Buffer;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::ipc::{OwnedStream, funded::RetainedBytes};

    let batch = page();
    let memory = MemoryBudget::new(1 << 20);
    let encoded = write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let encoded = RetainedBytes::new(encoded, &memory).unwrap();
    let input_charge = encoded.reservation_bytes();
    let encoded = Buffer::from(encoded.into_bytes());
    let start = encoded.as_ptr() as usize;
    let within = start..start + encoded.len();
    assert!(OwnedStream::read_buffer(encoded.slice_with_length(0, encoded.len() - 8), &memory).is_err());
    let stream = OwnedStream::read_buffer(encoded, &memory).unwrap();
    let values = Arc::clone(stream.pages()[0].as_record_batch().column(0));
    drop(stream);
    let values_view = values.as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(within.contains(&(values_view.values().as_ptr() as usize)));
    assert_eq!(values_view.values().as_ref(), &[1, 2, 3]);
    assert_eq!(memory.used_bytes(), input_charge);
    drop(values);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn owned_stream_from_bytes_preserves_frame_bounds_and_charges() {
    use arrow_buffer::Buffer;
    use rtdb_arrow_ipc::{MetadataVersion, writer::IpcWriteOptions};
    use bytes::Bytes;
    use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
    use rtdb_format::ipc::{OwnedStream, write_arrow_stream};

    struct ChargedFrame {
        bytes: Buffer,
        _charge: Arc<MemoryReservation>,
    }

    impl AsRef<[u8]> for ChargedFrame {
        fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
    }

    let batch = page();
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap();
    let ipc = write_arrow_stream(batch.schema_ref(), std::slice::from_ref(&batch), options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let copied = OwnedStream::read(&ipc, &memory).unwrap();
    let decode_charge = memory.used_bytes();
    let expected = copied.pages()[0].as_record_batch();

    let input_memory = MemoryBudget::new(1 << 20);
    for offset in [16, 17] {
        let decode_memory = MemoryBudget::new(memory.peak_bytes());
        let mut frame = vec![0; offset];
        frame.extend_from_slice(&ipc);
        frame.push(1);
        let frame_len = frame.len();
        let frame = Bytes::from_owner(ChargedFrame {
            bytes: Buffer::from_slice_ref(&frame),
            _charge: input_memory.reserve(frame_len).unwrap(),
        });
        let input = frame.slice(offset..offset + ipc.len());
        for malformed in [input.slice(..ipc.len() - 8), frame.slice(offset..)] {
            let retained = OwnedStream::read_bytes(malformed.clone(), &decode_memory).err().unwrap();
            let copied = OwnedStream::read(&malformed, &decode_memory).err().unwrap();
            assert_eq!((retained.code, retained.message), (copied.code, copied.message));
            assert_eq!(decode_memory.used_bytes(), 0);
        }
        let within = input.as_ptr() as usize..input.as_ptr() as usize + input.len();
        drop(frame);
        let stream = OwnedStream::read_bytes(input, &decode_memory).unwrap();
        let decoded = stream.pages()[0].as_record_batch();
        assert_eq!(decoded, expected);
        assert_eq!(decoded.get_array_memory_size(), expected.get_array_memory_size());
        let retained = decode_memory.used_bytes();
        assert_eq!(retained < decode_charge, offset == 16);
        let column = Arc::clone(decoded.column(0));
        drop(stream);

        let values = column.as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert_eq!(within.contains(&(values.as_ptr() as usize)), offset == 16);
        assert_eq!(input_memory.used_bytes(), if offset == 16 { frame_len } else { 0 });
        let array_charge = decode_memory.used_bytes();
        assert_eq!(array_charge == 0, offset == 16);
        assert!(array_charge <= retained);
        drop(column);
        assert_eq!(input_memory.used_bytes(), 0);
        assert_eq!(decode_memory.used_bytes(), 0);
    }
}

#[test]
fn owned_stream_releases_lz4_workspace_and_unreferenced_backing_allocations() {
    use arrow_array::ArrayRef;
    use rtdb_arrow_ipc::{CompressionType, writer::IpcWriteOptions};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::ipc::{OwnedStream, write_arrow_stream};

    let batch = RecordBatch::try_from_iter([
        ("left", Arc::new(Int64Array::from(vec![1; 16_384])) as ArrayRef),
        ("right", Arc::new(Int64Array::from(vec![2; 16_384])) as ArrayRef),
    ]).unwrap();
    let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME)).unwrap();
    let encoded = write_arrow_stream(batch.schema_ref(), &[batch.clone(), batch.clone()], options, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert!(encoded.len() < 16 << 10);
    let memory = MemoryBudget::new(72 << 20);
    let stream = OwnedStream::read(&encoded, &memory).unwrap();
    assert_eq!(stream.pages().len(), 2);
    assert_eq!(stream.pages()[0].as_record_batch(), &batch);
    assert_eq!(stream.pages()[1].as_record_batch(), &batch);
    let complete = memory.used_bytes();
    assert!(complete < 1 << 20);

    let page = stream.pages()[0].clone();
    drop(stream);
    let one_page = memory.used_bytes();
    assert!(complete - one_page >= 2 * (128 << 10));
    let column = Arc::clone(page.as_record_batch().column(0));
    drop(page);
    assert!(one_page - memory.used_bytes() >= 128 << 10);
    assert!(memory.used_bytes() >= 128 << 10);
    assert_eq!(column.as_ref(), batch.column(0).as_ref());
    drop(column);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn owned_stream_admits_wide_arrow_batches_without_row_value_materialization() {
    use arrow_array::ArrayRef;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::ipc::OwnedStream;

    let fields = (0..1000).map(|index| Field::new(format!("v{index}"), DataType::Int64, true)).collect::<Vec<_>>();
    let columns = (0..1000).map(|index| Arc::new(Int64Array::from_iter((0..100).map(|row| (row == index / 10).then_some(i64::from(index))))) as ArrayRef).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let bytes = write_stream(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(1 << 25);
    let stream = OwnedStream::read(&bytes, &memory).unwrap();
    let column = Arc::clone(stream.pages()[0].as_record_batch().column(992));
    drop(stream);
    assert_eq!(column.as_any().downcast_ref::<Int64Array>().unwrap().value(99), 992);
    assert!(memory.used_bytes() > 0);
    drop(column);
    assert_eq!(memory.used_bytes(), 0);
    assert!(OwnedStream::read(&bytes[..bytes.len() - 8], &memory).is_err());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn file_and_stream_decoding_admit_logical_nulls_in_nested_dense_unions() {
    use std::collections::BTreeMap;
    use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc::{ArrowFile, ArrowStream}};
    use rtdb_value::{time::Interval, logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value};

    let events = [Value::Null, Value::I64(7), Value::Utf8("mixed".into())].into_iter().enumerate()
        .map(|(index, value)| StoredEvent { admission: None, position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: doc_iid(index as i64),
            system_from: Timestamp(100),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("v".into(), value)])),
            recency: None,
        }).collect::<Vec<_>>();
    let field_type = LogicalType::from_legs([LogicalType::Null, LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8)]);
    let fields = BTreeMap::from([("v".into(), field_type)]);
    let batch = build_event_batch(&events, Some(fields.into()), None).unwrap();
    let schema = batch.schema();
    let DataType::Union(operations, _) = schema.field_with_name("op").unwrap().data_type() else { panic!("event operations") };
    let put = operations.iter().find(|(_, field)| field.name() == "put").unwrap().1;
    let DataType::Struct(fields) = put.data_type() else { panic!("event document") };
    assert!(fields.find("v").unwrap().1.is_nullable());

    let mut file = ArrowFile::open(Arc::from(write_file(&schema, std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()), None).unwrap();
    let mut stream = ArrowStream::open(Arc::from(write_stream(&schema, &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()), None).unwrap();
    for (decoded, admitted_schema) in [(file.read_page(0).unwrap(), file.schema()), (stream.next().unwrap().unwrap(), stream.schema())] {
        assert_eq!(decoded.schema(), admitted_schema);
        let decoded = EventBatch::new(decoded).unwrap();
        for (index, expected) in events.iter().enumerate() {
            assert_eq!(&decoded.read_event(index).unwrap(), expected);
        }
    }
}

#[test]
fn decoding_a_map_preserves_the_nonnullable_union_key_field() {
    use arrow_array::{Array, MapArray, NullArray, StringArray, StructArray, UnionArray};
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::{Fields, UnionFields};
    use rtdb_format::ipc::{ArrowFile, ArrowStream};
    use rtdb_value::value::Value;

    let legs = UnionFields::try_new([1, 4, 7], [Field::new("null", DataType::Null, true), Field::new("i64", DataType::Int64, false), Field::new("utf8", DataType::Utf8, false)]).unwrap();
    let keys = UnionArray::try_new(legs, ScalarBuffer::from(vec![4, 7]), Some(ScalarBuffer::from(vec![0, 0])), vec![
        Arc::new(NullArray::new(0)), Arc::new(Int64Array::from(vec![7])), Arc::new(StringArray::from(vec!["key"])),
    ]).unwrap();
    let fields = Fields::from(vec![Field::new("key", keys.data_type().clone(), false), Field::new("value", DataType::Int64, false)]);
    let entry_field = Arc::new(Field::new("entries", DataType::Struct(fields.clone()), false));
    let entries = StructArray::try_new(fields, vec![Arc::new(keys), Arc::new(Int64Array::from(vec![1, 2]))], None).unwrap();
    let map = MapArray::try_new(entry_field, OffsetBuffer::new(ScalarBuffer::from(vec![0, 2])), entries, None, false).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("m", map.data_type().clone(), false)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(map)]).unwrap();
    let mut file = ArrowFile::open(Arc::from(write_file(&schema, std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()), None).unwrap();
    let mut stream = ArrowStream::open(Arc::from(write_stream(&schema, &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()), None).unwrap();
    for batch in [file.read_page(0).unwrap(), stream.next().unwrap().unwrap()] {
        assert_eq!(batch.schema(), schema);
        assert_eq!(rtdb_columnar::read_value(schema.field(0), batch.column(0).as_ref(), 0).unwrap(), Value::Map {
            entries: vec![(Value::I64(7), Value::I64(1)), (Value::Utf8("key".into()), Value::I64(2))], sorted: false,
        });
    }
}

#[test]
fn incremental_sinks_match_buffered_canonical_end_markers() {
    let batch = page();
    let expected = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut writer = ArrowFileWriter::new_reserved(tempfile::tempfile().unwrap(), &batch.schema(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    writer.write(&batch).unwrap();
    let mut file = writer.finish().unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut actual = Vec::new();
    file.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, expected);
    let streamed = write_stream_to(&batch.schema(), [&batch], Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(
        &streamed[streamed.len() - 8..],
        [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0],
        "the stream ends with the canonical Arrow V5 end-of-stream marker"
    );
    let mut decoded = rtdb_format::ipc::ArrowStream::open(streamed.into(), None).unwrap();
    assert_eq!(decoded.next().unwrap().unwrap(), batch);
    assert!(decoded.next().is_none());
}

#[test]
fn the_incremental_writer_accepts_an_empty_memory_sink_at_zero() {
    let batch = page();
    let schema = batch.schema();
    let expected = write_file(&schema, std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut writer = ArrowFileWriter::new_reserved(std::io::Cursor::new(Vec::new()), &schema, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    writer.write(&batch).unwrap();
    assert_eq!(writer.finish().unwrap().into_inner(), expected);

    let occupied = std::io::Cursor::new(vec![0]);
    assert!(ArrowFileWriter::new_reserved(occupied, &schema, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).is_err());
    let mut displaced = std::io::Cursor::new(Vec::new());
    displaced.set_position(1);
    assert!(ArrowFileWriter::new_reserved(displaced, &schema, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).is_err());
}

#[test]
fn append_only_file_writer_emits_reference_bytes_and_releases_its_reservation() {
    let batch = page();
    let schema = batch.schema();
    let expected = write_file(&schema, std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut writer = ArrowFileWriter::new_reserved_sink(Vec::new(), &schema, &memory).unwrap();
    writer.write(&batch).unwrap();
    assert_eq!(writer.finish().unwrap(), expected);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn buffered_file_writer_flushes_reference_bytes_and_releases_its_reservation() {
    let small = page();
    let schema = small.schema();
    let values = Int64Array::from_iter_values(0..16_384);
    let large = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
    let expected = write_file(schema.as_ref(), &[small.clone(), large.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 22);
    let file = tempfile::tempfile().unwrap();
    let observer = file.try_clone().unwrap();
    let mut writer = ArrowFileWriter::new_buffered_reserved(file, schema.as_ref(), &memory).unwrap();
    let schema_bound = rtdb_columnar::ipc::schema_translation_bound(schema.as_ref()).unwrap();
    assert_eq!(memory.used_bytes(), schema_bound + 64 * 1024);
    writer.write(&small).unwrap();
    assert_eq!(observer.metadata().unwrap().len(), 0);
    writer.write(&large).unwrap();
    let mut file = writer.finish().unwrap();
    assert_eq!(memory.used_bytes(), 0);
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut actual = Vec::new();
    file.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn output_limit_rejects_growth_before_touching_the_file() {
    let batch = page();
    let file = tempfile::tempfile().unwrap();
    let observer = file.try_clone().unwrap();
    let mut writer = ArrowFileWriter::new_reserved(file, &batch.schema(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let initial = writer.bytes_written();
    writer.set_byte_limit(initial).unwrap();
    assert!(writer.write(&batch).is_err());
    assert_eq!(observer.metadata().unwrap().len(), initial);
}

#[test]
fn reserved_file_writer_precharges_schema_inventory_and_footer_before_writes() {
    let ty = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Decimal { precision: 1, scale: i32::MAX, bit_width: 128 });
    let schema = Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()]);
    let schema_bound = rtdb_columnar::ipc::schema_translation_bound(&schema).unwrap();
    let memory = rtdb_budget::memory::MemoryBudget::new(schema_bound - 1);
    let file = tempfile::tempfile().unwrap(); let observer = file.try_clone().unwrap();
    assert!(ArrowFileWriter::new_reserved(file, &schema, &memory).is_err());
    assert_eq!(observer.metadata().unwrap().len(), 0); assert_eq!(memory.used_bytes(), 0);
    let memory = rtdb_budget::memory::MemoryBudget::new(schema_bound + 512);
    let mut writer = ArrowFileWriter::new_reserved(tempfile::tempfile().unwrap(), &schema, &memory).unwrap();
    assert_eq!(memory.used_bytes(), schema_bound);
    let page = RecordBatch::new_empty(Arc::new(schema.clone())); writer.write(&page).unwrap();
    assert_eq!(memory.used_bytes(), schema_bound + 512);
    assert!(writer.finish().is_err()); assert_eq!(memory.used_bytes(), 0);
    let memory = rtdb_budget::memory::MemoryBudget::new(8 * schema_bound);
    let mut writer = ArrowFileWriter::new_reserved(tempfile::tempfile().unwrap(), &schema, &memory).unwrap();
    writer.write(&page).unwrap(); let file = writer.finish().unwrap();
    assert_eq!(memory.used_bytes(), 0);
    let decoded = rtdb_format::ipc::ArrowFile::from_reader(file, None).unwrap();
    assert_eq!(rtdb_columnar::from_field(decoded.schema().field(0)).unwrap(), ty);
}

#[test]
fn inspection_must_acquire_a_guard_before_allocating_a_footer() {
    let batch = page();
    let bytes = write_file(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut calls = 0;
    let result = inspect_file_reserved(&mut std::io::Cursor::new(bytes), |size| -> rtdb_value::error::Result<()> {
        assert!(size > 0);
        calls += 1;
        Err(Anomaly::from_code(rtdb_value::error::Code::new("test/reservation", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "budget exhausted"))
    });
    assert_eq!(result.unwrap_err().code.name, "test/reservation");
    assert_eq!(calls, 1);
}

#[test]
fn allocation_inspection_rejects_truncated_file_blocks_and_stream_messages() {
    let batch = page();
    let file = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let stream = write_stream(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert!(rtdb_format::ipc::file_allocation_bound(&file).unwrap() > file.len());
    assert!(rtdb_format::ipc::stream_allocation_bound(&stream).unwrap() > stream.len());
    for length in [0, 1, 3, 9, file.len() - 1] { assert!(rtdb_format::ipc::file_allocation_bound(&file[..length]).is_err()); }
    assert!(rtdb_format::ipc::stream_allocation_bound(&[0xff, 0xff, 0xff, 0xff]).is_err());
    assert!(rtdb_format::ipc::stream_allocation_bound(&[0xff, 0xff, 0xff, 0x7f]).is_err());
}

#[test]
fn compressed_buffer_declared_size_is_budgeted_before_decoding() {
    use rtdb_arrow_ipc::writer::{FileWriter, IpcWriteOptions};
    let batch = page();
    let options = IpcWriteOptions::default().try_with_compression(Some(rtdb_arrow_ipc::CompressionType::ZSTD)).unwrap();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    let mut bytes = writer.into_inner().unwrap();
    assert!(rtdb_format::ipc::file_allocation_bound(&bytes).unwrap() > bytes.len());
    let layout = inspect_file_reserved(&mut std::io::Cursor::new(&bytes), |_| Ok(())).unwrap();
    assert!(layout.page_decoding_bounds[0] >= 1 << 20);
    let prefix = {
        let footer_length = rtdb_arrow_ipc::reader::read_footer_length(bytes[bytes.len() - 10..].try_into().unwrap()).unwrap();
        let footer = rtdb_arrow_ipc::root_as_footer(&bytes[bytes.len() - 10 - footer_length..bytes.len() - 10]).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        let metadata_start = block.offset() as usize;
        let body_start = metadata_start + block.metaDataLength() as usize;
        let prefix_size = if bytes[metadata_start..].starts_with(&[0xff; 4]) { 8 } else { 4 };
        let message = rtdb_arrow_ipc::root_as_message(&bytes[metadata_start + prefix_size..body_start]).unwrap();
        let buffer = message.header_as_record_batch().unwrap().buffers().unwrap().iter().find(|buffer| buffer.length() > 0).unwrap();
        body_start + buffer.offset() as usize
    };
    bytes[prefix..prefix + 8].copy_from_slice(&i64::MAX.to_le_bytes());
    assert!(rtdb_format::ipc::file_allocation_bound(&bytes).is_err());
    assert!(inspect_file_reserved(&mut std::io::Cursor::new(bytes), |_| Ok(())).is_err());
}

#[test]
fn file_bounds_include_padding_between_the_message_header_and_body() {
    let batch = page();
    let mut bytes = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let original = inspect_file_reserved(&mut std::io::Cursor::new(&bytes), |_| Ok(())).unwrap();
    let original_total = rtdb_format::ipc::file_allocation_bound(&bytes).unwrap();
    let padding = 1 << 20;
    let (body_start, block_position, mut block) = {
        let footer_length = rtdb_arrow_ipc::reader::read_footer_length(bytes[bytes.len() - 10..].try_into().unwrap()).unwrap();
        let footer = rtdb_arrow_ipc::root_as_footer(&bytes[bytes.len() - 10 - footer_length..bytes.len() - 10]).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        (block.offset() as usize + block.metaDataLength() as usize, block.0.as_ptr() as usize - bytes.as_ptr() as usize, *block)
    };
    bytes.splice(body_start..body_start, std::iter::repeat_n(0, padding));
    block.set_metaDataLength(block.metaDataLength() + padding as i32);
    bytes[block_position + padding..block_position + padding + block.0.len()].copy_from_slice(&block.0);
    let padded = inspect_file_reserved(&mut std::io::Cursor::new(&bytes), |_| Ok(())).unwrap();
    assert_eq!(padded.page_decoding_bounds[0] - original.page_decoding_bounds[0], padding * 16);
    assert_eq!(rtdb_format::ipc::file_allocation_bound(&bytes).unwrap() - original_total, padding * 16);
    let mut reader = rtdb_format::ipc::ArrowFile::open(bytes.into(), None).unwrap();
    assert_eq!(reader.read_page(0).unwrap(), batch);
}

#[test]
fn compressed_file_bounds_cover_dictionaries_and_pages_before_decoding() {
    use arrow_array::{builder::StringDictionaryBuilder, types::Int32Type};
    use rtdb_arrow_ipc::writer::{FileWriter, IpcWriteOptions};
    use rtdb_format::ipc::ArrowFile;
    for codec in [rtdb_arrow_ipc::CompressionType::LZ4_FRAME, rtdb_arrow_ipc::CompressionType::ZSTD] {
        let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
        for _ in 0..1024 { dictionary.append("repeated value").unwrap(); }
        let batch = RecordBatch::try_from_iter(vec![("value", Arc::new(dictionary.finish()) as arrow_array::ArrayRef)]).unwrap();
        let options = IpcWriteOptions::default().try_with_compression(Some(codec)).unwrap();
        let mut writer = FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
        writer.write(&batch).unwrap(); writer.finish().unwrap();
        let bytes = writer.into_inner().unwrap();
        let layout = inspect_file_reserved(&mut std::io::Cursor::new(&bytes), |_| Ok(())).unwrap();
        assert!(!layout.uncompressed);
        assert!(layout.dictionary_decoding_bound > 0);
        assert_eq!(layout.page_decoding_bounds.len(), 1);
        let opening = layout.opening_allocation_bound().unwrap();
        let page_bound = layout.page_decoding_bounds[0];
        let memory = rtdb_budget::memory::MemoryBudget::new(opening + page_bound);
        let opening_charge = memory.reserve(opening).unwrap();
        let mut reader = ArrowFile::from_inspected_reader(std::io::Cursor::new(bytes), None, layout).unwrap();
        assert_eq!(reader.page_allocation_bound(0).unwrap(), page_bound);
        let page_charge = memory.reserve(page_bound).unwrap();
        let decoded = reader.read_page(0).unwrap();
        assert_eq!(decoded, batch);
        drop(decoded); drop(page_charge); drop(reader); drop(opening_charge);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn lz4_payload_cannot_exceed_a_forged_small_arrow_length() {
    use rtdb_arrow_ipc::writer::{FileWriter, IpcWriteOptions};
    let batch = RecordBatch::try_from_iter(vec![("value", Arc::new(Int64Array::from(vec![0; 65_536])) as arrow_array::ArrayRef)]).unwrap();
    let options = IpcWriteOptions::default().try_with_compression(Some(rtdb_arrow_ipc::CompressionType::LZ4_FRAME)).unwrap();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap(); writer.finish().unwrap();
    let mut bytes = writer.into_inner().unwrap();
    let prefix = {
        let footer_length = rtdb_arrow_ipc::reader::read_footer_length(bytes[bytes.len() - 10..].try_into().unwrap()).unwrap();
        let footer = rtdb_arrow_ipc::root_as_footer(&bytes[bytes.len() - 10 - footer_length..bytes.len() - 10]).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        let start = block.offset() as usize; let body = start + block.metaDataLength() as usize;
        let header = start + if bytes[start..].starts_with(&[0xff; 4]) { 8 } else { 4 };
        let message = rtdb_arrow_ipc::root_as_message(&bytes[header..body]).unwrap();
        let buffer = message.header_as_record_batch().unwrap().buffers().unwrap().iter().find(|buffer| buffer.length() > 0).unwrap();
        body + buffer.offset() as usize
    };
    bytes[prefix..prefix + 8].copy_from_slice(&1i64.to_le_bytes());
    let mut reader = rtdb_format::ipc::ArrowFile::open(bytes.into(), None).unwrap();
    assert!(reader.read_page(0).unwrap_err().message.as_deref().is_some_and(|message| message.contains("LZ4 data exceeds its declared Arrow buffer length")));
}

#[test]
fn empty_dense_union_stream_keeps_offset_buffers_aligned() {
    let fields = arrow_schema::UnionFields::try_new([0], [Field::new("n", DataType::Int64, true)]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("op", DataType::Union(fields, arrow_schema::UnionMode::Dense), false)]));
    let batch = RecordBatch::new_empty(Arc::clone(&schema));
    let bytes = write_stream(&schema, &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut reader = rtdb_format::ipc::ArrowStream::open(Arc::from(bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.schema(), schema);
    assert!(reader.next().is_none());
}

#[test]
fn spatial_arrow_projects_iids_and_put_children_from_the_same_file() {
    use arrow_buffer::Buffer;
    use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc::{ArrowFile, PageDecoder}};
    use rtdb_value::{id::Iid, time::Interval, logical::{LogicalType, RunEndWidth, ScalarType}, timestamp::Timestamp, value::Value};

    let events = [
        StoredEvent {
            admission: None,
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([42; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("geometry".into(), Value::Binary(vec![1, 2, 3])),
                ("payload".into(), Value::Utf8("irrelevant document payload".repeat(8192))),
            ])),
        },
        StoredEvent {
            admission: None,
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([42; 16]),
            system_from: Timestamp(9), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::DELETE,
        },
    ];
    let put = StructFields::from([
        ("geometry".into(), LogicalType::Scalar(ScalarType::Binary)),
        ("payload".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let batch = build_event_batch(&events, Some(put), Some(RunEndWidth::I32)).unwrap();
    let bytes = write_file(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let tail = bytes.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
    let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let offset = decoder.page_range(0).unwrap();
    let projected = decoder.decode_iid_page(0, Buffer::from(bytes[offset.start as usize..offset.end as usize].to_vec())).unwrap();
    assert_eq!(projected.num_columns(), 1);
    let iids = rtdb_columnar::IidView::new(projected.column(0).as_ref()).unwrap();
    assert!(matches!(iids, rtdb_columnar::IidView::Run32(_)));
    assert_eq!(iids.get(1).unwrap(), events[1].iid);

    let mut reader = ArrowFile::open(bytes.into(), None).unwrap();
    let projected = EventBatch::new(reader.read_event_page(0, &["geometry".into()]).unwrap()).unwrap();
    let event = projected.borrow_event(0).unwrap();
    assert!(event.put_column("payload").is_none());
    let Some((field, array, row)) = event.put_column("geometry") else {
        panic!("projected geometry column");
    };
    assert_eq!(rtdb_columnar::binary_cell(field, array, row).unwrap(), Some(&[1, 2, 3][..]));
    assert_eq!(projected.header(1).unwrap().op, rtdb_value::time::EventOp::Delete);
}

#[test]
fn spatial_arrow_hashing_writer_keeps_the_complete_ipc_bytes() {
    use sha2::{Digest, Sha256};

    let batch = page();
    let expected = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let output = tempfile::NamedTempFile::new().unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(output.path()).unwrap();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut writer = ArrowFileWriter::new_hashed_bounded_reserved(file, &batch.schema(), expected.len() as u64, &memory).unwrap();
    writer.write(&batch).unwrap();
    let (length, digest) = writer.finish_hashed().unwrap();
    assert_eq!(length, expected.len() as u64);
    assert_eq!(digest.as_slice(), Sha256::digest(&expected).as_slice());
    assert_eq!(std::fs::read(output.path()).unwrap(), expected);
}

#[test]
fn spatial_arrow_iid_projection_skips_an_unselected_dictionary() {
    use arrow_array::{builder::{FixedSizeBinaryBuilder, StringDictionaryBuilder}, types::Int8Type};
    use arrow_buffer::Buffer;
    use rtdb_arrow_ipc::writer::FileWriter;
    use rtdb_format::ipc::PageDecoder;

    let mut iid = FixedSizeBinaryBuilder::new(16);
    iid.append_value([9; 16]).unwrap();
    let mut payload = StringDictionaryBuilder::<Int8Type>::new();
    payload.append("unselected").unwrap();
    let batch = RecordBatch::try_from_iter([
        ("_iid", Arc::new(iid.finish()) as arrow_array::ArrayRef),
        ("payload", Arc::new(payload.finish())),
    ]).unwrap();
    let mut sink = Vec::new();
    let mut writer = FileWriter::try_new(&mut sink, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let tail = sink.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(sink[tail..].try_into().unwrap()).unwrap();
    let decoder = PageDecoder::from_footer(&sink[footer..tail], footer as u64, None).unwrap();
    assert_eq!(decoder.dictionary_count(), 1);
    let block = decoder.page_range(0).unwrap();
    let bytes = Buffer::from(sink[block.start as usize..block.end as usize].to_vec());
    assert!(decoder.decode_page(0, bytes.clone()).is_err());
    let projected = decoder.decode_iid_page(0, bytes).unwrap();
    assert_eq!(projected.column(0), batch.column(0));
}

/// A test row's iid: a fixed digest of its integer id, spread as keyed iids are.
fn doc_iid(id: i64) -> rtdb_value::id::Iid {
    use sha2::Digest;
    rtdb_value::id::Iid(sha2::Sha256::digest(id.to_be_bytes())[..16].try_into().expect("sixteen bytes"))
}
