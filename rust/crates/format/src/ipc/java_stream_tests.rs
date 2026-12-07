use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, make_array};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::{ArrayData, BufferSpec};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit, UnionFields, UnionMode};
use rtdb_value::logical::{LogicalType, ScalarType};

use super::{FILE_MAGIC, FileWriter, supports, write_stream};
use crate::ipc::{
    ArrowFile, ArrowStream, FirstSchemaWriter, invalid, java_layout::JavaLayout, jvm_end_marker, undefined, write_file,
    write_options, write_stream_to,
};

/// The oracle the native stream writer must match byte for byte: arrow-rs's stream, decimal-patched and rewritten into the
/// reference's Java layout as it passes.
fn write_rewritten_stream_to(schema: &Schema, pages: &[RecordBatch], sink: Vec<u8>) -> rtdb_value::error::Result<Vec<u8>> {
    let decimal_schema = Arc::new(crate::ipc_decimal::DecimalSchema::new(schema)?);
    let sink = FirstSchemaWriter { inner: JavaLayout::new_stream(sink), schema: Arc::clone(&decimal_schema), pending: Vec::new(), expected: None, complete: false };
    let mut writer = arrow_ipc::writer::StreamWriter::try_new_with_options(sink, &decimal_schema.wire, write_options()?).map_err(invalid)?;
    for page in pages { decimal_schema.validate_batch(page)?; writer.write(page).map_err(invalid)?; }
    writer.finish().map_err(invalid)?;
    let mut sink = writer.into_inner().map_err(invalid)?;
    sink.flush().map_err(invalid)?;
    if !sink.complete { return Err(invalid("Arrow stream ended before its schema")); }
    let mut bytes = sink.inner.inner;
    let end = bytes.len();
    jvm_end_marker(&mut bytes, end)?;
    Ok(bytes)
}

/// The oracle the native file writer must match byte for byte: arrow-rs's stream, decimal-patched and rewritten into the
/// reference's Java file layout with footer and magic.
fn write_rewritten_file(schema: &Schema, pages: &[RecordBatch]) -> rtdb_value::error::Result<Vec<u8>> {
    let decimal_schema = Arc::new(crate::ipc_decimal::DecimalSchema::new(schema)?);
    let mut bytes = Vec::new();
    bytes.write_all(FILE_MAGIC).map_err(invalid)?;
    bytes.write_all(&[0; 2]).map_err(invalid)?;
    let layout = JavaLayout::new_file(bytes, 8);
    let first = FirstSchemaWriter { inner: layout, schema: Arc::clone(&decimal_schema), pending: Vec::new(), expected: None, complete: false };
    let mut writer = arrow_ipc::writer::StreamWriter::try_new_with_options(first, &decimal_schema.wire, write_options()?).map_err(invalid)?;
    for page in pages {
        decimal_schema.validate_batch(page)?;
        writer.write(&undefined::undefine(page)?).map_err(invalid)?;
    }
    writer.finish().map_err(invalid)?;
    let first = writer.into_inner().map_err(invalid)?;
    if !first.complete { return Err(invalid("Arrow file ended before its schema")); }
    let layout = first.inner;
    let footer = layout.file_footer().map_err(invalid)?;
    let mut sink = layout.inner;
    let end = sink.len();
    jvm_end_marker(&mut sink, end)?;
    sink.write_all(&footer).map_err(invalid)?;
    sink.write_all(&i32::try_from(footer.len()).map_err(invalid)?.to_le_bytes()).map_err(invalid)?;
    sink.write_all(FILE_MAGIC).map_err(invalid)?;
    Ok(sink)
}

/// xorshift64*, so that a failing case is reproducible from its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, bound: usize) -> usize { (self.next() % bound as u64) as usize }
    fn chance(&mut self, percent: u64) -> bool { self.next() % 100 < percent }
}

fn decimal_field(name: &str, precision: i32, scale: i32, bit_width: u16) -> Field {
    rtdb_columnar::to_field(name, &LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width })).unwrap()
}

fn leaf(rng: &mut Rng, name: String, nullable: bool) -> Field {
    let data_type = match rng.below(30) {
        0 => return Field::new(name, DataType::Null, true),
        1 => DataType::Boolean,
        2 => DataType::Int8,
        3 => DataType::Int16,
        4 => DataType::Int32,
        5 => DataType::Int64,
        6 => DataType::UInt8,
        7 => DataType::UInt16,
        8 => DataType::UInt32,
        9 => DataType::UInt64,
        10 => DataType::Float16,
        11 => DataType::Float32,
        12 => DataType::Float64,
        13 => DataType::Utf8,
        14 => DataType::LargeUtf8,
        15 => DataType::Binary,
        16 => DataType::LargeBinary,
        17 => DataType::FixedSizeBinary(16),
        18 => DataType::Date32,
        19 => DataType::Date64,
        20 => DataType::Time32([TimeUnit::Second, TimeUnit::Millisecond][rng.below(2)]),
        21 => DataType::Time64([TimeUnit::Microsecond, TimeUnit::Nanosecond][rng.below(2)]),
        22 => DataType::Timestamp(TimeUnit::Microsecond, [None, Some("UTC".into()), Some("".into()), Some("Europe/London".into())][rng.below(4)].clone()),
        23 => DataType::Duration([TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond][rng.below(4)]),
        24 => DataType::Interval([IntervalUnit::YearMonth, IntervalUnit::DayTime, IntervalUnit::MonthDayNano][rng.below(3)]),
        25 => DataType::Decimal32(7, 2),
        26 => DataType::Decimal64(15, -3),
        27 => DataType::Decimal128(38, 10),
        28 => DataType::Decimal256(76, 0),
        _ => {
            let (precision, scale, bit_width) = [(12, -400, 128), (4, -300, 64), (30, -200, 128), (70, -129, 256)][rng.below(4)];
            return decimal_field(&name, precision, scale, bit_width).with_nullable(nullable);
        }
    };
    Field::new(name, data_type, nullable)
}

fn field(rng: &mut Rng, name: String, depth: usize) -> Field {
    let nullable = rng.chance(60);
    let field = if depth < 3 && rng.chance(40) {
        let child = |rng: &mut Rng, name: &str| Arc::new(field(rng, name.to_owned(), depth + 1));
        let data_type = match rng.below(7) {
            0 => DataType::List(child(rng, "$data$")),
            1 => DataType::LargeList(child(rng, "$data$")),
            2 => DataType::FixedSizeList(child(rng, "$data$"), 1 + rng.below(3) as i32),
            3 => DataType::Struct((0..1 + rng.below(3)).map(|index| child(rng, &format!("f{index}"))).collect()),
            4 => {
                let key = Arc::new(Field::new("key", DataType::Utf8, false));
                let entries = Field::new("entries", DataType::Struct(vec![key, child(rng, "value")].into()), false);
                DataType::Map(Arc::new(entries), rng.chance(50))
            }
            mode => {
                let count = 1 + rng.below(3);
                let identity = rng.chance(50);
                let ids: Vec<i8> = (0..count as i8).map(|index| if identity { index } else { index * 3 + 1 }).collect();
                let fields: Vec<_> = (0..count).map(|index| child(rng, &format!("u{index}"))).collect();
                DataType::Union(UnionFields::try_new(ids, fields).unwrap(), if mode == 5 { UnionMode::Sparse } else { UnionMode::Dense })
            }
        };
        Field::new(name, data_type, nullable)
    } else {
        leaf(rng, name, nullable)
    };
    let mut metadata = field.metadata().clone();
    match rng.below(5) {
        0 => { metadata.insert("ARROW:extension:name".into(), "xt.uuid".into()); }
        1 => {
            metadata.insert("ARROW:extension:metadata".into(), "{}".into());
            metadata.insert("ARROW:extension:name".into(), "xt.tstz-range".into());
        }
        2 => {
            metadata.insert("zeta".into(), "1".into());
            metadata.insert("alpha".into(), "2".into());
            metadata.insert("ARROW:extension:name".into(), "xt.keyword".into());
        }
        _ => {}
    }
    field.with_metadata(metadata)
}

fn schema(rng: &mut Rng) -> Schema {
    let fields: Vec<_> = (0..rng.below(5)).map(|index| field(rng, format!("c{index}"), 0)).collect();
    let metadata = match rng.below(3) {
        0 => HashMap::from([("b".to_owned(), "2".to_owned()), ("a".to_owned(), "1".to_owned())]),
        _ => HashMap::new(),
    };
    Schema::new_with_metadata(fields, metadata)
}

fn bytes(rng: &mut Rng, length: usize) -> Buffer {
    Buffer::from((0..length).map(|_| rng.next() as u8).collect::<Vec<u8>>())
}

fn offsets<O: arrow_buffer::ArrowNativeType>(rng: &mut Rng, rows: usize, from: impl Fn(usize) -> O) -> (Buffer, usize) {
    let mut ends = vec![from(0)];
    let mut total = 0;
    for _ in 0..rows { total += rng.below(4); ends.push(from(total)); }
    (Buffer::from_vec(ends), total)
}

fn array(rng: &mut Rng, field: &Field, rows: usize) -> ArrayData {
    let data_type = field.data_type();
    let nulls = (field.is_nullable() && !matches!(data_type, DataType::Null | DataType::Union(..)) && rng.chance(50))
        .then(|| NullBuffer::from((0..rows).map(|_| !rng.chance(30)).collect::<Vec<bool>>()));
    let builder = ArrayData::builder(data_type.clone()).len(rows);
    let builder = match data_type {
        DataType::Null => return ArrayData::new_null(data_type, rows),
        DataType::Boolean => builder.add_buffer(bytes(rng, rows.div_ceil(8))),
        DataType::Utf8 | DataType::Binary => {
            let (offsets, total) = offsets(rng, rows, |end| end as i32);
            builder.add_buffer(offsets).add_buffer(Buffer::from(vec![b'x'; total]))
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let (offsets, total) = offsets(rng, rows, |end| end as i64);
            builder.add_buffer(offsets).add_buffer(Buffer::from(vec![b'y'; total]))
        }
        DataType::List(child) | DataType::Map(child, _) => {
            let (offsets, total) = offsets(rng, rows, |end| end as i32);
            builder.add_buffer(offsets).add_child_data(array(rng, child, total))
        }
        DataType::LargeList(child) => {
            let (offsets, total) = offsets(rng, rows, |end| end as i64);
            builder.add_buffer(offsets).add_child_data(array(rng, child, total))
        }
        DataType::FixedSizeList(child, size) => builder.add_child_data(array(rng, child, rows * *size as usize)),
        DataType::Struct(children) => children.iter().fold(builder, |builder, child| builder.add_child_data(array(rng, child, rows))),
        DataType::Union(children, mode) => {
            let ids: Vec<i8> = children.iter().map(|(id, _)| id).collect();
            let chosen: Vec<usize> = (0..rows).map(|_| rng.below(ids.len())).collect();
            let builder = builder.add_buffer(Buffer::from_vec(chosen.iter().map(|&index| ids[index]).collect::<Vec<i8>>()));
            match mode {
                UnionMode::Sparse => children.iter().fold(builder, |builder, (_, child)| builder.add_child_data(array(rng, child, rows))),
                UnionMode::Dense => {
                    let mut counts = vec![0i32; ids.len()];
                    let offsets: Vec<i32> = chosen.iter().map(|&index| { counts[index] += 1; counts[index] - 1 }).collect();
                    let builder = builder.add_buffer(Buffer::from_vec(offsets));
                    children.iter().zip(counts).fold(builder, |builder, ((_, child), count)| builder.add_child_data(array(rng, child, count as usize)))
                }
            }
        }
        _ => {
            let BufferSpec::FixedWidth { byte_width, .. } = arrow_data::layout(data_type).buffers[0] else { panic!("{data_type} is not fixed width") };
            builder.add_buffer(bytes(rng, rows * byte_width))
        }
    };
    builder.nulls(nulls).align_buffers(true).build().unwrap()
}

fn batch(rng: &mut Rng, schema: &Arc<Schema>, rows: usize) -> RecordBatch {
    let columns: Vec<ArrayRef> = schema.fields().iter().map(|field| make_array(array(rng, field, rows))).collect();
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows))).unwrap()
}

fn assert_same_stream(schema: &Schema, pages: &[RecordBatch], case: &str) {
    let expected = write_rewritten_stream_to(schema, pages, Vec::new()).unwrap();
    let actual = write_stream(schema, pages, Vec::new()).unwrap();
    assert!(actual == expected, "{case}: {} bytes against {}, first difference at {:?}\n{schema:#?}",
        actual.len(), expected.len(), actual.iter().zip(&expected).position(|(a, b)| a != b));
    assert_eq!(write_stream_to(schema, pages, Vec::new()).unwrap(), expected, "{case}");
}

fn assert_same_file(schema: &Schema, pages: &[RecordBatch], case: &str) {
    let expected = write_rewritten_file(schema, pages).unwrap();
    let actual = write_file(schema, pages).unwrap();
    assert!(actual == expected, "{case} (file): {} bytes against {}, first difference at {:?}\n{schema:#?}",
        actual.len(), expected.len(), actual.iter().zip(&expected).position(|(a, b)| a != b));
}

fn union_below_list(ty: &DataType, below_list: bool) -> bool {
    match ty {
        DataType::Union(fields, _) => below_list || fields.iter().any(|(_, field)| union_below_list(field.data_type(), below_list)),
        DataType::Struct(fields) => fields.iter().any(|field| union_below_list(field.data_type(), below_list)),
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => {
            union_below_list(field.data_type(), true)
        }
        _ => false,
    }
}

#[test]
fn native_streams_match_the_rewritten_arrow_rs_stream_byte_for_byte() {
    for seed in 1..=600u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let schema = Arc::new(schema(&mut rng));
        assert!(supports(&schema));
        let gather_slices = schema.fields().iter().any(|field| union_below_list(field.data_type(), false));
        let mut pages = Vec::new();
        for _ in 0..rng.below(4) {
            let rows = [0, 1, 1, 2, 7, 8, 9, 17][rng.below(8)];
            let page = batch(&mut rng, &schema, rows);
            let start = rng.below(rows + 1);
            let len = rng.below(rows - start + 1);
            let sliced = if gather_slices {
                // Arrow-rs 58.4.1 writes the full backing union buffers for a list's sliced child.
                let indices = arrow_array::UInt32Array::from_iter_values((start..start + len).map(|row| row as u32));
                let budget = rtdb_budget::memory::MemoryBudget::new(64 << 20);
                let res = budget.reserve(page.get_array_memory_size().max(1)).unwrap();
                let funded = rtdb_columnar::FundedBatch::admit_transport(page.clone(), res, None).unwrap();
                rtdb_columnar::kernel::take_batch(&funded, &indices, &budget).unwrap().as_record_batch().clone()
            } else {
                page.slice(start, len)
            };
            pages.push(page);
            pages.push(sliced);
        }
        let case = format!("seed {seed}");
        assert_same_stream(&schema, &pages, &case);
        assert_same_file(&schema, &pages, &case);
    }
}

#[test]
fn native_streams_match_for_log_shaped_schemas() {
    let mut rng = Rng(7);
    let put = Field::new("put-docs", DataType::Struct(vec![
        Arc::new(Field::new("documents", DataType::Union(UnionFields::try_new(vec![0], vec![
            Arc::new(Field::new("docs", DataType::List(Arc::new(Field::new("$data$", DataType::Struct(vec![
                Arc::new(Field::new("_id", DataType::Utf8, false).with_metadata(HashMap::from([("ARROW:extension:name".to_owned(), "xt.keyword".to_owned())]))),
                Arc::new(decimal_field("amount", 12, -400, 128).with_nullable(true)),
            ].into()), false))), true)),
        ]).unwrap(), UnionMode::Dense), false)),
        Arc::new(Field::new("_valid_from", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true)),
    ].into()), false);
    let sql = Field::new("sql", DataType::Struct(vec![
        Arc::new(Field::new("query", DataType::Utf8, false)),
        Arc::new(Field::new("args", DataType::Binary, true)),
    ].into()), false);
    let ops = Field::new("tx-ops", DataType::List(Arc::new(Field::new("$data$", DataType::Union(
        UnionFields::try_new(vec![0, 1], vec![Arc::new(put), Arc::new(sql)]).unwrap(), UnionMode::Dense,
    ), false))), false);
    let schema = Arc::new(Schema::new(vec![ops, Field::new("system-time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true)]));
    for rows in [0, 1, 3] {
        let pages: Vec<_> = (0..3).map(|_| batch(&mut rng, &schema, rows)).collect();
        let case = format!("{rows} rows");
        assert_same_stream(&schema, &pages, &case);
        assert_same_file(&schema, &pages, &case);
    }
    assert_same_stream(&schema, &[], "no pages");
    assert_same_file(&schema, &[], "no pages");
}

#[test]
fn native_streams_reject_what_the_rewritten_stream_rejects() {
    let declared = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let other = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let page = batch(&mut Rng(3), &other, 2);
    let reserved = Schema::new_with_metadata(vec![Field::new("v", DataType::Int64, true)],
        HashMap::from([(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY.to_owned(), "-400".to_owned())]));
    let misplaced = Schema::new(vec![Field::new("v", DataType::Int64, true)
        .with_metadata(HashMap::from([(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY.to_owned(), "-400".to_owned())]))]);
    for (schema, pages) in [(declared.as_ref(), vec![page]), (&reserved, vec![]), (&misplaced, vec![])] {
        let expected = write_rewritten_stream_to(schema, &pages, Vec::new()).unwrap_err();
        let actual = write_stream_to(schema, &pages, Vec::new()).unwrap_err();
        assert_eq!((actual.code, actual.message), (expected.code, expected.message));
        let expected_file = write_rewritten_file(schema, &pages).unwrap_err();
        let actual_file = write_file(schema, &pages).unwrap_err();
        assert_eq!((actual_file.code, actual_file.message), (expected_file.code, expected_file.message));
    }
}

#[test]
fn java_layout_ipc_clears_sliced_boolean_and_validity_tail_bits() {
    use arrow_array::BooleanArray;
    use arrow_buffer::BooleanBuffer;

    let source = BooleanArray::new(
        BooleanBuffer::new(Buffer::from(vec![0x00u8, 0x96, 0xfd]), 0, 24),
        Some(NullBuffer::new(BooleanBuffer::new(Buffer::from(vec![0xffu8, 0xe7, 0xfb]), 0, 24))),
    );
    let expected = BooleanArray::new(
        BooleanBuffer::new(Buffer::from(vec![0x96u8, 0x05]), 0, 11),
        Some(NullBuffer::new(BooleanBuffer::new(Buffer::from(vec![0xe7u8, 0x03]), 0, 11))),
    );
    let sliced = RecordBatch::try_from_iter([("bits", Arc::new(source) as ArrayRef)]).unwrap().slice(8, 11);
    let expected = RecordBatch::try_from_iter([("bits", Arc::new(expected) as ArrayRef)]).unwrap();
    let schema = expected.schema_ref();

    let stream = write_stream_to(schema, [&sliced], Vec::new()).unwrap();
    assert_eq!(stream, write_rewritten_stream_to(schema, std::slice::from_ref(&sliced), Vec::new()).unwrap());
    assert_eq!(stream, write_stream_to(schema, [&expected], Vec::new()).unwrap());
    let mut position = 0;
    crate::ipc::stream_message(&stream, &mut position).unwrap().unwrap();
    let frame = crate::ipc::stream_message(&stream, &mut position).unwrap().unwrap();
    let buffers = frame.message.header_as_record_batch().unwrap().buffers().unwrap();
    assert_eq!(buffers.len(), 2);
    let body = &stream[frame.body];
    for (buffer, expected) in buffers.iter().zip([[0xe7u8, 0x03], [0x96, 0x05]]) {
        let start = buffer.offset() as usize;
        let end = start + buffer.length() as usize;
        assert_eq!(body[start..end], expected);
    }
    let mut decoded = ArrowStream::open(stream.into(), None).unwrap();
    assert_eq!(decoded.next().unwrap().unwrap(), expected);
    assert!(decoded.next().is_none());

    let file = write_file(schema, std::slice::from_ref(&sliced)).unwrap();
    assert_eq!(file, write_file(schema, std::slice::from_ref(&expected)).unwrap());
    let mut decoded = ArrowFile::open(file.into(), None).unwrap();
    assert_eq!(decoded.read_page(0).unwrap(), expected);
}

#[test]
fn stream_and_file_writers_preserve_union_rows_in_sliced_lists() {
    use arrow_array::{Int64Array, ListArray, StringArray, UnionArray, cast::AsArray};
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};

    let fields = UnionFields::try_new([9, 2], [
        Field::new("integer", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let (offsets, integers, strings) = match mode {
            UnionMode::Dense => (Some(ScalarBuffer::from(vec![0, 1, 0, 2, 1])),
                vec![10, 11, 20], vec!["selected", "tail"]),
            UnionMode::Sparse => (None, vec![10, 11, -1, 20, -1],
                vec!["unused", "unused", "selected", "unused", "tail"]),
        };
        let union = UnionArray::try_new(fields.clone(), ScalarBuffer::from(vec![9, 9, 2, 9, 2]), offsets,
            vec![Arc::new(Int64Array::from(integers)), Arc::new(StringArray::from(strings))]).unwrap();
        let lists = ListArray::new(
            Arc::new(Field::new("item", union.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 2, 4, 5].into()),
            Arc::new(union),
            None,
        );
        let page = RecordBatch::try_from_iter([("items", Arc::new(lists) as ArrayRef)]).unwrap().slice(1, 1);

        let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
        let (_, mut stream_pages) = crate::ipc::read_stream(bytes.into()).unwrap();
        let bytes = write_file(page.schema_ref(), std::slice::from_ref(&page)).unwrap();
        let file_page = ArrowFile::from_buffer(Buffer::from_vec(bytes), None).unwrap().read_page(0).unwrap();
        let bytes = crate::ipc::write_arrow_stream(page.schema_ref(), std::slice::from_ref(&page),
            arrow_ipc::writer::IpcWriteOptions::default()).unwrap();
        let (_, mut standard_pages) = crate::ipc::read_stream(bytes.into()).unwrap();
        let encoder = crate::ipc::RowStreamEncoder::new(page.schema_ref()).unwrap();
        let mut bytes = encoder.schema_frame().to_vec();
        bytes.extend(encoder.encode(&page).unwrap());
        bytes.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
        let (_, mut row_pages) = crate::ipc::read_stream(bytes.into()).unwrap();
        for actual in [stream_pages.pop().unwrap(), file_page, standard_pages.pop().unwrap(), row_pages.pop().unwrap()] {
            let union = actual.column(0).as_list::<i32>().value(0);
            let union = union.as_any().downcast_ref::<UnionArray>().unwrap();
            assert_eq!(union.type_ids().as_ref(), &[2, 9]);
            assert_eq!(union.value(0).as_string::<i32>().value(0), "selected");
            assert_eq!(union.value(1).as_primitive::<arrow_array::types::Int64Type>().value(0), 20);
            if mode == UnionMode::Sparse {
                assert_eq!(union.child(2).len(), 2);
                assert_eq!(union.child(9).len(), 2);
            }
        }
    }
}

/// XTDB never writes dictionary, view, list-view or run-end columns, so a stream holding them is written in the plain layout
/// with the same values: the bytes a plain page of those values gives, which XTDB reads.
#[test]
fn layouts_xtdb_does_not_write_are_written_in_their_plain_layout() {
    use arrow_array::{
        BinaryArray, DictionaryArray, Int32Array, Int64Array, ListArray, ListViewArray, RunArray, StringArray, StringViewArray, StructArray,
        types::Int32Type,
    };
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};

    let keys = Int32Array::from(vec![Some(1), None, Some(0), Some(1)]);
    let dictionary = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(StringArray::from(vec!["a", "b"]))).unwrap();
    let views = StringViewArray::from(vec![Some("a string longer than twelve bytes"), Some("b"), None, Some("c")]);
    let view_struct = StructArray::from(vec![(Arc::new(Field::new("v", DataType::Utf8View, true)), Arc::new(views) as ArrayRef)]);
    let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1, 4]), &Int64Array::from(vec![Some(7), None])).unwrap();
    let item = Arc::new(Field::new("$data$", DataType::Int64, true));
    let list_view = ListViewArray::try_new(Arc::clone(&item), ScalarBuffer::from(vec![2, 0, 0, 1]), ScalarBuffer::from(vec![1, 2, 0, 1]),
        Arc::new(Int64Array::from(vec![10, 11, 12])), Some(vec![true, true, false, true].into())).unwrap();
    let binary_views = arrow_array::BinaryViewArray::from(vec![Some(&b"x"[..]), None, Some(&b"yz"[..]), Some(&b""[..])]);
    let encoded: Vec<ArrayRef> = vec![Arc::new(dictionary), Arc::new(view_struct), Arc::new(runs), Arc::new(list_view), Arc::new(binary_views)];
    let schema = Arc::new(Schema::new(encoded.iter().enumerate()
        .map(|(index, column)| Field::new(format!("c{index}"), column.data_type().clone(), index != 2)).collect::<Vec<_>>()));
    let page = RecordBatch::try_new(Arc::clone(&schema), encoded).unwrap();
    assert!(!supports(&schema));

    let plain_columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("b"), None, Some("a"), Some("b")])),
        Arc::new(StructArray::from(vec![(Arc::new(Field::new("v", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("a string longer than twelve bytes"), Some("b"), None, Some("c")])) as ArrayRef)])),
        Arc::new(Int64Array::from(vec![Some(7), None, None, None])),
        Arc::new(ListArray::try_new(item, OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3, 3, 4])),
            Arc::new(Int64Array::from(vec![12, 10, 11, 11])), Some(vec![true, true, false, true].into())).unwrap()),
        Arc::new(BinaryArray::from(vec![Some(&b"x"[..]), None, Some(&b"yz"[..]), Some(&b""[..])])),
    ];
    let plain_schema = Arc::new(Schema::new(plain_columns.iter().enumerate()
        .map(|(index, column)| Field::new(format!("c{index}"), column.data_type().clone(), true)).collect::<Vec<_>>()));
    let plain = RecordBatch::try_new(Arc::clone(&plain_schema), plain_columns).unwrap();
    assert!(supports(&plain_schema));

    let written = write_stream_to(&schema, [&page, &page.slice(1, 2)], Vec::new()).unwrap();
    assert_eq!(written, write_stream(&plain_schema, [&plain, &plain.slice(1, 2)], Vec::new()).unwrap());
    let read = ArrowStream::open(written.into(), None).unwrap().collect::<rtdb_value::error::Result<Vec<_>>>().unwrap();
    assert_eq!(read.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [4, 2]);
    assert_eq!(write_stream_to(&schema, &[], Vec::new()).unwrap(), write_stream(&plain_schema, &[], Vec::new()).unwrap());
}

#[test]
fn plain_stream_preserves_null_dictionary_values_with_required_keys() {
    use arrow_array::{DictionaryArray, Int8Array, StringArray, cast::AsArray, types::Int8Type};

    let keys = Int8Array::from(vec![0]);
    let present = Arc::new(DictionaryArray::<Int8Type>::try_new(keys.clone(), Arc::new(StringArray::from(vec!["value"]))).unwrap());
    let absent = Arc::new(DictionaryArray::<Int8Type>::try_new(keys, Arc::new(StringArray::from(vec![None::<&str>]))).unwrap());
    let field = Field::new("v", present.data_type().clone(), false)
        .with_metadata([("unit".into(), "name".into())].into());
    let schema = Arc::new(Schema::new(vec![field]));
    let first = RecordBatch::try_new(Arc::clone(&schema), vec![present]).unwrap();
    let second = RecordBatch::try_new(Arc::clone(&schema), vec![absent]).unwrap();

    let encoded = write_stream_to(&schema, [&first, &second], Vec::new()).unwrap();
    let (decoded, pages) = crate::ipc::read_stream(encoded.into()).unwrap();

    assert_eq!(decoded.field(0), &schema.field(0).clone().with_data_type(DataType::Utf8).with_nullable(true));
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("value")]);
    assert_eq!(pages[1].column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [None]);
}

#[test]
fn plain_stream_preserves_null_dictionary_keys_into_unions() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, StringArray, UnionArray,
        cast::AsArray, types::{Int8Type, Int16Type, Int64Type}};

    let legs = UnionFields::try_new([14, 9, 3, 6], [
        Field::new("undefined", DataType::Null, false),
        Field::new("number", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("null", DataType::Null, true),
    ]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let (offsets, integers, strings) = match mode {
            UnionMode::Dense => (Some(vec![0, 0, 0, 0].into()), vec![42], vec!["selected"]),
            UnionMode::Sparse => (None, vec![42, 43, 44, 45], vec!["unused-a", "selected", "unused-b", "unused-c"]),
        };
        let null_rows = integers.len();
        let values = UnionArray::try_new(legs.clone(), vec![9, 3, 6, 14].into(), offsets, vec![
            Arc::new(NullArray::new(null_rows)), Arc::new(Int64Array::from(integers)),
            Arc::new(StringArray::from(strings)), Arc::new(NullArray::new(null_rows)),
        ]).unwrap();
        let absent = DictionaryArray::<Int8Type>::try_new(
            Int8Array::new(vec![-1; 6].into(), Some(NullBuffer::new_null(6))), Arc::new(values.slice(0, 0)),
        ).unwrap();
        let validity = NullBuffer::from(vec![true, false, true, false, true, true]);
        let direct_keys = Int8Array::new(vec![1, 0, 2, 1, 0, 3].into(), Some(validity.clone()));
        let run_keys = Int8Array::new(vec![1, 0, 3, 1, 0, 4].into(), Some(validity));
        let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 3, 4, 5]), &values).unwrap();
        let direct = DictionaryArray::<Int8Type>::try_new(direct_keys, Arc::new(values)).unwrap();
        let run = DictionaryArray::<Int8Type>::try_new(run_keys, Arc::new(runs)).unwrap();
        let page = RecordBatch::try_from_iter([
            ("direct", Arc::new(direct) as ArrayRef), ("run", Arc::new(run) as ArrayRef), ("absent", Arc::new(absent) as ArrayRef),
        ]).unwrap();

        let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
        let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();

        for column in &decoded[0].columns()[..2] {
            let output = column.as_union();
            assert_eq!(output.type_ids().as_ref(), &[3, 6, 6, 6, 9, 14]);
            assert_eq!(output.logical_nulls().unwrap().iter().collect::<Vec<_>>(), [true, false, false, false, true, false]);
            let DataType::Union(legs, output_mode) = output.data_type() else { unreachable!() };
            assert_eq!(*output_mode, mode);
            assert_eq!(legs[0].1.name(), "undefined");
            assert!(!legs[0].1.is_nullable());
            assert_eq!(output.value(0).as_string::<i32>().value(0), "selected");
            assert_eq!(output.value(4).as_primitive::<Int64Type>().value(0), 42);
        }
        let absent = decoded[0].column(2).as_union();
        assert_eq!(absent.type_ids().as_ref(), &[6; 6]);
        assert_eq!(absent.logical_null_count(), 6);
    }
}

#[test]
fn plain_stream_uses_nullable_typed_union_children_for_missing_dictionary_keys() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, StringArray, UnionArray,
        cast::AsArray, types::{Int8Type, Int16Type, Int64Type}};

    let legs = UnionFields::try_new([14, 9, 3], [
        Field::new("undefined", DataType::Null, false),
        Field::new("number", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true).with_metadata([("source".into(), "text".into())].into()),
    ]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let (offsets, integers, strings) = match mode {
            UnionMode::Dense => (Some(vec![0, 0, 1, 0].into()), vec![42], vec![Some("selected"), None]),
            UnionMode::Sparse => (None, vec![42, 43, 44, 45], vec![Some("unused-a"), Some("selected"), None, Some("unused-b")]),
        };
        let values = UnionArray::try_new(legs.clone(), vec![9, 3, 3, 14].into(), offsets, vec![
            Arc::new(NullArray::new(integers.len())), Arc::new(Int64Array::from(integers)), Arc::new(StringArray::from(strings)),
        ]).unwrap();
        let absent = DictionaryArray::<Int8Type>::try_new(
            Int8Array::new(vec![-1; 6].into(), Some(NullBuffer::new_null(6))), Arc::new(values.slice(0, 0)),
        ).unwrap();
        let validity = NullBuffer::from(vec![true, false, true, false, true, true]);
        let direct_keys = Int8Array::new(vec![1, 0, 2, 1, 0, 3].into(), Some(validity.clone()));
        let run_keys = Int8Array::new(vec![1, 0, 3, 1, 0, 4].into(), Some(validity));
        let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 3, 4, 5]), &values).unwrap();
        let direct = DictionaryArray::<Int8Type>::try_new(direct_keys, Arc::new(values)).unwrap();
        let run = DictionaryArray::<Int8Type>::try_new(run_keys, Arc::new(runs)).unwrap();
        let page = RecordBatch::try_from_iter([
            ("direct", Arc::new(direct) as ArrayRef), ("run", Arc::new(run) as ArrayRef), ("absent", Arc::new(absent) as ArrayRef),
        ]).unwrap();

        let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
        let (schema, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();

        for column in &decoded[0].columns()[..2] {
            let output = column.as_union();
            assert_eq!(output.type_ids().as_ref(), &[3, 3, 3, 3, 9, 14]);
            assert_eq!(output.logical_nulls().unwrap().iter().collect::<Vec<_>>(), [true, false, false, false, true, false]);
            assert_eq!(output.value(0).as_string::<i32>().value(0), "selected");
            assert_eq!(output.value(4).as_primitive::<Int64Type>().value(0), 42);
            assert!(output.value(1).as_string::<i32>().is_null(0));
            assert!(output.value(3).as_string::<i32>().is_null(0));
        }
        let absent = decoded[0].column(2).as_union();
        assert_eq!(absent.type_ids().as_ref(), &[3; 6]);
        assert_eq!(absent.logical_null_count(), 6);
        for field in schema.fields() {
            assert_eq!(field.data_type(), &DataType::Union(legs.clone(), mode));
        }
    }
}

#[test]
fn plain_stream_widens_a_dictionary_union_child_for_all_pages() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, StringArray, StructArray,
        UnionArray, cast::AsArray, types::{Int8Type, Int16Type, Int64Type}};

    let metadata = [("origin".into(), "required".into())].into();
    let legs = UnionFields::try_new([14, 9, 3], [
        Field::new("undefined", DataType::Null, false),
        Field::new("number", DataType::Int64, false).with_metadata(metadata),
        Field::new("text", DataType::Utf8, false),
    ]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let (offsets, integers, strings) = match mode {
            UnionMode::Dense => (Some(vec![0, 0, 0].into()), vec![42], vec!["selected"]),
            UnionMode::Sparse => (None, vec![42, 43, 44], vec!["unused-a", "selected", "unused-b"]),
        };
        let values = UnionArray::try_new(legs.clone(), vec![9, 3, 14].into(), offsets, vec![
            Arc::new(NullArray::new(integers.len())), Arc::new(Int64Array::from(integers)), Arc::new(StringArray::from(strings)),
        ]).unwrap();
        let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 2, 3]), &values).unwrap();
        let dict = |values: &DataType| DataType::Dictionary(Box::new(DataType::Int8), Box::new(values.clone()));
        let nested_fields = vec![Field::new("required", dict(values.data_type()), false)].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("direct", dict(values.data_type()), true),
            Field::new("run", dict(runs.data_type()), true),
            Field::new("masked", DataType::Struct(nested_fields), true),
        ]));
        let DataType::Struct(nested_fields) = schema.field(2).data_type() else { unreachable!() };
        let pages = [true, false].map(|present| {
            let validity = Some(NullBuffer::from(vec![true, present, true]));
            let keys = Int8Array::new(vec![1, 0, 2].into(), validity.clone());
            let direct = Arc::new(DictionaryArray::<Int8Type>::try_new(keys.clone(), Arc::new(values.clone())).unwrap());
            let run = Arc::new(DictionaryArray::<Int8Type>::try_new(keys, Arc::new(runs.clone())).unwrap());
            let parent_validity = Some(NullBuffer::from(vec![true, present, false]));
            let nested = StructArray::try_new(nested_fields.clone(), vec![Arc::clone(&direct) as ArrayRef], parent_validity).unwrap();
            RecordBatch::try_new(Arc::clone(&schema), vec![direct, run, Arc::new(nested)]).unwrap()
        });

        let bytes = write_stream_to(&schema, pages.iter(), Vec::new()).unwrap();
        let schema = crate::ipc::read_schema_message(&bytes).unwrap();
        let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
        let expected: UnionFields = legs.iter().map(|(id, field)| (id, Arc::new(field.as_ref().clone().with_nullable(id == 9)))).collect();
        let expected = DataType::Union(expected, mode);
        assert_eq!(schema.field(0).data_type(), &expected);
        assert_eq!(schema.field(1).data_type(), &expected);
        let DataType::Struct(nested) = schema.field(2).data_type() else { unreachable!() };
        assert_eq!(nested[0].data_type(), &expected);
        assert!(!nested[0].is_nullable());
        assert_eq!(decoded.len(), 2);
        for (page, present) in decoded.iter().zip([true, false]) {
            let nested = page.column(2).as_struct();
            assert_eq!(nested.is_valid(1), present);
            for (position, column) in [page.column(0), page.column(1), nested.column(0)].into_iter().enumerate() {
                let output = column.as_union();
                assert_eq!(output.type_id(0), 3);
                assert_eq!(output.value(0).as_string::<i32>().value(0), "selected");
                if position < 2 { assert_eq!(output.type_id(2), 14); }
                if position == 2 && !present { continue; }
                assert_eq!(output.type_id(1), 9);
                let number = output.value(1);
                let number = number.as_primitive::<Int64Type>();
                if present { assert_eq!(number.value(0), 42); } else { assert!(number.is_null(0)); }
            }
        }
    }
}

#[test]
fn plain_stream_adds_a_distinct_null_leg_to_dictionary_unions_with_only_undefined_children() {
    use arrow_array::{DictionaryArray, Int8Array, NullArray, UnionArray, cast::AsArray, types::Int8Type};

    let legs = UnionFields::try_new([14], [Field::new("null", DataType::Null, false)]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let offsets = (mode == UnionMode::Dense).then(|| vec![0].into());
        let values = UnionArray::try_new(legs.clone(), vec![14].into(), offsets, vec![Arc::new(NullArray::new(1))]).unwrap();
        let dictionary = DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![Some(0), None]), Arc::new(values)).unwrap();
        let page = RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap();
        let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
        let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
        let output = decoded[0].column(0).as_union();
        assert_eq!(output.type_ids().as_ref(), &[14, 0]);
        let DataType::Union(legs, output_mode) = output.data_type() else { unreachable!() };
        assert_eq!(*output_mode, mode);
        assert_eq!(legs[0].1.name(), "null");
        assert!(!legs[0].1.is_nullable());
        assert_eq!(legs[1].1.name(), "null_1");
        assert!(legs[1].1.is_nullable());
    }
}

#[test]
fn plain_stream_converts_only_reached_union_children_dense() {
    use arrow_array::{Int64Array, UnionArray, cast::AsArray, types::Int64Type};

    let encoded = saturated_undefined_union_dictionary(vec![None, Some(0), None, Some(1), None]);
    let plain = Arc::new(Int64Array::from(vec![42, 99])) as ArrayRef;
    let fields = UnionFields::try_new([7, 5], [
        Field::new("encoded", encoded.data_type().clone(), false),
        Field::new("number", DataType::Int64, false),
    ]).unwrap();
    let union = UnionArray::try_new(fields, vec![5, 7, 7, 7, 5].into(), Some(vec![0, 3, 3, 1, 1].into()),
        vec![encoded, Arc::clone(&plain)]).unwrap();
    union.to_data().validate_full().unwrap();
    let unreached = union.slice(0, 1);
    let page = RecordBatch::try_from_iter([("value", Arc::new(union) as ArrayRef)]).unwrap();
    let later = RecordBatch::try_new(page.schema(), vec![Arc::new(unreached)]).unwrap();
    let plain_schema = Arc::new(crate::ipc::plain_layout::plain_schema(page.schema_ref()));
    let converted = crate::ipc::plain_layout::plain_page(&plain_schema, &page).unwrap();
    let converted_values = converted.column(0).as_union().child(5).as_primitive::<Int64Type>().values();
    assert_eq!(converted_values.as_ptr(), plain.as_primitive::<Int64Type>().values().as_ptr());

    let bytes = write_stream_to(page.schema_ref(), [&page, &later], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let out = decoded[0].column(0).as_union();
    assert_eq!(out.type_ids().as_ref(), &[5, 7, 7, 7, 5]);
    assert_eq!(out.offsets().unwrap().as_ref(), &[0, 0, 0, 1, 1]);
    assert_eq!(out.child(5).as_primitive::<Int64Type>().values().as_ref(), &[42, 99]);
    assert_eq!(out.child(7).as_union().type_ids().as_ref(), &[i8::MAX, i8::MAX - 1]);
    let out = decoded[1].column(0).as_union();
    assert_eq!(out.type_ids().as_ref(), &[5]);
    assert!(out.child(7).is_empty());
}

#[test]
fn plain_stream_converts_only_reached_union_children_sparse() {
    use arrow_array::{DictionaryArray, Int8Array, NullArray, UnionArray, cast::AsArray, types::Int8Type};

    let encoded = saturated_undefined_union_dictionary(vec![None, Some(0), None, Some(1), None]);
    let fields = UnionFields::try_new([7, 5], [
        Field::new("encoded", encoded.data_type().clone(), false),
        Field::new("null", DataType::Null, true),
    ]).unwrap();
    let values = Arc::new(UnionArray::try_new(fields, vec![5, 7, 5, 7, 5].into(), None,
        vec![encoded, Arc::new(NullArray::new(5))]).unwrap());
    let keys = Int8Array::from(vec![Some(0), None, Some(3), Some(2), Some(1)]);
    let wrapped = DictionaryArray::<Int8Type>::try_new(keys, Arc::clone(&values) as ArrayRef).unwrap();
    let absent = DictionaryArray::<Int8Type>::try_new(Int8Array::new_null(5), Arc::new(values.slice(0, 0))).unwrap();
    let page = RecordBatch::try_from_iter([
        ("direct", values as ArrayRef), ("wrapped", Arc::new(wrapped)), ("absent", Arc::new(absent)),
    ]).unwrap();
    for column in page.columns() { column.to_data().validate_full().unwrap(); }

    let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    for (column, (tags, reached)) in decoded[0].columns().iter().zip([
        ([5, 7, 5, 7, 5], &[i8::MAX - 1, i8::MAX][..]),
        ([5, 5, 7, 5, 7], &[i8::MAX, i8::MAX - 1][..]),
        ([5; 5], &[][..]),
    ]) {
        let out = column.as_union();
        assert_eq!(out.type_ids().as_ref(), &tags);
        let nested = out.child(7).as_union();
        assert_eq!(nested.len(), tags.len());
        let DataType::Union(fields, UnionMode::Dense) = nested.data_type() else { unreachable!() };
        assert_eq!(fields.len(), 128);
        assert!(fields.iter().all(|(_, field)| !field.is_nullable()));
        let active = tags.iter().enumerate().filter(|(_, tag)| **tag == 7)
            .map(|(row, _)| nested.type_id(row)).collect::<Vec<_>>();
        assert_eq!(active.as_slice(), reached);
    }
}

fn saturated_undefined_union_dictionary(keys: Vec<Option<i8>>) -> ArrayRef {
    use arrow_array::{DictionaryArray, Int8Array, NullArray, UnionArray, types::Int8Type};

    let ids = 0..=i8::MAX;
    let fields = UnionFields::try_new(ids.clone(), ids.clone().map(|id| Field::new(id.to_string(), DataType::Null, false))).unwrap();
    let children = ids.map(|id| Arc::new(NullArray::new(usize::from(id >= i8::MAX - 1))) as ArrayRef).collect();
    let values = UnionArray::try_new(fields, vec![i8::MAX - 1, i8::MAX].into(), Some(vec![0, 0].into()), children).unwrap();
    Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(keys), Arc::new(values)).unwrap())
}

#[test]
fn plain_stream_pads_inactive_union_children_for_missing_sparse_dictionary_keys() {
    use arrow_array::{DictionaryArray, Int8Array, Int64Array, NullArray, UnionArray, cast::AsArray, types::{Int8Type, Int64Type}};

    let inner_fields = UnionFields::try_new([9, 12], [
        Field::new("first", DataType::Int64, false),
        Field::new("second", DataType::Int64, false),
    ]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let (offsets, first, second) = match mode {
            UnionMode::Dense => (Some(vec![0, 0].into()), vec![42], vec![93]),
            UnionMode::Sparse => (None, vec![42, 11], vec![22, 93]),
        };
        let nested = UnionArray::try_new(inner_fields.clone(), vec![9, 12].into(), offsets, vec![
            Arc::new(Int64Array::from(first)), Arc::new(Int64Array::from(second)),
        ]).unwrap();
        let outer_fields = UnionFields::try_new([7, 5], [
            Field::new("nested", nested.data_type().clone(), false),
            Field::new("null", DataType::Null, true),
        ]).unwrap();
        let values = UnionArray::try_new(outer_fields, vec![7, 7].into(), None,
            vec![Arc::new(nested), Arc::new(NullArray::new(2))]).unwrap();
        let mixed_keys = Int8Array::new(vec![1, -1, 0].into(), Some(NullBuffer::from(vec![true, false, true])));
        let mixed = DictionaryArray::<Int8Type>::try_new(mixed_keys, Arc::new(values.clone())).unwrap();
        let absent_keys = Int8Array::new(vec![-1; 3].into(), Some(NullBuffer::new_null(3)));
        let empty_values = values.slice(0, 0);
        let absent = DictionaryArray::<Int8Type>::try_new(absent_keys, Arc::new(empty_values)).unwrap();
        let page = RecordBatch::try_from_iter([("mixed", Arc::new(mixed) as ArrayRef), ("absent", Arc::new(absent) as ArrayRef)]).unwrap();

        let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
        let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
        let mixed = decoded[0].column(0).as_union();
        let absent = decoded[0].column(1).as_union();
        assert_eq!(mixed.type_ids().as_ref(), &[7, 5, 7]);
        assert_eq!(mixed.logical_null_count(), 1);
        assert_eq!(absent.type_ids().as_ref(), &[5; 3]);
        assert_eq!(absent.logical_null_count(), 3);
        let expected = DataType::Union(inner_fields.clone(), mode);
        let mixed_nested = mixed.child(7).as_union();
        assert_eq!(mixed_nested.data_type(), &expected);
        assert_eq!(mixed_nested.type_ids().as_ref(), &[12, 9, 9]);
        assert_eq!(mixed_nested.value(0).as_primitive::<Int64Type>().value(0), 93);
        assert_eq!(mixed_nested.value(2).as_primitive::<Int64Type>().value(0), 42);
        let absent_nested = absent.child(7).as_union();
        assert_eq!(absent_nested.data_type(), &expected);
        assert_eq!(absent_nested.type_ids().as_ref(), &[9; 3]);
    }
}

#[test]
fn plain_stream_refuses_missing_dictionary_keys_when_no_union_tag_can_represent_null() {
    use arrow_array::{DictionaryArray, Int8Array, NullArray, UnionArray, cast::AsArray, types::Int8Type};

    let ids = 0..=i8::MAX;
    let legs = UnionFields::try_new(ids.clone(), ids.clone().map(|id| Field::new(id.to_string(), DataType::Null, false))).unwrap();
    let children = ids.map(|id| Arc::new(NullArray::new(usize::from(id == i8::MAX))) as ArrayRef).collect();
    let values = Arc::new(UnionArray::try_new(legs, vec![i8::MAX].into(), Some(vec![0].into()), children).unwrap());
    let pages = [Some(0), None].map(|key| {
        let dictionary = DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![key]), Arc::clone(&values) as ArrayRef).unwrap();
        RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap()
    });
    let bytes = write_stream_to(pages[0].schema_ref(), [&pages[0]], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    assert_eq!(decoded[0].column(0).as_union().type_ids().as_ref(), &[i8::MAX]);

    let error = write_stream_to(pages[1].schema_ref(), [&pages[1]], Vec::new()).unwrap_err();
    assert!(error.to_string().contains("no nullable child or free type ID"));
}

#[test]
fn plain_stream_skips_a_nested_dictionary_without_a_null_representation() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, UnionArray,
        cast::AsArray, types::{Int8Type, Int16Type, Int64Type}};

    for nested_nullable_null in [false, true] {
        let ids = 0..=i8::MAX;
        let nested_fields = UnionFields::try_new(ids.clone(), ids.clone().map(|id| {
            Field::new(id.to_string(), DataType::Null, nested_nullable_null && id == 5)
        })).unwrap();
        let nested_children = ids.map(|id| Arc::new(NullArray::new(usize::from(id == i8::MAX))) as ArrayRef).collect();
        let nested_values = Arc::new(UnionArray::try_new(nested_fields, vec![i8::MAX].into(), Some(vec![0].into()), nested_children).unwrap());
        let nested = Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0]), nested_values).unwrap());
        let inactive = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int64Array::from(vec![7])).unwrap();
        let fields = UnionFields::try_new([9, 10, 11], [
            Field::new("nested", nested.data_type().clone(), false),
            Field::new("number", DataType::Int64, false),
            Field::new("inactive", inactive.data_type().clone(), false),
        ]).unwrap();
        let values = Arc::new(UnionArray::try_new(fields, vec![9, 10].into(), Some(vec![0, 0].into()), vec![
            nested, Arc::new(Int64Array::from(vec![42])), Arc::new(inactive),
        ]).unwrap()) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Dictionary(
            Box::new(DataType::Int8), Box::new(values.data_type().clone()),
        ), true)]));
        let pages = [Some(0), None].map(|key| {
            let keys = Int8Array::from(vec![key, Some(1)]);
            let dictionary = DictionaryArray::<Int8Type>::try_new(keys, Arc::clone(&values)).unwrap();
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(dictionary)]).unwrap()
        });
        let bytes = write_stream_to(&schema, pages.iter(), Vec::new()).unwrap();
        let schema = crate::ipc::read_schema_message(&bytes).unwrap();
        let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
        let DataType::Union(fields, _) = schema.field(0).data_type() else { unreachable!() };
        assert_eq!(fields[0].1.is_nullable(), nested_nullable_null);
        assert_ne!(fields[1].1.is_nullable(), nested_nullable_null);

        let present = decoded[0].column(0).as_union();
        assert_eq!(present.type_ids().as_ref(), &[9, 10]);
        assert_eq!(present.value(0).as_union().type_id(0), i8::MAX);
        let absent = decoded[1].column(0).as_union();
        if nested_nullable_null {
            assert_eq!(absent.type_ids().as_ref(), &[9, 10]);
            assert_eq!(absent.value(0).as_union().type_id(0), 5);
        } else {
            assert_eq!(absent.type_ids().as_ref(), &[10, 10]);
            assert!(absent.value(0).is_null(0));
        }
        assert_eq!(absent.value(1).as_primitive::<Int64Type>().value(0), 42);
    }
}

#[test]
fn plain_stream_flattens_dictionaries_only_in_reached_nested_rows() {
    use arrow_array::{DictionaryArray, FixedSizeListArray, Int8Array, Int32Array, LargeListArray, ListArray, MapArray,
        NullArray, StructArray, UnionArray, cast::AsArray, types::{Int8Type, Int32Type}};
    use arrow_buffer::OffsetBuffer;

    let ids = 0..=i8::MAX;
    let legs = UnionFields::try_new(ids.clone(), ids.clone().map(|id| Field::new(id.to_string(), DataType::Null, false))).unwrap();
    let children = ids.map(|id| Arc::new(NullArray::new(usize::from(id == 127 || id == 13))) as ArrayRef).collect();
    let union = Arc::new(UnionArray::try_new(legs, vec![127, 13].into(), Some(vec![0, 0].into()), children).unwrap()) as ArrayRef;
    let dictionary = |keys: &[Option<i8>]| {
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(keys.to_vec()), Arc::clone(&union)).unwrap()) as ArrayRef
    };
    let validity = Some(NullBuffer::from(vec![true, false, true]));
    let struct_values = dictionary(&[Some(0), None, Some(1)]);
    let metadata = [("origin".into(), "dictionary".into())].into();
    let field = Arc::new(Field::new("value", struct_values.data_type().clone(), true).with_metadata(metadata));
    let structure = StructArray::try_new(vec![Arc::clone(&field)].into(), vec![struct_values], validity.clone()).unwrap();
    let fixed_values = dictionary(&[Some(0), Some(0), None, None, Some(1), Some(1)]);
    let fixed = FixedSizeListArray::try_new(Arc::clone(&field), 2, fixed_values, validity.clone()).unwrap();
    let list_values = dictionary(&[None, Some(0), None, None, Some(1), None]);
    let offsets = OffsetBuffer::new(vec![1i32, 2, 4, 5].into());
    let list = ListArray::try_new(Arc::clone(&field), offsets.clone(), Arc::clone(&list_values), validity.clone()).unwrap();
    let large = LargeListArray::try_new(Arc::clone(&field), OffsetBuffer::new(vec![1i64, 2, 4, 5].into()),
        Arc::clone(&list_values), validity.clone()).unwrap();
    let entries = StructArray::try_new(vec![Arc::new(Field::new("key", DataType::Int32, false)), Arc::clone(&field)].into(),
        vec![Arc::new(Int32Array::from(vec![90, 10, 90, 91, 20, 90])), list_values], None).unwrap();
    let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let map = MapArray::try_new(entries_field, offsets, entries, validity, true).unwrap();
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("structure", Arc::new(structure)), ("fixed", Arc::new(fixed)), ("list", Arc::new(list)),
        ("large", Arc::new(large)), ("map", Arc::new(map)),
    ];
    let page = RecordBatch::try_from_iter(columns).unwrap();
    let empty_selection = page.slice(1, 1);
    let bytes = write_stream_to(page.schema_ref(), [&page, &empty_selection], Vec::new()).unwrap();
    let schema = crate::ipc::read_schema_message(&bytes).unwrap();
    let DataType::List(child) = schema.field(2).data_type() else { unreachable!() };
    assert_eq!(child.metadata(), field.metadata());
    assert!(matches!(schema.field(4).data_type(), DataType::Map(_, true)));

    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    assert_eq!(decoded.len(), 2);
    for column in decoded[0].columns() {
        assert_eq!(column.nulls().unwrap().iter().collect::<Vec<_>>(), vec![true, false, true]);
    }
    assert!(decoded[1].columns().iter().all(|column| column.len() == 1 && column.is_null(0)));
    let structure = decoded[0].column(0).as_struct().column(0).as_union();
    let fixed = decoded[0].column(1).as_fixed_size_list();
    for (row, tag) in [(0, 127), (2, 13)] {
        assert_eq!(structure.type_id(row), tag);
        assert_eq!(fixed.value(row).as_union().type_ids().as_ref(), &[tag, tag]);
    }
    let list = decoded[0].column(2).as_list::<i32>();
    let large = decoded[0].column(3).as_list::<i64>();
    let map = decoded[0].column(4).as_map();
    assert_eq!(list.value_offsets(), &[0, 1, 1, 2]);
    assert_eq!(large.value_offsets(), &[0, 1, 1, 2]);
    assert_eq!(map.value_offsets(), &[0, 1, 1, 2]);
    for values in [list.values(), large.values(), map.values()] {
        assert_eq!(values.as_union().type_ids().as_ref(), &[127, 13]);
    }
    assert_eq!(map.keys().as_primitive::<Int32Type>().values().as_ref(), &[10, 20]);
}

#[test]
fn plain_stream_compacts_nested_run_end_values_before_repeating_dictionary_keys() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, StructArray, UnionArray,
        cast::AsArray, types::{Int8Type, Int16Type, Int64Type}};

    let run = Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int64Array::from(vec![42])).unwrap()) as ArrayRef;
    let run_field = Field::new("run", run.data_type().clone(), false);
    let fields = UnionFields::try_new([7, 5], [run_field.clone(), Field::new("null", DataType::Null, true)]).unwrap();
    let sparse_active = UnionArray::try_new(fields.clone(), vec![7].into(), None,
        vec![Arc::clone(&run), Arc::new(NullArray::new(1))]).unwrap();
    let sparse_inactive = UnionArray::try_new(fields.clone(), vec![5].into(), None,
        vec![Arc::clone(&run), Arc::new(NullArray::new(1))]).unwrap();
    let dense = UnionArray::try_new(fields, vec![7].into(), Some(vec![0].into()),
        vec![Arc::clone(&run), Arc::new(NullArray::new(0))]).unwrap();
    let structure = StructArray::try_new(vec![run_field].into(), vec![run], None).unwrap();
    let count = i16::MAX as usize + 1;
    let mut keys = vec![Some(0); count];
    keys[count - 1] = None;
    let keys = Int8Array::from(keys);
    let values: [(&str, ArrayRef); 4] = [
        ("dense", Arc::new(dense)), ("sparse", Arc::new(sparse_active)),
        ("inactive", Arc::new(sparse_inactive)), ("structure", Arc::new(structure)),
    ];
    let page = RecordBatch::try_from_iter(values.map(|(name, values)| {
        let array = DictionaryArray::<Int8Type>::try_new(keys.clone(), values).unwrap();
        array.to_data().validate_full().unwrap();
        (name, Arc::new(array) as ArrayRef)
    })).unwrap();
    let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let batch = &decoded[0];
    assert_eq!(batch.num_rows(), count);
    for column in &batch.columns()[..2] {
        let union = column.as_union();
        assert!(union.type_ids()[..count - 1].iter().all(|&tag| tag == 7));
        assert_eq!(union.type_id(count - 1), 5);
        for row in [0, count - 2] { assert_eq!(union.value(row).as_primitive::<Int64Type>().value(0), 42); }
    }
    assert!(batch.column(2).as_union().type_ids().iter().all(|&tag| tag == 5));
    let structure = batch.column(3).as_struct();
    assert_eq!(structure.null_count(), 1);
    assert!(structure.is_null(count - 1));
    assert!(structure.column(0).as_primitive::<Int64Type>().values()[..count - 1].iter().all(|&value| value == 42));
}

#[test]
fn plain_stream_compacts_nested_run_end_values_before_repeating_list_views() {
    use arrow_array::{Int16Array, Int64Array, ListViewArray, RunArray, StructArray,
        cast::AsArray, types::{Int16Type, Int64Type}};

    let run = Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1, 2]), &Int64Array::from(vec![42, 19])).unwrap()) as ArrayRef;
    let values = StructArray::try_new(vec![Field::new("run", run.data_type().clone(), false)].into(), vec![run], None).unwrap();
    let count = (i16::MAX as usize + 1) / 2;
    let view = ListViewArray::try_new(Arc::new(Field::new("item", values.data_type().clone(), false)),
        vec![0; count].into(), vec![2; count].into(), Arc::new(values), None).unwrap();
    view.to_data().validate_full().unwrap();
    let page = RecordBatch::try_from_iter([("view", Arc::new(view) as ArrayRef)]).unwrap();
    let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let list = decoded[0].column(0).as_list::<i32>();
    assert_eq!(list.len(), count);
    assert!(list.value_offsets().windows(2).all(|pair| pair[1] - pair[0] == 2));
    let output = list.values().as_struct().column(0).as_primitive::<Int64Type>();
    assert_eq!(output.len(), count * 2);
    assert!(output.values().chunks_exact(2).all(|pair| pair == [42, 19]));
}

#[test]
fn plain_stream_compacts_nested_run_end_values_before_expanding_outer_runs() {
    use arrow_array::{Int16Array, Int32Array, Int64Array, RunArray, StructArray,
        cast::AsArray, types::{Int16Type, Int32Type, Int64Type}};

    let run = Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int64Array::from(vec![42])).unwrap()) as ArrayRef;
    let values = StructArray::try_new(vec![Field::new("run", run.data_type().clone(), false)].into(), vec![run], None).unwrap();
    let count = i32::from(i16::MAX) + 1;
    let outer = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![count]), &values).unwrap();
    outer.to_data().validate_full().unwrap();
    let page = RecordBatch::try_from_iter([("run", Arc::new(outer) as ArrayRef)]).unwrap();
    let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let output = decoded[0].column(0).as_struct().column(0).as_primitive::<Int64Type>();
    assert_eq!(output.len(), count as usize);
    assert!(output.values().iter().all(|&value| value == 42));
}

#[test]
fn plain_stream_keeps_the_declared_null_tag_when_compacting_nested_run_end_values() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, UnionArray,
        cast::AsArray, types::{Int8Type, Int16Type}};

    let dict = |values: ArrayRef, keys: Vec<Option<i8>>| {
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(keys), values).unwrap()) as ArrayRef
    };
    let earlier = dict(Arc::new(NullArray::new(0)), vec![]);
    let fields = UnionFields::try_new([0, 7, 127], [
        Field::new("earlier", earlier.data_type().clone(), true),
        Field::new("null", DataType::Null, true),
        Field::new("number", DataType::Int64, false),
    ]).unwrap();
    let inner = Arc::new(UnionArray::try_new(fields, vec![127].into(), Some(vec![0].into()),
        vec![earlier, Arc::new(NullArray::new(0)), Arc::new(Int64Array::from(vec![7]))]).unwrap());
    let nested = dict(inner, vec![Some(0)]);
    let run = Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int64Array::from(vec![42])).unwrap()) as ArrayRef;
    let fields = UnionFields::try_new([9, 10], [
        Field::new("nested", nested.data_type().clone(), false),
        Field::new("number", run.data_type().clone(), false),
    ]).unwrap();
    let outer = Arc::new(UnionArray::try_new(fields, vec![9, 10].into(), Some(vec![0, 0].into()), vec![nested, run]).unwrap());
    let page = RecordBatch::try_from_iter([("value", dict(outer, vec![Some(0), None, Some(1)]))]).unwrap();
    let bytes = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let union = decoded[0].column(0).as_union();
    assert_eq!(union.type_ids().as_ref(), &[9, 9, 10]);
    assert_eq!(union.value(0).as_union().type_id(0), 127);
    assert_eq!(union.value(1).as_union().type_id(0), 7);
}

#[test]
fn plain_stream_refuses_missing_nested_dictionary_keys_beside_run_end_children_without_a_null_tag() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, NullArray, RunArray, UnionArray, types::{Int8Type, Int16Type}};

    let dict = |values: ArrayRef, keys: Vec<Option<i8>>| {
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(keys), values).unwrap()) as ArrayRef
    };
    let run = Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int64Array::from(vec![501])).unwrap()) as ArrayRef;
    let ids = 0..=i8::MAX;
    let legs = UnionFields::try_new(ids.clone(), ids.clone().map(|id| Field::new(id.to_string(),
        if id == i8::MAX { run.data_type().clone() } else { DataType::Null }, false))).unwrap();
    let children = ids.map(|id| if id == i8::MAX { Arc::clone(&run) } else { Arc::new(NullArray::new(0)) as ArrayRef }).collect();
    let values = Arc::new(UnionArray::try_new(legs, vec![i8::MAX].into(), Some(vec![0].into()), children).unwrap());
    let page = RecordBatch::try_from_iter([("value", dict(dict(values, vec![Some(0)]), vec![Some(0), None]))]).unwrap();
    let error = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap_err();
    assert!(error.to_string().contains("no nullable child or free type ID"));
}

#[test]
fn plain_stream_flattens_run_end_dictionary_keys_beyond_the_run_width() {
    use arrow_array::{DictionaryArray, Int8Array, Int16Array, Int64Array, RunArray, types::{Int8Type, Int16Type}};

    let runs = RunArray::<Int16Type>::try_new(
        &Int16Array::from(vec![2, 4, 6]),
        &Int64Array::from(vec![Some(17), Some(42), None]),
    ).unwrap().slice(1, 4);
    let rows = 40_000;
    let keys: Int8Array = [Some(3), Some(0), None, Some(1)].into_iter().cycle().take(rows).collect();
    let dictionary = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(runs)).unwrap();
    let page = RecordBatch::try_from_iter([("v", Arc::new(dictionary) as ArrayRef)]).unwrap();

    let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(Vec::<i16>::new()), &Int64Array::from(Vec::<i64>::new())).unwrap();
    let keys = Int8Array::new(vec![-1, -8].into(), Some(vec![false, false].into()));
    let dictionary = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(runs)).unwrap();
    let all_null = RecordBatch::try_from_iter([("v", Arc::new(dictionary) as ArrayRef)]).unwrap();

    let expected: Int64Array = [None, Some(17), None, Some(42)].into_iter().cycle().take(rows).collect();
    let expected = RecordBatch::try_from_iter([("v", Arc::new(expected) as ArrayRef)]).unwrap();
    let expected_null = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::new_null(2)) as ArrayRef)]).unwrap();
    let bytes = write_stream_to(page.schema_ref(), [&page, &all_null], Vec::new()).unwrap();
    let (_, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    assert_eq!(decoded, [expected, expected_null]);
}

#[test]
fn plain_stream_flattens_run_end_dictionary_value_metadata_and_nulls() {
    use arrow_array::{Decimal128Array, DictionaryArray, Int8Array, Int16Array, RunArray, StructArray, types::{Int8Type, Int16Type}};
    use rtdb_value::decimal_arrow::{DecimalParameters, with_decimal_parameters};

    let coefficients = Decimal128Array::from(vec![Some(2), None]).with_precision_and_scale(1, 1).unwrap();
    let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![2, 3]), &coefficients).unwrap();
    let DataType::RunEndEncoded(ends, values) = runs.data_type() else { unreachable!() };
    let parameters = DecimalParameters { precision: 300, scale: -400, bit_width: 128 };
    let values = with_decimal_parameters(values.as_ref().clone(), parameters).unwrap();
    let data_type = DataType::RunEndEncoded(Arc::clone(ends), Arc::new(values.clone()));
    let runs = make_array(runs.to_data().into_builder().data_type(data_type).build().unwrap());
    let keys = Int8Array::from(vec![2, 0, 1]);
    let dictionary = Arc::new(DictionaryArray::<Int8Type>::try_new(keys, runs).unwrap()) as ArrayRef;
    let metadata = HashMap::from([("source".into(), "dictionary".into())]);
    let field = Field::new("decimal", dictionary.data_type().clone(), false).with_metadata(metadata.clone());
    let structure = Arc::new(StructArray::from(vec![(Arc::new(field.clone().with_nullable(true)), Arc::clone(&dictionary))])) as ArrayRef;
    let struct_field = Field::new("record", structure.data_type().clone(), false);
    let schema = Arc::new(Schema::new(vec![field, struct_field]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![dictionary, structure]).unwrap();

    let bytes = write_stream_to(&schema, [&batch], Vec::new()).unwrap();
    let (decoded_schema, decoded) = crate::ipc::read_stream(bytes.into()).unwrap();
    let expected_field = with_decimal_parameters(
        Field::new("decimal", DataType::Decimal128(1, 1), true).with_metadata(metadata),
        parameters,
    ).unwrap();
    assert_eq!(decoded_schema.field(0), &expected_field);
    let DataType::Struct(children) = decoded_schema.field(1).data_type() else { panic!("Expected record") };
    assert_eq!(children[0].as_ref(), &expected_field);
    let expected = Arc::new(Decimal128Array::from(vec![None, Some(2), Some(2)]).with_precision_and_scale(1, 1).unwrap()) as ArrayRef;
    assert_eq!(decoded[0].column(0).as_ref(), expected.as_ref());
    let record = decoded[0].column(1).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(record.column(0).as_ref(), expected.as_ref());
}

#[test]
fn large_list_view_expands_small_run_ends_into_an_ordinary_list() {
    use arrow_array::{Int16Array, Int64Array, LargeListViewArray, ListArray, RunArray, cast::AsArray, types::Int16Type};
    use arrow_buffer::ScalarBuffer;

    let run = RunArray::<Int16Type>::try_new(
        &Int16Array::from(vec![20_000]),
        &Int64Array::from(vec![42]),
    ).unwrap();
    let child = Arc::new(Field::new("$data$", run.data_type().clone(), false));
    let view = LargeListViewArray::try_new(
        child,
        ScalarBuffer::from(vec![0i64, 0, 0]),
        ScalarBuffer::from(vec![20_000i64, 0, 20_000]),
        Arc::new(run),
        Some(vec![true, false, true].into()),
    ).unwrap();
    let page = RecordBatch::try_from_iter([("v", Arc::new(view) as ArrayRef)]).unwrap();
    let encoded = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap();
    let mut stream = ArrowStream::open(encoded.into(), None).unwrap();
    let decoded = stream.next().unwrap().unwrap();
    assert!(stream.next().is_none());
    let list = decoded.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), [0, 20_000, 20_000, 40_000]);
    assert!(list.is_null(1));
    let values = list.values().as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(values.len(), 40_000);
    assert_eq!(values.null_count(), 0);
    assert!(values.values().iter().all(|value| *value == 42));
}

#[test]
fn list_view_that_overflows_plain_offsets_fails_before_expansion() {
    use arrow_array::{LargeListViewArray, NullArray};
    use arrow_buffer::ScalarBuffer;

    let values = Arc::new(NullArray::new(i32::MAX as usize));
    let child = Arc::new(Field::new("$data$", DataType::Null, true));
    let view = LargeListViewArray::try_new(
        child,
        ScalarBuffer::from(vec![0i64, 0]),
        ScalarBuffer::from(vec![i64::from(i32::MAX), 1]),
        values,
        None,
    ).unwrap();
    let page = RecordBatch::try_from_iter([("v", Arc::new(view) as ArrayRef)]).unwrap();
    let error = write_stream_to(page.schema_ref(), [&page], Vec::new()).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Arrow list offsets overflow"));
}

#[test]
fn native_files_write_run_end_encoded_columns_in_java_layout() {
    use arrow_array::{
        Int16Array, Int32Array, Int64Array, RunArray,
        types::{Int16Type, Int32Type, Int64Type},
    };

    fn check_width(ends_type: DataType, runs: ArrayRef, empty_runs: ArrayRef) {
        let values_field = Arc::new(Field::new("values", DataType::Int64, true));
        let ree_field = Field::new("runs", DataType::RunEndEncoded(Arc::new(Field::new("run_ends", ends_type, false)), values_field), false);
        let plain_field = Field::new("tag", DataType::Int64, true);
        let schema = Arc::new(Schema::new(vec![ree_field, plain_field]));

        let full = RecordBatch::try_new(Arc::clone(&schema), vec![
            runs,
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])) as ArrayRef,
        ]).unwrap();
        let empty = RecordBatch::try_new(Arc::clone(&schema), vec![
            empty_runs,
            Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
        ]).unwrap();
        let pages = [full.clone(), full.slice(2, 3), full.slice(3, 1), full.slice(4, 0), empty];
        let expected_logical: [&[Option<i64>]; 5] = [
            &[Some(7), Some(7), Some(7), None, Some(9), Some(9)],
            &[Some(7), None, Some(9)],
            &[None],
            &[],
            &[],
        ];
        let expected_run_counts: [i64; 5] = [3, 3, 1, 0, 0];

        let bytes = write_file(&schema, &pages).unwrap();
        assert_eq!(&bytes[..8], b"ARROW1\0\0");
        assert_eq!(&bytes[bytes.len() - 6..], FILE_MAGIC);
        let footer_len = arrow_ipc::reader::read_footer_length(bytes[bytes.len() - 10..].try_into().unwrap()).unwrap();
        let footer_start = bytes.len() - 10 - footer_len;
        assert_eq!(&bytes[footer_start - 4..footer_start], &[0; 4]);
        let footer = arrow_ipc::root_as_footer(&bytes[footer_start..bytes.len() - 10]).unwrap();
        assert_eq!(footer.dictionaries().map_or(0, |blocks| blocks.len()), 0);
        let blocks = footer.recordBatches().unwrap();
        assert_eq!(blocks.len(), pages.len());

        for (index, block) in blocks.iter().enumerate() {
            let start = block.offset() as usize;
            let meta_end = start + block.metaDataLength() as usize;
            let message = arrow_ipc::root_as_message(&bytes[start + 8..meta_end]).unwrap();
            let batch = message.header_as_record_batch().unwrap();
            let nodes = batch.nodes().unwrap();
            assert_eq!(nodes.len(), 4);
            // REE parent has null_count 0 and no buffers; run_ends has null_count 0; nullable values and tag carry -1.
            assert_eq!((nodes.get(0).length(), nodes.get(0).null_count()), (pages[index].num_rows() as i64, 0));
            assert_eq!((nodes.get(1).length(), nodes.get(1).null_count()), (expected_run_counts[index], 0));
            assert_eq!((nodes.get(2).length(), nodes.get(2).null_count()), (expected_run_counts[index], -1));
            assert_eq!((nodes.get(3).length(), nodes.get(3).null_count()), (pages[index].num_rows() as i64, -1));
            // 2 buffers for run_ends + 2 for values + 2 for tag = 6 buffers total (0 for REE parent).
            let buffers = batch.buffers().unwrap();
            assert_eq!(buffers.len(), 6);
            assert_eq!(buffers.get(0).length(), 0); // non-nullable run_ends validity is empty
            let expected_tag_validity = if pages[index].num_rows() > 0 { pages[index].num_rows().div_ceil(8) as i64 } else { 0 };
            assert_eq!(buffers.get(4).length(), expected_tag_validity); // all-valid bitmap materialized for nullable tag
        }

        let mut file = ArrowFile::open(bytes.into(), None).unwrap();
        assert_eq!(file.page_count(), pages.len());
        assert_eq!(file.schema().as_ref(), schema.as_ref());
        for (index, expected) in expected_logical.iter().enumerate() {
            let decoded = file.read_page(index).unwrap();
            assert_eq!(decoded.num_rows(), expected.len());
            let actual: Vec<Option<i64>> = (0..decoded.num_rows()).map(|row| {
                match rtdb_columnar::read_value(schema.field(0), decoded.column(0).as_ref(), row).unwrap() {
                    rtdb_value::value::Value::Null => None,
                    rtdb_value::value::Value::I64(value) => Some(value),
                    other => panic!("unexpected value {other:?}"),
                }
            }).collect();
            assert_eq!(actual.as_slice(), *expected, "page {index}");
        }
    }

    let values = Arc::new(Int64Array::from(vec![Some(7), None, Some(9)])) as ArrayRef;
    let empty_values = Arc::new(Int64Array::from(Vec::<Option<i64>>::new())) as ArrayRef;
    check_width(
        DataType::Int16,
        Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![3, 4, 6]), &values).unwrap()),
        Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(Vec::<i16>::new()), &empty_values).unwrap()),
    );
    check_width(
        DataType::Int32,
        Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(vec![3, 4, 6]), &values).unwrap()),
        Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(Vec::<i32>::new()), &empty_values).unwrap()),
    );
    check_width(
        DataType::Int64,
        Arc::new(RunArray::<Int64Type>::try_new(&Int64Array::from(vec![3, 4, 6]), &values).unwrap()),
        Arc::new(RunArray::<Int64Type>::try_new(&Int64Array::from(Vec::<i64>::new()), &empty_values).unwrap()),
    );
}

#[test]
fn native_files_reject_layouts_xtdb_does_not_write() {
    let unsupported = [
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        DataType::Utf8View,
        DataType::BinaryView,
        DataType::ListView(Arc::new(Field::new("$data$", DataType::Int64, true))),
        DataType::LargeListView(Arc::new(Field::new("$data$", DataType::Int64, true))),
        DataType::RunEndEncoded(Arc::new(Field::new("run_ends", DataType::Int8, false)), Arc::new(Field::new("values", DataType::Int64, true))),
    ];
    for data_type in unsupported {
        let schema = Schema::new(vec![Field::new("c", data_type, true)]);
        let mut sink = Vec::new();
        assert!(FileWriter::new(&mut sink, &schema).is_err());
        assert!(sink.is_empty(), "rejected schema must not write any bytes");
        assert!(write_file(&schema, &[]).is_err());
    }
}
