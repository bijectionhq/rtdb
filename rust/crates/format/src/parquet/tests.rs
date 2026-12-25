use std::io::{Cursor, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow_array::{Array as _, ArrayRef, ListArray, RecordBatch, StructArray, cast::AsArray as _};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, FieldRef, Fields};
use parquet::{arrow::ArrowWriter, file::{metadata::KeyValue, properties::{EnabledStatistics, WriterProperties}}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_layout::{ChunkOf, PageLayout, Paging};
use rtdb_value::{
    decimal_text::DecimalValue,
    id::Iid,
    logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType},
    ordered::StructFields,
    position::TxId,
    time::{EventOp, EventOrigin, EventPosition, Interval},
    timestamp::Timestamp,
    value::Value,
};
use sha2::{Digest, Sha256};

use crate::{
    DataFormat, EventFile,
    batch::{EventBatch, build_event_batch, copy_event_batch},
    event::{DeleteUnits, EventAdmission, PutText, StoredEvent, StoredOperation},
    ipc::write_file,
};

use super::{
    ARCHIVE_COLD_ROW_GROUP_ROWS, INDEXED_COLD_ROW_GROUP_ROWS, PARQUET_FILE, ParquetEventFile,
    ParquetEventWriter, ParquetWriteOptions, schema::EventParquetSchema, write_parquet_file, write_parquet_pages,
    write_patched_footer_padded, write_redacted_row_group_padded,
};

fn put_event(
    iid: u8,
    system_from: i64,
    id: i64,
    body: &str,
    recency: Option<i64>,
) -> StoredEvent {
    StoredEvent {
        admission: None,
        position: Some(EventPosition {
            transaction: TxId(system_from),
            ordinal: iid as u64,
        }),
        origin: None,
        entity_key: None,
        iid: Iid([iid; 16]),
        system_from: Timestamp(system_from),
        commit_position: 0,
        valid_time: Interval::new(Timestamp(10), Timestamp(1_000)).unwrap(),
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("body".into(), Value::Utf8(body.into())),
        ])),
        recency: recency.map(Timestamp),
    }
}

fn assert_batches_equivalent(arrow: &RecordBatch, parquet: &RecordBatch) {
    let a = EventBatch::new(arrow.clone()).unwrap();
    let p = EventBatch::new(parquet.clone()).unwrap();
    assert_eq!(a.len(), p.len());
    for row in 0..a.len() {
        assert_eq!(a.read_event(row).unwrap(), p.read_event(row).unwrap(), "row {row} differs");
    }
}

#[test]
fn all_four_event_ops_and_governance_columns_round_trip_identically_to_arrow_ipc() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let unit_a: &[u8] = b"unit-alpha";
    let unit_b: &[u8] = b"unit-beta";
    let events = vec![
        StoredEvent {
            admission: Some(EventAdmission::from_encoded(b"admit-1").unwrap()),
            position: Some(EventPosition { transaction: TxId(10), ordinal: 0 }),
            origin: Some(EventOrigin([0x11; 32])),
            entity_key: Some(Arc::from(b"entity-1".as_slice())),
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            commit_position: 1,
            valid_time: Interval::new(Timestamp(10), Timestamp(500)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("body".into(), Value::Utf8("first put".into())),
            ])),
            recency: Some(Timestamp(900)),
        },
        StoredEvent {
            admission: Some(EventAdmission::from_encoded(b"admit-2").unwrap()),
            position: Some(EventPosition { transaction: TxId(11), ordinal: 1 }),
            origin: Some(EventOrigin([0x22; 32])),
            entity_key: Some(Arc::from(b"entity-2".as_slice())),
            iid: Iid([2; 16]),
            system_from: Timestamp(110),
            commit_position: 2,
            valid_time: Interval::new(Timestamp(20), Timestamp(600)).unwrap(),
            operation: StoredOperation::Delete(DeleteUnits::of([unit_b, unit_a]).unwrap()),
            recency: Some(Timestamp(910)),
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(12), ordinal: 2 }),
            origin: None,
            entity_key: Some(Arc::from(b"entity-3".as_slice())),
            iid: Iid([3; 16]),
            system_from: Timestamp(120),
            commit_position: 3,
            valid_time: Interval::ALL,
            operation: StoredOperation::Erase,
            recency: Some(Timestamp(920)),
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(13), ordinal: 3 }),
            origin: Some(EventOrigin([0x44; 32])),
            entity_key: Some(Arc::from(b"entity-4".as_slice())),
            iid: Iid([4; 16]),
            system_from: Timestamp(130),
            commit_position: 4,
            valid_time: Interval::new(Timestamp(30), Timestamp(700)).unwrap(),
            operation: StoredOperation::Redacted,
            recency: Some(Timestamp(930)),
        },
    ];

    let batch = build_event_batch(&events, Some(put_fields), None).unwrap();
    let arrow_bytes = write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let parquet_bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let mut arrow_file = EventFile::open(Arc::from(arrow_bytes)).unwrap();
    let mut parquet_file = EventFile::open(Arc::from(parquet_bytes)).unwrap();
    assert_eq!(arrow_file.format(), DataFormat::ArrowIpc);
    assert_eq!(parquet_file.format(), DataFormat::Parquet);

    let arrow_page = arrow_file.read_page(0).unwrap();
    let parquet_page = parquet_file.read_page(0).unwrap();
    assert_batches_equivalent(&arrow_page, &parquet_page);

    let decoded = EventBatch::new(parquet_page).unwrap();
    assert_eq!(decoded.header(0).unwrap().op, EventOp::Put);
    assert_eq!(decoded.header(1).unwrap().op, EventOp::Delete);
    assert_eq!(decoded.header(2).unwrap().op, EventOp::Erase);
    assert_eq!(decoded.header(3).unwrap().op, EventOp::Redacted);
}

#[test]
fn run_end_encoded_iids_encode_and_decode_for_i16_i32_and_i64() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let events = vec![
        put_event(1, 100, 1, "a", Some(200)),
        put_event(1, 110, 1, "b", Some(200)),
        put_event(1, 120, 1, "c", Some(200)),
        put_event(2, 130, 2, "d", Some(210)),
        put_event(2, 140, 2, "e", Some(210)),
    ];

    for width in [RunEndWidth::I16, RunEndWidth::I32, RunEndWidth::I64] {
        let batch = build_event_batch(&events, Some(put_fields.clone()), Some(width)).unwrap();
        let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
        assert_eq!(reader.page_count(), 1);
        let decoded = reader.read_page(0).unwrap();
        assert_batches_equivalent(&batch, &decoded);
    }
}

#[test]
fn all_put_fast_path_and_tombstone_only_batches_round_trip() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let all_puts = vec![
        put_event(1, 100, 10, "one", None),
        put_event(2, 101, 20, "two", None),
        put_event(3, 102, 30, "three", None),
    ];
    let put_batch = build_event_batch(&all_puts, Some(put_fields), None).unwrap();
    let put_bytes = write_parquet_file(put_batch.schema_ref(), std::slice::from_ref(&put_batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut put_reader = ParquetEventFile::open(Arc::from(put_bytes)).unwrap();
    assert_batches_equivalent(&put_batch, &put_reader.read_page(0).unwrap());

    // Delete + Erase + Redacted batch with no `put` leg at all (`redacted` uses union tag 2).
    let tombstones = vec![
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([5; 16]),
            system_from: Timestamp(50),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::DELETE,
            recency: None,
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(2), ordinal: 1 }),
            origin: None,
            entity_key: None,
            iid: Iid([6; 16]),
            system_from: Timestamp(60),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Erase,
            recency: None,
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(3), ordinal: 2 }),
            origin: Some(EventOrigin([7; 32])),
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(70),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(1), Timestamp(100)).unwrap(),
            operation: StoredOperation::Redacted,
            recency: None,
        },
    ];
    let tomb_batch = build_event_batch(&tombstones, None, None).unwrap();
    let tomb_bytes =
        write_parquet_file(tomb_batch.schema_ref(), std::slice::from_ref(&tomb_batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut tomb_reader = ParquetEventFile::open(Arc::from(tomb_bytes)).unwrap();
    assert_batches_equivalent(&tomb_batch, &tomb_reader.read_page(0).unwrap());
}

#[test]
fn polymorphic_unions_intervals_extensions_and_empty_structs_round_trip() {
    let poly_type = LogicalType::from_legs([
        LogicalType::Null,
        LogicalType::Scalar(ScalarType::I64),
        LogicalType::Scalar(ScalarType::Utf8),
    ]);
    let nested_list_poly = LogicalType::list(LogicalType::from_legs([
        LogicalType::Scalar(ScalarType::I64),
        LogicalType::Scalar(ScalarType::Bool),
    ]));
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("poly".into(), poly_type),
        ("poly_list".into(), nested_list_poly),
        ("mdn".into(), LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano)).maybe()),
        ("dt".into(), LogicalType::Scalar(ScalarType::Interval(IntervalUnit::DayTime)).maybe()),
        ("ym".into(), LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth)).maybe()),
        ("uuid".into(), LogicalType::Scalar(ScalarType::Uuid)),
        ("uri".into(), LogicalType::Scalar(ScalarType::Uri)),
        ("range".into(), LogicalType::List {
            kind: ListKind::TimestampTzRange,
            element: Box::new(LogicalType::Scalar(ScalarType::Timestamp {
                unit: rtdb_value::logical::TimeUnit::Microsecond,
                timezone: Some("UTC".into()),
            })),
        }),
        ("empty_obj".into(), LogicalType::Struct(StructFields::new())),
    ]);

    let events = vec![
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            commit_position: 0,
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("poly".into(), Value::I64(42)),
                ("poly_list".into(), Value::list(vec![Value::I64(7), Value::Bool(true)])),
                ("mdn".into(), Value::IntervalMonthDayNano { months: -2, days: 5, nanoseconds: -123_456_789 }),
                ("dt".into(), Value::IntervalDayTime { days: -3, milliseconds: 500 }),
                ("ym".into(), Value::IntervalYearMonth(-14)),
                ("uuid".into(), Value::Uuid([0xAB; 16])),
                ("uri".into(), Value::Uri("https://bijection.dev/cold".into())),
                ("range".into(), Value::TimestampTzRange(rtdb_value::period_relation::Period::new(Some(100), Some(200)).unwrap())),
                ("empty_obj".into(), Value::Struct(StructFields::new())),
            ])),
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(2), ordinal: 1 }),
            origin: None,
            entity_key: None,
            iid: Iid([2; 16]),
            system_from: Timestamp(200),
            commit_position: 0,
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(2)),
                ("poly".into(), Value::Utf8("polymorphic text".into())),
                ("poly_list".into(), Value::list(vec![Value::Bool(false)])),
                ("mdn".into(), Value::Null),
                ("dt".into(), Value::Null),
                ("ym".into(), Value::Null),
                ("uuid".into(), Value::Uuid([0xCD; 16])),
                ("uri".into(), Value::Uri("https://bijection.dev/warm".into())),
                ("range".into(), Value::TimestampTzRange(rtdb_value::period_relation::Period::new(Some(300), Some(400)).unwrap())),
                ("empty_obj".into(), Value::Struct(StructFields::new())),
            ])),
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(3), ordinal: 2 }),
            origin: None,
            entity_key: None,
            iid: Iid([3; 16]),
            system_from: Timestamp(300),
            commit_position: 0,
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(3)),
                ("poly".into(), Value::Null),
                ("poly_list".into(), Value::list(vec![])),
                ("mdn".into(), Value::IntervalMonthDayNano { months: 1, days: 0, nanoseconds: 1 }),
                ("dt".into(), Value::IntervalDayTime { days: 0, milliseconds: 0 }),
                ("ym".into(), Value::IntervalYearMonth(0)),
                ("uuid".into(), Value::Uuid([0xEF; 16])),
                ("uri".into(), Value::Uri("https://bijection.dev/hot".into())),
                ("range".into(), Value::TimestampTzRange(rtdb_value::period_relation::Period::new(Some(500), Some(600)).unwrap())),
                ("empty_obj".into(), Value::Struct(StructFields::new())),
            ])),
        },
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(4), ordinal: 3 }),
            origin: None,
            entity_key: None,
            iid: Iid([4; 16]),
            system_from: Timestamp(400),
            commit_position: 0,
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::DELETE,
        },
    ];

    let batch = build_event_batch(&events, Some(put_fields), None).unwrap();
    let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
    let decoded = reader.read_page(0).unwrap();
    assert_batches_equivalent(&batch, &decoded);
}

#[test]
fn a_decimal_of_any_parameters_keeps_its_whole_coefficient() {
    for (bit_width, digits) in [(32_u16, 9), (64, 18), (128, 38), (256, 76)] {
        let width = usize::from(bit_width / 8);
        let mut lowest = vec![0; width];
        lowest[0] = 0x80;
        let five = arrow_buffer::i256::from_i128(5).to_be_bytes()[32 - width..].to_vec();
        for (precision, scale, unscaled) in [
            (digits, 0, &five),
            (digits, digits, &five),
            (2, 1, &five),
            (1, 0, &five),
            (2, 3, &five),
            (digits, -2, &five),
            (digits, i32::MIN, &five),
            (digits, i32::MAX, &five),
            (77, 0, &lowest),
            (255, 2, &lowest),
            (256, 0, &lowest),
            (i32::MAX, -130, &lowest),
        ] {
            let ty = LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width });
            let value = Value::Decimal(
                DecimalValue::new(unscaled.clone(), precision, scale, bit_width).unwrap(),
            );
            let fields = StructFields::from([
                ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
                ("amount".into(), ty.clone().maybe()),
                ("amounts".into(), LogicalType::list(ty)),
            ]);
            let events: Vec<_> = [value.clone(), Value::Null]
                .into_iter()
                .zip(1_u8..)
                .map(|(amount, iid)| {
                    let mut event = put_event(iid, 100, i64::from(iid), "", None);
                    event.operation = StoredOperation::Put(StructFields::from([
                        ("_id".into(), Value::I64(i64::from(iid))),
                        ("amount".into(), amount),
                        ("amounts".into(), Value::list(vec![value.clone()])),
                    ]));
                    event
                })
                .collect();
            let batch = build_event_batch(&events, Some(fields), None).unwrap();
            let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
            assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
        }
    }
}

fn amount_batch(ty: LogicalType, value: Value) -> RecordBatch {
    let mut event = put_event(1, 100, 1, "", None);
    event.operation = StoredOperation::Put(StructFields::from([("amount".into(), value)]));
    copy_event_batch(&[event], Some(StructFields::from([("amount".into(), ty)])), None).unwrap()
}

#[test]
fn a_coefficient_that_parquet_would_cut_is_refused() {
    for (bit_width, precision, bits) in
        [(64_u16, 5, 32_u32), (128, 5, 32), (128, 18, 64), (128, 20, 72), (256, 1, 64), (256, 40, 136)]
    {
        let ty = LogicalType::Scalar(ScalarType::Decimal { precision, scale: 0, bit_width });
        let limit = arrow_buffer::i256::from_i128(2).wrapping_pow(bits - 1);
        for (coefficient, fits) in [
            (limit.wrapping_sub(arrow_buffer::i256::ONE), true),
            (limit, false),
            (limit.wrapping_neg(), true),
            (limit.wrapping_neg().wrapping_sub(arrow_buffer::i256::ONE), false),
        ] {
            let bytes = coefficient.to_be_bytes()[32 - usize::from(bit_width / 8)..].to_vec();
            let value = Value::Decimal(DecimalValue::new(bytes, precision, 0, bit_width).unwrap());
            for (ty, value) in [
                (ty.clone(), value.clone()),
                (LogicalType::list(ty.clone()), Value::list(vec![value.clone()])),
            ] {
                let batch = amount_batch(ty, value);
                let written = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30));
                assert_eq!(written.is_ok(), fits, "precision {precision} in {bit_width} bits");
                if let Ok(bytes) = written {
                    let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
                    assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
                }
            }
        }
    }
}

#[test]
fn a_decimal_that_parquet_can_declare_stays_a_parquet_decimal() {
    use parquet::basic::Type;
    for (precision, scale, stored) in [
        (1, 0, Type::INT64),
        (9, 2, Type::INT32),
        (18, 18, Type::INT64),
        (38, 0, Type::FIXED_LEN_BYTE_ARRAY),
    ] {
        let value = DecimalValue::new(5_i128.to_be_bytes().to_vec(), precision, scale, 128).unwrap();
        let ty = LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width: 128 });
        let batch = amount_batch(ty, Value::Decimal(value));
        let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
        let schema = reader.parquet_metadata().file_metadata().schema_descr();
        let amount = schema.columns().iter().find(|column| column.name() == "amount").unwrap();
        assert_eq!(amount.physical_type(), stored);
        assert_eq!((amount.type_precision(), amount.type_scale()), (precision, scale));
    }
}

/// Every one-digit decimal of `array` as its whole coefficient in fixed-width binary.
fn with_binary_digits(array: &ArrayRef) -> ArrayRef {
    let retyped = |field: &FieldRef, array: &ArrayRef| {
        Arc::new(field.as_ref().clone().with_data_type(array.data_type().clone()))
    };
    match array.data_type() {
        DataType::Decimal64(1, _) | DataType::Decimal128(1, _) => super::decimals::to_binary(array).unwrap(),
        DataType::Struct(children) => {
            let columns: Vec<_> = array.as_struct().columns().iter().map(with_binary_digits).collect();
            let fields: Fields = children.iter().zip(&columns).map(|(field, column)| retyped(field, column)).collect();
            Arc::new(StructArray::new(fields, columns, array.nulls().cloned()))
        }
        DataType::List(item) => {
            let values = with_binary_digits(array.as_list::<i32>().values());
            let offsets = array.as_list::<i32>().offsets().clone();
            Arc::new(ListArray::new(retyped(item, &values), offsets, values, array.nulls().cloned()))
        }
        _ => Arc::clone(array),
    }
}

/// The file of `batch` as a build writes it that stores one-digit decimals in fixed-width binary.
fn file_with_binary_digits(batch: &RecordBatch) -> Vec<u8> {
    let plan = EventParquetSchema::from_logical_schema(batch.schema_ref()).unwrap();
    let physical: ArrayRef = Arc::new(StructArray::from(plan.encode_batch(batch, &MemoryBudget::new(1 << 30)).unwrap().0));
    let physical = RecordBatch::from(with_binary_digits(&physical).as_struct());
    let logical = serde_json::to_string(plan.logical_schema.as_ref()).unwrap();
    let properties = WriterProperties::builder()
        .set_offset_index_disabled(true)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_key_value_metadata(Some(vec![KeyValue::new(super::RTDB_LOGICAL_SCHEMA_META_KEY.to_owned(), Some(logical))]))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), physical.schema(), Some(properties)).unwrap();
    writer.write(&physical).unwrap();
    writer.into_inner().unwrap()
}

#[test]
fn a_one_digit_decimal_is_read_from_both_of_its_forms_and_a_patch_does_not_mix_them() {
    let digit = |bit_width: u16| {
        let bytes = 5_i128.to_be_bytes()[16 - usize::from(bit_width / 8)..].to_vec();
        Value::Decimal(DecimalValue::new(bytes, 1, 0, bit_width).unwrap())
    };
    for value in [digit(64), digit(128), Value::list(vec![digit(128), digit(128)])] {
        let batch = amount_batch(value.logical_type(), value);
        let plain = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let patched = write_redacted_row_group_padded(
            batch.schema_ref(), &batch, 4, 1 << 20, 0, ParquetWriteOptions::default(),
            &rtdb_budget::memory::MemoryBudget::new(1 << 30),
        ).unwrap().unwrap();
        for (bytes, same_form) in [(plain, true), (file_with_binary_digits(&batch), false)] {
            let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
            assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
            let footer = write_patched_footer_padded(
                reader.parquet_metadata(), &[(0, patched.metadata.clone())], 1 << 20,
            ).unwrap();
            assert_eq!(footer.is_some(), same_form);
        }
    }
}

#[test]
fn a_run_end_column_keeps_the_type_of_its_values() {
    let decimal = DecimalValue::new(i128::MIN.to_be_bytes().to_vec(), 256, 0, 128).unwrap();
    for value in [Value::Uri("https://bijection.dev/cold".into()), Value::Decimal(decimal)] {
        let ty = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(value.logical_type()) };
        let batch = amount_batch(ty, value);
        let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
        assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
    }
}

#[test]
fn runs_inside_lists_maps_and_structs_are_written_as_plain_values() {
    let uri = |path: &str| Value::Uri(format!("https://bijection.dev/{path}"));
    let runs = LogicalType::Scalar(ScalarType::Uri).maybe().run_end_encoded(RunEndWidth::I32).unwrap();
    let items = || vec![uri("cold"), uri("cold"), Value::Null, uri("warm")];
    let entry = LogicalType::Struct(StructFields::from([
        ("key".into(), LogicalType::Scalar(ScalarType::I64)),
        ("value".into(), runs.clone()),
    ]));
    for (ty, value) in [
        (LogicalType::list(runs.clone()), Value::list(items())),
        (
            LogicalType::List { kind: ListKind::FixedSizeList(4), element: Box::new(runs.clone()) },
            Value::FixedSizeList(items().into()),
        ),
        (
            LogicalType::List { kind: ListKind::Map { sorted: false }, element: Box::new(entry) },
            Value::Map { entries: (0..).map(Value::I64).zip(items()).collect(), sorted: false },
        ),
        (
            LogicalType::list(LogicalType::Struct(StructFields::from([("link".into(), runs)]))),
            Value::list(items().into_iter().map(|item| Value::Struct(StructFields::from([("link".into(), item)]))).collect()),
        ),
    ] {
        let batch = amount_batch(ty, value);
        let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
        assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
    }
}

#[test]
fn a_fixed_size_list_of_width_zero_keeps_its_rows() {
    for element in [
        LogicalType::Scalar(ScalarType::I64),
        LogicalType::Scalar(ScalarType::Decimal { precision: 5, scale: -2, bit_width: 128 }),
    ] {
        let ty = LogicalType::List { kind: ListKind::FixedSizeList(0), element: Box::new(element) };
        let batch = amount_batch(ty, Value::FixedSizeList(Vec::new().into()));
        let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut reader = ParquetEventFile::open(Arc::from(bytes)).unwrap();
        assert_batches_equivalent(&batch, &reader.read_page(0).unwrap());
    }
}

struct TrackingReader {
    data: Vec<u8>,
    pos: u64,
    reads: Arc<Mutex<Vec<Range<u64>>>>,
}

impl Read for TrackingReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let start = self.pos;
        let available = self.data.len().saturating_sub(start as usize);
        let take = buf.len().min(available);
        buf[..take].copy_from_slice(&self.data[start as usize..start as usize + take]);
        self.pos += take as u64;
        if take > 0 {
            self.reads.lock().unwrap().push(start..self.pos);
        }
        Ok(take)
    }
}

impl Seek for TrackingReader {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => (self.data.len() as u64).checked_add_signed(offset),
            SeekFrom::Current(offset) => self.pos.checked_add_signed(offset),
        }
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "seek out of range"))?;
        self.pos = next;
        Ok(next)
    }
}

#[test]
fn projection_pushdown_skips_unprojected_column_chunks_on_read() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("heavy".into(), LogicalType::Scalar(ScalarType::Binary)),
    ]);
    let payload: Vec<u8> = (0..65_536u32).map(|i| (i.wrapping_mul(31) % 251) as u8).collect();
    let events = vec![StoredEvent {
        admission: None,
        position: Some(EventPosition { transaction: TxId(1), ordinal: 0 }),
        origin: None,
        entity_key: None,
        iid: Iid([9; 16]),
        system_from: Timestamp(100),
        commit_position: 0,
        valid_time: Interval::ALL,
        recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(77)),
            ("body".into(), Value::Utf8("projected text".into())),
            ("heavy".into(), Value::Binary(payload)),
        ])),
    }];
    let batch = build_event_batch(&events, Some(put_fields), None).unwrap();
    let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let reads = Arc::new(Mutex::new(Vec::new()));
    let tracker = TrackingReader {
        data: bytes.clone(),
        pos: 0,
        reads: Arc::clone(&reads),
    };
    let mut reader = ParquetEventFile::from_reader(tracker).unwrap();

    // Locate the byte range of the `_put.heavy` leaf column chunk in Row Group 0.
    let rg = reader.parquet_metadata().row_group(0);
    let heavy_col = rg
        .columns()
        .iter()
        .find(|col| col.column_path().parts() == ["_put", "heavy"])
        .expect("heavy column chunk present");
    let (heavy_start, heavy_len) = heavy_col.byte_range();
    let heavy_end = heavy_start + heavy_len;

    reads.lock().unwrap().clear();
    let projected = reader.read_page_projected(0, &["_id".into(), "body".into()]).unwrap();
    let read_ranges = reads.lock().unwrap().clone();
    assert!(
        read_ranges
            .iter()
            .all(|range| range.end <= heavy_start || range.start >= heavy_end),
        "projection pushdown must not read the skipped heavy column chunk ({heavy_start}..{heavy_end}), saw {read_ranges:?}"
    );

    let event_batch = EventBatch::new(projected).unwrap();
    let row = event_batch.borrow_event(0).unwrap();
    assert!(matches!(row.put_text("body").unwrap(), PutText::Utf8("projected text")));
    assert!(matches!(row.put_text("heavy").unwrap(), PutText::Missing));
    assert!(matches!(row.put_identity().unwrap(), Some(rtdb_columnar::EntityIdRef::Integer(77))));
}

#[test]
fn bulk_cold_writes_only_change_column_encoding_and_statistics_on_unsampled_seeds() {
    use super::simulation::{ColdRun, with_cold_writes};
    use parquet::basic::{Compression, Encoding};

    let fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let pages = [1u8, 2].map(|id| {
        let events = [
            put_event(id, 100, i64::from(id), "first", Some(200)),
            put_event(id, 110, i64::from(id), "second", Some(210)),
        ];
        build_event_batch(&events, Some(fields.clone()), Some(RunEndWidth::I16)).unwrap()
    });
    let write = || write_parquet_file(pages[0].schema_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    for kind in [
        ColdRun::BulkChaos(7),
        ColdRun::BulkChaos(8),
        ColdRun::BulkChaos(9),
        ColdRun::Regression,
        ColdRun::CorruptionControl,
    ] {
        let bytes = with_cold_writes(kind, write);
        assert!(bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"));
        assert_eq!(PARQUET_FILE.layout_bytes(&bytes).unwrap().page_count(), pages.len() + 2);
        let mut reader = ParquetEventFile::from_bytes(bytes.into()).unwrap();
        assert_eq!(reader.page_count(), pages.len());
        for (index, expected) in pages.iter().enumerate() {
            let group = reader.parquet_metadata().row_group(index);
            if matches!(kind, ColdRun::BulkChaos(7 | 9)) {
                for column in group.columns() {
                    assert_eq!(column.compression(), Compression::UNCOMPRESSED);
                    assert!(column.dictionary_page_offset().is_none());
                    assert!(column.statistics().is_none());
                    assert!(column.bloom_filter_offset().is_none());
                    assert!(column.column_index_offset().is_none());
                    assert!(column.offset_index_offset().is_none());
                    assert!(column.encodings().all(|e| matches!(e, Encoding::PLAIN | Encoding::RLE)));
                }
            } else {
                assert!(group.columns().iter().all(|c| matches!(c.compression(), Compression::ZSTD(_))));
                let op = group.columns().iter().find(|c| c.column_path().parts() == ["_op"]).unwrap();
                assert!(op.dictionary_page_offset().is_some());
                assert!(op.statistics().is_some());
            }
            assert_batches_equivalent(expected, &reader.read_page(index).unwrap());
        }
    }
}

#[test]
fn leased_parquet_open_charges_once_and_preserves_projection_across_pages() {
    let fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let pages = [1u8, 2].map(|id| {
        let event = put_event(id, 100, i64::from(id), "payload", None);
        build_event_batch(&[event], Some(fields.clone()), None).unwrap()
    });
    let bytes = bytes::Bytes::from(write_parquet_file(pages[0].schema_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
    let memory = MemoryBudget::new(1 << 24);
    let limited = MemoryBudget::new(1);
    assert!(ParquetEventFile::from_bytes_reserved(bytes.clone(), &limited).is_err());
    assert_eq!(limited.used_bytes(), 0);
    let truncated = bytes.slice(..bytes.len() - 8);
    let refused = ParquetEventFile::from_bytes_reserved(truncated, &memory).err().unwrap();
    assert_eq!(refused.code, crate::errors::CORRUPT_PARQUET.code());
    assert_eq!(memory.used_bytes(), 0);

    let (mut reader, opening) = ParquetEventFile::from_bytes_reserved(bytes, &memory).unwrap();
    assert_eq!(memory.used_bytes(), reader.layout().opening_allocation_bound().unwrap());
    reader.project_event_payload(&[]);
    for (index, page) in pages.iter().enumerate() {
        let projected = reader.read_page(index).unwrap();
        assert_eq!(projected.schema(), reader.schema());
        let (selected, charge) = reader.read_row_group_reserved(index, Some(&[]), true, &memory).unwrap();
        assert_eq!(charge.bytes(), reader.page_allocation_bound(index).unwrap());
        assert_eq!(selected, projected);
        let (full, full_charge) = reader.read_row_group_reserved(index, None, true, &memory).unwrap();
        assert!(charge.bytes() < full_charge.bytes());
        assert_batches_equivalent(page, &full);
    }
    drop((reader, opening));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn parquet_paging_tiles_header_row_groups_and_footer_and_refuses_malformed_files() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let pages: Vec<RecordBatch> = (0..3u8)
        .map(|g| {
            let events = vec![
                put_event(g * 2 + 1, 100 + g as i64 * 10, g as i64 * 2 + 1, "first", None),
                put_event(g * 2 + 2, 101 + g as i64 * 10, g as i64 * 2 + 2, "second", None),
            ];
            build_event_batch(&events, Some(put_fields.clone()), None).unwrap()
        })
        .collect();
    let bytes = write_parquet_file(pages[0].schema_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let layout = PARQUET_FILE.layout_bytes(&bytes).unwrap();
    assert_eq!(layout.page_count(), 1 + 3 + 1, "PAR1 header, 3 Row Groups, and footer");
    assert_eq!(layout.length(), bytes.len() as u64, "pages tile the Parquet file exactly");
    assert_eq!(
        layout.pages()[0].iter().map(|c| c.length).sum::<u32>(),
        4,
        "page 0 is the 4-byte PAR1 header"
    );
    assert!(layout.pages()[0].iter().all(|c| c.of == ChunkOf::Page));
    assert!(layout.pages()[4].iter().all(|c| c.of == ChunkOf::Page));

    let reader = ParquetEventFile::open(Arc::from(bytes.clone())).unwrap();
    let expected_cols = reader.parquet_metadata().row_group(0).num_columns();
    for page in &layout.pages()[1..4] {
        let column_chunks: Vec<u16> = page
            .iter()
            .filter_map(|chunk| match chunk.of {
                ChunkOf::Column(idx) => Some(idx),
                ChunkOf::Page => None,
            })
            .collect();
        assert_eq!(column_chunks.len(), expected_cols);
    }

    let refused = |raw: &[u8]| {
        matches!(
            PARQUET_FILE.layout_bytes(raw),
            Err(error) if error.code == crate::errors::UNPARSEABLE_PARQUET_FILE
        )
    };
    assert!(refused(&[]), "empty file refused");
    assert!(refused(b"PAR1PAR1"), "too short refused");
    assert!(refused(&bytes[..bytes.len() - 1]), "truncated trailing magic refused");
    let mut bad_head = bytes.clone();
    bad_head[0] = b'X';
    assert!(refused(&bad_head), "bad leading magic refused");
    let mut encrypted_magic = bytes.clone();
    let n = encrypted_magic.len();
    encrypted_magic[n - 4..].copy_from_slice(b"PARE");
    assert!(refused(&encrypted_magic), "PARE encrypted footer refused");
    let mut corrupt_footer = bytes.clone();
    let footer_len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    corrupt_footer[n - 8 - footer_len..n - 8].fill(0xFF);
    assert!(refused(&corrupt_footer), "corrupt Thrift footer refused");
    let mut huge_footer_len = bytes.clone();
    huge_footer_len[n - 8..n - 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(refused(&huge_footer_len), "overflowing footer length refused");

    assert_eq!(
        rtdb_layout::FIXED.layout_bytes(&bytes).unwrap(),
        PageLayout::fixed(bytes.len() as u64)
    );
}

/// Fails each read that starts between the header and the footer.
struct LostPages { file: std::io::Cursor<Vec<u8>>, pages: std::ops::Range<u64>, error: std::io::ErrorKind }

impl std::io::Read for LostPages {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.pages.contains(&self.file.position()) { return Err(self.error.into()); }
        self.file.read(buffer)
    }
}

impl std::io::Seek for LostPages {
    fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> { self.file.seek(to) }
}

#[test]
fn a_page_that_could_not_be_read_is_no_damaged_page() {
    let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64))]);
    let mut event = put_event(1, 100, 1, "payload", None);
    event.operation = StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))]));
    let batch = build_event_batch(&[event], Some(fields), None).unwrap();
    let bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let page = ParquetEventFile::open(bytes.clone().into()).unwrap().page_range(0).unwrap();
    let read = |error| {
        let file = LostPages { file: std::io::Cursor::new(bytes.clone()), pages: page.clone(), error };
        ParquetEventFile::from_reader(file).unwrap().read_page(0).unwrap_err().code
    };
    assert_eq!(read(std::io::ErrorKind::TimedOut), crate::errors::READ_FAILED);
    assert_eq!(read(std::io::ErrorKind::UnexpectedEof), crate::errors::CORRUPT_PARQUET.code());

    let mut damaged = bytes.clone();
    damaged[page.start as usize..page.end as usize].fill(0xff);
    let refused = ParquetEventFile::open(damaged.into()).unwrap().read_page(0).unwrap_err();
    assert_eq!(refused.code, crate::errors::CORRUPT_PARQUET.code());
}

#[test]
fn write_redacted_row_group_padded_and_patched_footer_produce_valid_in_place_redacted_parquet() {
    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("secret".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let make_put = |iid: u8, id: i64, secret: &str| StoredEvent {
        admission: None,
        position: Some(EventPosition { transaction: TxId(i64::from(id)), ordinal: 0 }),
        origin: Some(EventOrigin([iid; 32])),
        entity_key: None,
        iid: Iid([iid; 16]),
        system_from: Timestamp(100 + id),
        commit_position: 0,
        valid_time: Interval::new(Timestamp(10), Timestamp(1_000)).unwrap(),
        recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("secret".into(), Value::Utf8(secret.into())),
        ])),
    };

    // Include a redacted leg in the file schema from the start (matching persisted runs)
    // by placing a redacted row in Row Group 0.
    let rg0_events = vec![
        make_put(1, 1, "keep-rg0-alpha-payload-000000000000000000"),
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(2), ordinal: 1 }),
            origin: Some(EventOrigin([2; 32])),
            entity_key: None,
            iid: Iid([2; 16]),
            system_from: Timestamp(102),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(10), Timestamp(1_000)).unwrap(),
            recency: None,
            operation: StoredOperation::Redacted,
        },
    ];
    let rg1_events = vec![
        make_put(3, 3, "SENSITIVE-PII-DATA-MUST-BE-ERASED-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"),
        make_put(4, 4, "MORE-SENSITIVE-PII-DATA-TO-ERASE-9876543210zyxwvutsrqponmlkjihgfedcbaZYXWVUTSRQPONMLKJIHGFEDCBA"),
    ];
    let rg2_events = vec![
        make_put(5, 5, "keep-rg2-omega-payload-000000000000000000"),
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(6), ordinal: 1 }),
            origin: Some(EventOrigin([6; 32])),
            entity_key: None,
            iid: Iid([6; 16]),
            system_from: Timestamp(106),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(10), Timestamp(1_000)).unwrap(),
            recency: None,
            operation: StoredOperation::Redacted,
        },
    ];

    let rg0 = build_event_batch(&rg0_events, Some(put_fields.clone()), None).unwrap();
    // Build rg1 with the same schema (including the redacted leg) by redacting rg1_events + keeping schema.
    let rg1_redacted_events = vec![
        StoredEvent { operation: StoredOperation::Redacted, ..rg1_events[0].clone() },
        StoredEvent { operation: StoredOperation::Redacted, ..rg1_events[1].clone() },
    ];
    let rg1_redacted = build_event_batch(&rg1_redacted_events, Some(put_fields.clone()), None).unwrap();
    let rg2 = build_event_batch(&rg2_events, Some(put_fields.clone()), None).unwrap();

    // Build rg1 with redacted leg present in its schema (one put + one put + redacted leg via rg0's schema).
    let rg1_with_redacted_leg_events = vec![
        rg1_events[0].clone(),
        rg1_events[1].clone(),
        StoredEvent { operation: StoredOperation::Redacted, ..rg0_events[1].clone() },
    ];
    let rg1 = build_event_batch(&rg1_with_redacted_leg_events, Some(put_fields.clone()), None).unwrap();
    let rg1_all_redacted = build_event_batch(
        &[
            StoredEvent { operation: StoredOperation::Redacted, ..rg1_events[0].clone() },
            StoredEvent { operation: StoredOperation::Redacted, ..rg1_events[1].clone() },
            StoredEvent { operation: StoredOperation::Redacted, ..rg0_events[1].clone() },
        ],
        Some(put_fields),
        None,
    )
    .unwrap();

    let orig_bytes = write_parquet_pages(
        rg0.schema_ref(),
        [&rg0, &rg1, &rg2],
        ParquetWriteOptions::indexed_cold(),
        &rtdb_budget::memory::MemoryBudget::new(1 << 30),
    )
    .unwrap();

    let orig_reader = ParquetEventFile::open(Arc::from(orig_bytes.clone())).unwrap();
    let rg1_range = orig_reader.page_range(1).unwrap();
    let orig_rg1_len = (rg1_range.end - rg1_range.start) as usize;
    let footer_range = orig_reader.layout().footer_page_range();
    let orig_footer_len = (footer_range.end - footer_range.start) as usize;

    // Tiny target length must return Ok(None) (TooLarge signal for whole-file fallback).
    assert!(
        write_redacted_row_group_padded(
            rg0.schema_ref(),
            &rg1_redacted,
            rg1_range.start,
            8,
            1,
            ParquetWriteOptions::indexed_cold(),
            &rtdb_budget::memory::MemoryBudget::new(1 << 30),
        )
        .unwrap()
        .is_none()
    );

    let padded_rg1 = write_redacted_row_group_padded(
        rg0.schema_ref(),
        &rg1_all_redacted,
        rg1_range.start,
        orig_rg1_len,
        1,
        ParquetWriteOptions::indexed_cold(),
        &rtdb_budget::memory::MemoryBudget::new(1 << 30),
    )
    .unwrap()
    .expect("redacted row group fits inside original byte span");
    assert_eq!(padded_rg1.bytes.len(), orig_rg1_len);
    assert!(padded_rg1.encoded_len <= orig_rg1_len);

    let padded_footer = write_patched_footer_padded(
        orig_reader.parquet_metadata(),
        &[(1, padded_rg1.metadata.clone())],
        orig_footer_len,
    )
    .unwrap()
    .expect("redacted footer fits inside original footer span");
    assert_eq!(padded_footer.len(), orig_footer_len);

    // Splice Page 2 (Row Group 1) and Page 4 (Footer) in place, simulating `rtdb-unit-store::PageView`.
    let mut patched_bytes = orig_bytes.clone();
    patched_bytes[rg1_range.start as usize..rg1_range.end as usize]
        .copy_from_slice(&padded_rg1.bytes);
    patched_bytes[footer_range.start as usize..footer_range.end as usize]
        .copy_from_slice(&padded_footer);

    // Ensure the patched file still passes `PARQUET_FILE` structural paging cleanly.
    let patched_layout = PARQUET_FILE.layout_bytes(&patched_bytes).unwrap();
    assert_eq!(patched_layout.page_count(), 5);
    assert_eq!(patched_layout.length(), patched_bytes.len() as u64);

    // Ensure sensitive bytes are absent from the entire patched file (data AND footer stats).
    assert!(!patched_bytes.windows(b"SENSITIVE-PII".len()).any(|w| w == b"SENSITIVE-PII"));

    let mut patched_reader = ParquetEventFile::open(Arc::from(patched_bytes)).unwrap();
    assert_eq!(patched_reader.page_count(), 3);
    assert_batches_equivalent(&rg0, &patched_reader.read_page(0).unwrap());
    assert_batches_equivalent(&rg1_all_redacted, &patched_reader.read_page(1).unwrap());
    assert_batches_equivalent(&rg2, &patched_reader.read_page(2).unwrap());
}

#[test]
fn event_file_and_hashed_writer_work_across_arrow_and_parquet() {
    assert_eq!(INDEXED_COLD_ROW_GROUP_ROWS, 16_384);
    assert_eq!(ARCHIVE_COLD_ROW_GROUP_ROWS, 65_536);

    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let page0 = build_event_batch(
        &[put_event(1, 100, 1, "alpha", Some(200)), put_event(2, 101, 2, "beta", Some(200))],
        Some(put_fields.clone()),
        None,
    )
    .unwrap();
    let page1 = build_event_batch(
        &[put_event(3, 102, 3, "gamma", Some(210))],
        Some(put_fields),
        None,
    )
    .unwrap();

    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let mut cursor = Cursor::new(Vec::new());
    let mut writer = ParquetEventWriter::new_hashed_bounded_reserved_with_options(
        &mut cursor,
        page0.schema_ref(),
        ParquetWriteOptions::archive_cold(),
        u64::MAX,
        &memory,
    )
    .unwrap();
    writer.write_event_page(&page0, &memory).unwrap();
    assert_eq!(writer.row_groups_written(), 1);
    writer.write_event_page(&page1, &memory).unwrap();
    assert_eq!(writer.row_groups_written(), 2);
    let (written_len, digest) = writer.finish_hashed().unwrap();
    let parquet_bytes = cursor.into_inner();
    assert_eq!(written_len, parquet_bytes.len() as u64);
    let expected_digest: [u8; 32] = Sha256::digest(&parquet_bytes).into();
    assert_eq!(digest, expected_digest);

    let arrow_bytes = write_file(page0.schema_ref(), &[page0.clone(), page1.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let mut arrow_reader = EventFile::from_buffer(Buffer::from(arrow_bytes)).unwrap();
    let mut parquet_reader = EventFile::from_buffer(Buffer::from(parquet_bytes.clone())).unwrap();
    assert_eq!(arrow_reader.page_count(), 2);
    assert_eq!(parquet_reader.page_count(), 2);

    for page_idx in 0..2 {
        let a = arrow_reader.read_page(page_idx).unwrap();
        let p = parquet_reader.read_page(page_idx).unwrap();
        assert_batches_equivalent(&a, &p);

        let (a_proj, _a_res) = arrow_reader
            .read_event_page_reserved(page_idx, &["body".into()], &memory)
            .unwrap();
        let (p_proj, _p_res) = parquet_reader
            .read_event_page_reserved(page_idx, &["body".into()], &memory)
            .unwrap();
        assert_batches_equivalent(&a_proj, &p_proj);
    }

    let mut from_reader = EventFile::from_reader(Cursor::new(parquet_bytes)).unwrap();
    from_reader.project_event_payload(&["body".into()]);
    assert_eq!(from_reader.format(), DataFormat::Parquet);
    let projected = from_reader.read_page(0).unwrap();
    let eb = EventBatch::new(projected).unwrap();
    assert!(matches!(eb.borrow_event(0).unwrap().put_text("body").unwrap(), PutText::Utf8("alpha")));
}
