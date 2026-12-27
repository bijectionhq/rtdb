use std::io::Cursor;

use rtdb_format::{
    batch::{EventBatch, build_event_batch},
    event::{StoredEvent, StoredOperation},
    parquet::write_parquet_file,
};
use rtdb_ipc::write_file;
use rtdb_value::{
    id::Iid,
    logical::{LogicalType, ScalarType},
    ordered::StructFields,
    time::Interval,
    timestamp::Timestamp,
    value::Value,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::io::{open_event_input, read_event_page};
use rtdb_format::DataFormat;

fn sample_batch() -> arrow_array::RecordBatch {
    let fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("name".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let events = vec![
        StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::ALL,
            recency: Some(Timestamp(200)),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("name".into(), Value::Utf8("alice".into())),
            ])),
        },
        StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([2; 16]),
            system_from: Timestamp(110),
            valid_time: Interval::ALL,
            recency: Some(Timestamp(210)),
            operation: StoredOperation::DELETE,
        },
    ];
    build_event_batch(&events, Some(fields), None).unwrap()
}

#[test]
fn open_event_input_and_read_event_page_match_across_arrow_and_parquet() {
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let batch = sample_batch();

    let arrow_bytes = write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let parquet_bytes = write_parquet_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

    let (mut arrow_reader, _arrow_res) = open_event_input(Cursor::new(arrow_bytes), &memory).unwrap();
    let (mut parquet_reader, _parquet_res) = open_event_input(Cursor::new(parquet_bytes), &memory).unwrap();

    assert_eq!(arrow_reader.format(), DataFormat::ArrowIpc);
    assert_eq!(parquet_reader.format(), DataFormat::Parquet);
    assert_eq!(arrow_reader.page_count(), 1);
    assert_eq!(parquet_reader.page_count(), 1);

    let arrow_funded = read_event_page(&mut arrow_reader, 0, &memory).unwrap();
    let parquet_funded = read_event_page(&mut parquet_reader, 0, &memory).unwrap();

    let arrow_events = EventBatch::new(arrow_funded.as_record_batch().clone()).unwrap();
    let parquet_events = EventBatch::new(parquet_funded.as_record_batch().clone()).unwrap();

    assert_eq!(arrow_events.len(), parquet_events.len());
    for row in 0..arrow_events.len() {
        assert_eq!(arrow_events.read_event(row).unwrap(), parquet_events.read_event(row).unwrap());
    }
}
