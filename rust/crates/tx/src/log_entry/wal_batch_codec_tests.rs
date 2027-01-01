use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{Column, ColumnBatch};
use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::TimeUnit, value::Value};

use super::WalBatchCodec;

fn sample_wal_row(memory: &Arc<MemoryBudget>, id: i64, label: &str) -> ColumnBatch {
    let cols: Vec<(&str, Value)> = vec![
        ("_id", Value::I64(id)),
        ("tenant", Value::Utf8("org-42".into())),
        ("label", Value::Utf8(label.into())),
        ("amount", Value::Decimal(DecimalValue::new(99_500i128.to_be_bytes().to_vec(), 38, 2, 128).unwrap())),
        ("active", Value::Bool(true)),
        ("ts", Value::instant(1_700_000_000_000_000, TimeUnit::Microsecond, "UTC")),
    ];
    let mut columns = Vec::with_capacity(cols.len());
    for (name, val) in cols {
        let logical = val.logical_type().maybe();
        let field = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
        let array = rtdb_columnar::copy_array(&logical, &[val]).unwrap();
        columns.push(Column::Arrow { array, field, logical: Some(logical) });
    }
    ColumnBatch::settled(columns, 1, memory.reserve(1024).unwrap()).unwrap()
}

#[test]
fn wal_batch_codec_round_trips_compact_stream_and_legacy_batches_and_fails_closed_when_unregistered() {
    let memory = MemoryBudget::new(8 << 20);
    let writer_codec = WalBatchCodec::new();
    let row1 = sample_wal_row(&memory, 1, "first");
    let row2 = sample_wal_row(&memory, 2, "second");

    let mut legacy = rtdb_ipc::fragment::FragmentBytes::new(&memory);
    rtdb_format::encode_batch(&row1, &memory, &mut legacy).unwrap();
    let legacy_len = legacy.as_slice().len();

    let compact1 = writer_codec.encode_table_batch(7, 1, &row1, &memory).unwrap();
    let compact2 = writer_codec.encode_table_batch(7, 1, &row2, &memory).unwrap();
    assert!(compact1.as_slice().len() * 3 < legacy_len);
    assert!(legacy_len - compact1.as_slice().len() > 1_000);

    // Cold reader without the schema fails closed on compact REF frame.
    let cold_codec = WalBatchCodec::new();
    let err = cold_codec.decode_batches(compact1.clone(), &memory).err().unwrap();
    assert_eq!(err.code.name, "rtdb.query/fragment-decode");

    // Same cold reader decodes legacy self-describing Arrow IPC frames cleanly.
    let legacy_decoded = cold_codec.decode_batches(legacy.into_ipc_buffer(), &memory).unwrap();
    assert_eq!(legacy_decoded[0].columns[0].value(0).unwrap(), Value::I64(1));

    // Reader sharing the schema catalog decodes compact REF frames identically.
    let d1 = writer_codec.decode_batches(compact1, &memory).unwrap();
    let d2 = writer_codec.decode_batches(compact2, &memory).unwrap();
    assert_eq!(d1[0].columns[0].value(0).unwrap(), Value::I64(1));
    assert_eq!(d1[0].columns[2].value(0).unwrap(), Value::Utf8("first".into()));
    assert_eq!(d2[0].columns[0].value(0).unwrap(), Value::I64(2));
    assert_eq!(d2[0].columns[2].value(0).unwrap(), Value::Utf8("second".into()));

    // Self-contained DEF+REF stream replays on a brand-new cold codec with zero pre-shared state.
    let mut emitted = BTreeSet::new();
    let (def_frame, _) = writer_codec.encode_batch_stream(&row1, &mut emitted, &memory).unwrap();
    let (ref_frame, _) = writer_codec.encode_batch_stream(&row2, &mut emitted, &memory).unwrap();
    let combined = [def_frame.as_slice(), ref_frame.as_slice()].concat();
    drop((def_frame, ref_frame));
    let replayed = cold_codec.decode_batches(combined.into(), &memory).unwrap();
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0].columns[0].value(0).unwrap(), Value::I64(1));
    assert_eq!(replayed[1].columns[0].value(0).unwrap(), Value::I64(2));
    drop((legacy_decoded, d1, d2, replayed, row1, row2));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn wal_batch_codec_default_emits_def_once_per_segment_then_ref_and_replays_frame_by_frame() {
    let memory = MemoryBudget::new(8 << 20);
    let writer = WalBatchCodec::new();
    let row1 = sample_wal_row(&memory, 101, "one");
    let row2 = sample_wal_row(&memory, 102, "two");
    let row3 = sample_wal_row(&memory, 103, "three");

    let mut legacy = rtdb_ipc::fragment::FragmentBytes::new(&memory);
    rtdb_format::encode_batch(&row2, &memory, &mut legacy).unwrap();

    let f1 = writer.encode_table_batch_default(9, 1, &row1, &memory).unwrap();
    let f2 = writer.encode_table_batch_default(9, 1, &row2, &memory).unwrap();
    assert!(rtdb_format::batch_ipc::is_compact_def_frame(f1.as_slice()));
    assert!(rtdb_format::batch_ipc::is_compact_ref_frame(f2.as_slice()));
    assert!(legacy.as_slice().len() - f2.as_slice().len() > 1_000);

    // Cold follower/recovery decodes each WAL frame separately without pre-shared schemas.
    let cold = WalBatchCodec::new();
    let d1 = cold.decode_batches(f1, &memory).unwrap();
    let d2 = cold.decode_batches(f2, &memory).unwrap();
    assert_eq!(d1[0].columns[0].value(0).unwrap(), Value::I64(101));
    assert_eq!(d2[0].columns[0].value(0).unwrap(), Value::I64(102));

    // Segment reopen resets emitted tracking so the new segment starts self-contained with DEF.
    writer.reset_segment();
    let f3 = writer.encode_table_batch_default(9, 1, &row3, &memory).unwrap();
    assert!(rtdb_format::batch_ipc::is_compact_def_frame(f3.as_slice()));
    let fresh_segment_reader = WalBatchCodec::new();
    let d3 = fresh_segment_reader.decode_batches(f3, &memory).unwrap();
    assert_eq!(d3[0].columns[0].value(0).unwrap(), Value::I64(103));

    drop((legacy, d1, d2, d3, row1, row2, row3));
    assert_eq!(memory.used_bytes(), 0);
}
