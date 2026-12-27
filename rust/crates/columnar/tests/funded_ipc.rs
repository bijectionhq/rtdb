use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_array::types::Int32Type;
use rtdb_arrow_ipc::CompressionType;
use rtdb_arrow_ipc::writer::{
    CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions,
};
use arrow_schema::{DataType, Field, Schema};
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::ipc::{
    copy_into_funded_ipc_body, decode_funded_dictionary_values, decode_funded_record_batch,
};
use rtdb_columnar::{
    FundedColumn, FundedColumnBuilder, FundedInt64Builder, FundedStringBuilder,
    FundedStringDictionaryBuilder,
};

fn encode_batch(
    batch: &RecordBatch,
    compression: Option<CompressionType>,
) -> (Vec<EncodedData>, EncodedData) {
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap();
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let _schema = generator.schema_to_bytes_with_dictionary_tracker(
        batch.schema_ref(),
        &mut tracker,
        &options,
    );
    generator
        .encode(batch, &mut tracker, &options, &mut CompressionContext::default())
        .unwrap()
}

fn sample_batch(rows: usize) -> RecordBatch {
    let budget = MemoryBudget::new(4 * 1024 * 1024);
    let credit = Credit::new(&budget);
    let mut nums = FundedInt64Builder::new(&credit);
    let mut labels = FundedStringBuilder::new(&credit);
    for i in 0..rows {
        nums.append_value(i as i64 * 17).unwrap();
        labels.append_value(&format!("row-{i:04}-payload")).unwrap();
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::clone(nums.finish().unwrap().array()),
            Arc::clone(labels.finish().unwrap().array()),
        ],
    )
    .unwrap()
}

#[test]
fn uncompressed_ipc_decode_stays_zero_copy_on_body_owner() {
    let source = sample_batch(128);
    let (_, encoded) = encode_batch(&source, None);
    let budget = MemoryBudget::new(4 * 1024 * 1024);

    let (body, body_owner) = copy_into_funded_ipc_body(&encoded.arrow_data, &budget, None).unwrap();
    let body_owner = body_owner.expect("non-empty IPC body has an owner");
    let body_bytes = body_owner.charged_bytes();
    assert_eq!(budget.used_bytes(), body_bytes);

    let message = rtdb_arrow_ipc::root_as_message(&encoded.ipc_message).unwrap();
    let ipc_batch = message.header_as_record_batch().unwrap();
    let decoded = decode_funded_record_batch(
        &body,
        Some(&body_owner),
        ipc_batch,
        source.schema(),
        &BTreeMap::new(),
        None,
        &message.version(),
        &budget,
        None,
    )
    .unwrap();

    assert_eq!(decoded.as_record_batch(), &source);
    assert_eq!(decoded.retained_bytes(), body_bytes);
    assert_eq!(budget.used_bytes(), body_bytes);

    drop((body, body_owner));
    assert_eq!(budget.used_bytes(), body_bytes);
    drop(decoded);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn compressed_ipc_decode_funds_lz4_and_zstd_directly_and_releases_on_projection() {
    let source = sample_batch(512);
    for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
        let (_, encoded) = encode_batch(&source, Some(codec));
        let budget = MemoryBudget::new(8 * 1024 * 1024);

        let (body, body_owner) =
            copy_into_funded_ipc_body(&encoded.arrow_data, &budget, None).unwrap();
        let message = rtdb_arrow_ipc::root_as_message(&encoded.ipc_message).unwrap();
        let ipc_batch = message.header_as_record_batch().unwrap();
        let decoded = decode_funded_record_batch(
            &body,
            body_owner.as_ref(),
            ipc_batch,
            source.schema(),
            &BTreeMap::new(),
            None,
            &message.version(),
            &budget,
            None,
        )
        .unwrap();

        assert_eq!(decoded.as_record_batch(), &source);
        drop((body, body_owner));
        let full_retained = decoded.retained_bytes();
        assert!(full_retained > 0);
        assert_eq!(budget.used_bytes(), full_retained);

        let projected = decoded.project(&[0]).unwrap();
        drop(decoded);
        let projected_retained = projected.retained_bytes();
        assert!(projected_retained > 0);
        assert!(projected_retained < full_retained);
        assert_eq!(budget.used_bytes(), projected_retained);

        drop(projected);
        assert_eq!(budget.used_bytes(), 0);
    }
}

#[test]
fn misaligned_ipc_body_realigns_through_funded_allocator() {
    let source = sample_batch(64);
    let (_, encoded) = encode_batch(&source, None);
    let budget = MemoryBudget::new(4 * 1024 * 1024);

    // Prefix with 1 byte so the sliced body pointer is misaligned for i64 / i32 buffers.
    let mut prefixed = Vec::with_capacity(1 + encoded.arrow_data.len());
    prefixed.push(0u8);
    prefixed.extend_from_slice(&encoded.arrow_data);
    let (padded_body, body_owner) = copy_into_funded_ipc_body(&prefixed, &budget, None).unwrap();
    let misaligned = padded_body.slice(1);
    assert_ne!(misaligned.as_ptr().align_offset(std::mem::align_of::<i64>()), 0);

    let message = rtdb_arrow_ipc::root_as_message(&encoded.ipc_message).unwrap();
    let ipc_batch = message.header_as_record_batch().unwrap();
    let decoded = decode_funded_record_batch(
        &misaligned,
        body_owner.as_ref(),
        ipc_batch,
        source.schema(),
        &BTreeMap::new(),
        None,
        &message.version(),
        &budget,
        None,
    )
    .unwrap();

    assert_eq!(decoded.as_record_batch(), &source);
    let n_col = decoded
        .column(0)
        .unwrap()
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(n_col.value(5), 85);

    drop((padded_body, misaligned, body_owner));
    assert_eq!(budget.used_bytes(), decoded.retained_bytes());
    drop(decoded);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn tight_budget_refuses_compressed_ipc_decode_with_budget_exceeded() {
    let source = sample_batch(1024);
    let (_, encoded) = encode_batch(&source, Some(CompressionType::ZSTD));

    let body_budget = MemoryBudget::new(4 * 1024 * 1024);
    let (body, body_owner) =
        copy_into_funded_ipc_body(&encoded.arrow_data, &body_budget, None).unwrap();

    let tight_budget = MemoryBudget::new(128);
    let message = rtdb_arrow_ipc::root_as_message(&encoded.ipc_message).unwrap();
    let ipc_batch = message.header_as_record_batch().unwrap();
    let err = decode_funded_record_batch(
        &body,
        body_owner.as_ref(),
        ipc_batch,
        source.schema(),
        &BTreeMap::new(),
        None,
        &message.version(),
        &tight_budget,
        None,
    )
    .unwrap_err();

    assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(tight_budget.used_bytes(), 0);
    drop((body, body_owner));
    assert_eq!(body_budget.used_bytes(), 0);
}

#[test]
fn funded_dictionary_and_record_batch_decode_attribute_owners_cleanly() {
    let source_budget = MemoryBudget::new(4 * 1024 * 1024);
    let credit = Credit::new(&source_budget);
    let mut dict = FundedStringDictionaryBuilder::<Int32Type>::new(&credit);
    dict.append_value("alpha").unwrap();
    dict.append_value("beta").unwrap();
    dict.append_value("alpha").unwrap();
    let tag_col = dict.finish().unwrap();
    let batch = RecordBatch::try_from_iter([
        ("tag", Arc::clone(tag_col.array())),
        ("text", Arc::new(StringArray::from(vec!["x", "y", "z"])) as ArrayRef),
    ])
    .unwrap();

    let (dict_frames, record_frame) = encode_batch(&batch, Some(CompressionType::LZ4_FRAME));
    let budget = MemoryBudget::new(4 * 1024 * 1024);
    let mut dictionaries: BTreeMap<i64, FundedColumn> = BTreeMap::new();

    for frame in &dict_frames {
        let (body, owner) = copy_into_funded_ipc_body(&frame.arrow_data, &budget, None).unwrap();
        let message = rtdb_arrow_ipc::root_as_message(&frame.ipc_message).unwrap();
        let dict_batch = message.header_as_dictionary_batch().unwrap();
        let id = dict_batch.id();
        let col = decode_funded_dictionary_values(
            &body,
            owner.as_ref(),
            dict_batch,
            batch.schema().as_ref(),
            &dictionaries,
            &message.version(),
            &budget,
            None,
        )
        .unwrap();
        dictionaries.insert(id, col);
    }

    let (body, owner) =
        copy_into_funded_ipc_body(&record_frame.arrow_data, &budget, None).unwrap();
    let message = rtdb_arrow_ipc::root_as_message(&record_frame.ipc_message).unwrap();
    let ipc_batch = message.header_as_record_batch().unwrap();
    let decoded = decode_funded_record_batch(
        &body,
        owner.as_ref(),
        ipc_batch,
        batch.schema(),
        &dictionaries,
        None,
        &message.version(),
        &budget,
        None,
    )
    .unwrap();

    assert_eq!(decoded.as_record_batch(), &batch);
    drop((body, owner, dictionaries));
    assert_eq!(budget.used_bytes(), decoded.retained_bytes());
    drop(decoded);
    assert_eq!(budget.used_bytes(), 0);
}
