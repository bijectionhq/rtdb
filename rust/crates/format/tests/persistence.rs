use rtdb_value::ordered::StructFields;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use rtdb_format::{basis, columns, event::{StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc};
use rtdb_format::table_keys::*;
use rtdb_value::ordered_hex::parse_lex_hex;
use rtdb_format::trie::proto as pb;
use rtdb_value::{coord::Version, position::{TxBasis, TxId}, time::{EventOp, Interval}, id::Iid, logical::{ListKind, LogicalType, RunEndWidth, ScalarType}, ordered_hex::lex_hex, timestamp::Timestamp, value::Value};

#[test]
fn lexicographic_hex_preserves_numeric_order_and_width_boundaries() {
    let values = [0, 1, 15, 16, 255, 256, 4095, 4096, i64::MAX as u64];
    let encoded: Vec<_> = values.into_iter().map(lex_hex).collect();
    assert_eq!(encoded[..6], ["00", "01", "0f", "110", "1ff", "2100"]);
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    for (value, encoded) in values.into_iter().zip(encoded) { assert_eq!(parse_lex_hex(&encoded).unwrap(), value); }
    for bad in ["", "0", "000", "1f", "100", "g0"] { assert!(parse_lex_hex(bad).is_err(), "{bad}"); }
}

#[test]
fn a_tables_objects_live_under_its_oid() {
    let slug = TableSlug::for_oid(16_384);
    assert_eq!(slug.as_str(), "16384");
    let key: TrieKey = "l02-r20260501-p03-b110".parse().unwrap();
    assert_eq!(key.level(), 2);
    assert_eq!(key.part(), [0, 3]);
    assert_eq!(key.through(), Version(16));
    assert_eq!(key.to_string(), "l02-r20260501-p03-b110");
    assert_eq!(slug.data_key(&key), "tables/16384/data/l02-r20260501-p03-b110.arrow");
    assert!(TableSlug::recorded("../other").is_err());
}

#[test]
fn a_tries_artefacts_live_under_one_prefix_of_its_own() {
    let slug = TableSlug::for_oid(16_384);
    let key: TrieKey = "l01-rc-b03".parse().unwrap();
    let id = ArtefactId::new(16_390, "simple.a1p2f16");
    let artefact = slug.artefact_key(&key, "search", &id, 2).unwrap();
    assert_eq!(artefact, "tables/16384/artefacts/l01-rc-b03/search/16390~simple.a1p2f16-v2.bin");
    assert!(artefact.starts_with(&format!("{}/", slug.artefact_prefix(&key))));
    let other: TrieKey = "l02-rc-p0-b03".parse().unwrap();
    assert!(!slug.artefact_key(&other, "search", &id, 2).unwrap().starts_with(&format!("{}/", slug.artefact_prefix(&key))));
    for bad in ["", ".", "..", "a/b", "a\\b"] {
        assert!(slug.artefact_key(&key, bad, &id, 2).is_err(), "{bad:?}");
        assert!(slug.artefact_key(&key, "search", &ArtefactId::new(16_390, bad), 2).is_err(), "{bad:?}");
    }
}

#[test]
fn an_artefact_key_names_the_trie_kind_definition_and_version_it_was_made_from() {
    let slug = TableSlug::for_oid(16_384);
    let key: TrieKey = "l01-rc-b03".parse().unwrap();
    for (id, version) in [(ArtefactId::new(16_390, "a1f3"), 2), (ArtefactId::new(16_391, "with-v-inside"), 7), (ArtefactId::new(0, "headers-2"), -1)] {
        let artefact = slug.artefact_key(&key, "search", &id, version).unwrap();
        assert!(artefact.starts_with(&format!("{}/", slug.artefacts_prefix())));
        assert_eq!(slug.parse_artefact_key(&artefact), Some((ArtefactOwner::Trie(key.clone()), "search".into(), id, version)), "{artefact}");
    }
    let group = "l03-rc-p21-b07".parse::<TrieKey>().unwrap().part_group().unwrap();
    let id = ArtefactId::new(16_390, "f3");
    let artefact = slug.owner_artefact_key(&ArtefactOwner::Group(group.clone()), "search", &id, 3).unwrap();
    assert_eq!(artefact, "tables/16384/artefacts/g03-rc-p2-b07/search/16390~f3-v3.bin");
    assert_eq!(slug.parse_artefact_key(&artefact), Some((ArtefactOwner::Group(group), "search".into(), id, 3)));
    for stray in ["tables/16384/artefacts/l01-rc-b03/search/16390~f3-v2.tmp", "tables/16384/artefacts/l01-rc-b03/16390~f3-v2.bin",
        "tables/16384/artefacts/l01-rc-b03/search/x/16390~f3-v2.bin", "tables/16385/artefacts/l01-rc-b03/search/16390~f3-v2.bin",
        "tables/16384/artefacts/not-a-trie/search/16390~f3-v2.bin", "tables/16384/artefacts/l01-rc-b03/search/16390~f3-v02.bin",
        "tables/16384/artefacts/g01-rc-b03/search/16390~f3-v2.bin", "tables/16384/artefacts/g02-r20200106-b03/search/16390~f3-v2.bin",
        "tables/16384/artefacts/l01-rc-b03/search/docs-v2.bin", "tables/16384/artefacts/l01-rc-b03/search/docs~f3-v2.bin",
        "tables/16384/artefacts/l01-rc-b03/search/016390~f3-v2.bin"] {
        assert_eq!(slug.parse_artefact_key(stray), None, "{stray}");
    }
}

#[test]
fn a_tiered_trie_belongs_to_the_partition_group_of_its_siblings() {
    let group = |key: &str| key.parse::<TrieKey>().unwrap().part_group();
    let l2c = group("l02-rc-p2-b05").unwrap();
    assert_eq!(l2c.to_string(), "g02-rc-b05");
    assert_eq!(l2c.members().iter().map(ToString::to_string).collect::<Vec<_>>(), ["l02-rc-p0-b05", "l02-rc-p1-b05", "l02-rc-p2-b05", "l02-rc-p3-b05"]);
    assert_eq!(l2c.to_string().parse::<PartGroup>().unwrap(), l2c);
    for member in l2c.members() { assert_eq!(member.part_group().as_ref(), Some(&l2c)); }
    let l3h = group("l03-r20200106-p1-b12a").unwrap();
    assert_eq!(l3h.to_string(), "g03-r20200106-b12a");
    assert_eq!(l3h.to_string().parse::<PartGroup>().unwrap(), l3h);
    assert_eq!(group("l04-rc-p013-b01").unwrap().members()[3].to_string(), "l04-rc-p013-b01");
    for untiered in ["l00-rc-b00", "l01-rc-b03", "l01-r20200106-b03", "l02-r20200106-b03"] { assert_eq!(group(untiered), None, "{untiered}"); }
    for bad in ["g00-rc-b00", "g01-rc-b03", "g02-r20200106-b03", "l02-rc-b05", "g02-rc-p-b05"] { assert!(bad.parse::<PartGroup>().is_err(), "{bad}"); }
}

#[test]
fn a_record_names_its_tries_object_or_its_groups() {
    let slug = TableSlug::recorded("public$docs").unwrap();
    let record = |scope: pb::ArtefactScope| pb::ArtefactRecord { kind: Some("search".into()), definition_ordinal: Some(16_390), encoding: Some("docs".into()), definition_version: Some(1), scope: Some(scope as i32), ..Default::default() };
    let member: TrieKey = "l02-rc-p1-b05".parse().unwrap();
    assert_eq!(rtdb_format::table_keys::recorded_artefact_key(&slug, &member, &record(pb::ArtefactScope::Trie)).unwrap(), "tables/public$docs/artefacts/l02-rc-p1-b05/search/16390~docs-v1.bin");
    assert_eq!(rtdb_format::table_keys::recorded_artefact_key(&slug, &member, &record(pb::ArtefactScope::PartGroup)).unwrap(), "tables/public$docs/artefacts/g02-rc-b05/search/16390~docs-v1.bin");
    assert_eq!(rtdb_format::table_keys::recorded_artefact_key(&slug, &member, &pb::ArtefactRecord { scope: None, ..record(pb::ArtefactScope::Trie) }).unwrap(), "tables/public$docs/artefacts/l02-rc-p1-b05/search/16390~docs-v1.bin", "a record without a scope is its trie's");
    assert!(rtdb_format::table_keys::recorded_artefact_key(&slug, &"l01-rc-b05".parse().unwrap(), &record(pb::ArtefactScope::PartGroup)).is_err(), "a trie outside every group has no group object");
}

#[test]
fn trie_recency_keys_preserve_the_nonnegative_java_calendar_range() {
    use rtdb_value::calendar::CivilDate;
    for (date, text) in [
        (CivilDate::from_ymd(0, 1, 1).unwrap(), "l01-r00000101-b00"),
        (CivilDate::from_ymd(280_000, 2, 29).unwrap(), "l01-r2800000229-b00"),
        (CivilDate::MAX, "l01-r9999999991231-b00"),
    ] {
        let key = TrieKey::new(1, Some(date), vec![], Version(0)).unwrap();
        assert_eq!(key.to_string(), text);
        assert_eq!(text.parse::<TrieKey>().unwrap(), key);
        assert_eq!(serde_json::to_value(&key).unwrap()["recency"], serde_json::Value::String(date.to_string()));
    }
    assert!(TrieKey::new(1, Some(CivilDate::MIN), vec![], Version(0)).is_err());
    for key in ["l01-r10000000000101-b00", "l01-r-00010101-b00"] {
        assert!(key.parse::<TrieKey>().is_err(), "{key}");
    }
}

#[test]
fn a_trie_key_has_one_spelling_and_a_far_date_may_carry_its_old_sign() {
    use rtdb_value::calendar::CivilDate;
    for (encoded, year) in [("10001", 10_001), ("280000", 280_000), ("999999999", 999_999_999)] {
        for sign in ["", "+"] {
            let key: TrieKey = format!("l01-r{sign}{encoded}0101-b00").parse().unwrap();
            assert_eq!(key.recency(), Some(CivilDate::from_ymd(year, 1, 1).unwrap()));
            assert_eq!(key.to_string(), format!("l01-r{encoded}0101-b00"));
        }
    }
    for key in ["l01-rc-b11A", "l0A-rc-b00", "l01-rc-b00-e0A"] {
        assert!(key.to_ascii_lowercase().parse::<TrieKey>().is_ok_and(|parsed| parsed.to_string() == key.to_ascii_lowercase()), "{key}");
        assert!(key.parse::<TrieKey>().is_err(), "{key}");
    }
    for recency in ["00101", "10101", "010101", "0010101", "000010101", "+00010101", "+20200101", "+000010101", "+099990101", "+c",
        "20200230", "20210229", "19000229", "20000231", "20200431", "2800000231", "+2800000231", "0101", "00000000010101", "20200001", "20201301", "20200100", "20200132", "20200299", "2020+101", "202001+1", "++20200101", "-20200101", "+", " 20200101", "20200101 ", "2020a101"] {
        assert!(format!("l01-r{recency}-b00").parse::<TrieKey>().is_err(), "{recency}");
    }
}

#[test]
fn await_tokens_keep_partition_order() {
    let tx = TxBasis { databases: BTreeMap::from([("xtdb".into(), vec![TxId(0), TxId(42)])]) };
    assert_eq!(basis::decode_tx_basis(&basis::encode_tx_basis(&tx)).unwrap(), tx);
    assert!(basis::decode_tx_basis("invalid%%").is_err());
}

#[test]
fn nested_column_types_keep_bottom_null_and_missing_distinct() {
    let ty = LogicalType::Struct(StructFields::from([
        ("bottom".into(), LogicalType::Nothing),
        ("nullable".into(), LogicalType::Scalar(ScalarType::I64).maybe()),
        ("null".into(), LogicalType::Null),
        ("mixed".into(), LogicalType::from_legs([LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8)])),
        ("set".into(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Keyword)) }),
    ]));
    let encoded = columns::column_from_type(&ty, Some(vec![1, 2, 3])).unwrap();
    assert_eq!(columns::logical_type(&encoded).unwrap(), ty);
    assert_eq!(encoded.hll.as_deref(), Some([1, 2, 3].as_slice()));
}

fn events() -> Vec<StoredEvent> {
    vec![
        StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(3), valid_time: Interval::ALL, operation: StoredOperation::Erase, recency: None },
        StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(2), valid_time: Interval::from_micros(10, 20).unwrap(), operation: StoredOperation::DELETE, recency: None },
        StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::from_micros(0, 100).unwrap(), operation: StoredOperation::Put(StructFields::from([("price".into(), Value::I64(12))])), recency: None },
        StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([2; 16]), system_from: Timestamp(1), valid_time: Interval::from_micros(0, 100).unwrap(), operation: StoredOperation::Put(StructFields::from([("price".into(), Value::I64(7))])), recency: None },
    ]
}

#[test]
fn every_iid_run_row_survives_arrow_file_and_stream_roundtrips() {
    let events = events();
    for encoding in [None, Some(RunEndWidth::I16), Some(RunEndWidth::I32), Some(RunEndWidth::I64)] {
        let batch = build_event_batch(&events, Some(StructFields::from([("price".into(), LogicalType::Scalar(ScalarType::I64))])), encoding).unwrap();
        let bytes = ipc::write_file(batch.schema().as_ref(), &[batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut file = ipc::ArrowFile::open(bytes.into(), None).unwrap();
        let decoded = EventBatch::new(file.read_page(0).unwrap()).unwrap();
        assert_eq!(decoded.header(0).unwrap().op, EventOp::Erase);
        assert_eq!(decoded.header(1).unwrap().op, EventOp::Delete);
        for (row, event) in events.iter().enumerate() { assert_eq!(&decoded.read_event(row).unwrap(), event); }
        let bytes = ipc::write_stream(batch.schema().as_ref(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert_eq!(&bytes[bytes.len() - 4..], &[0, 0, 0, 0]);
        let (_, pages) = ipc::read_stream(Arc::from(bytes)).unwrap();
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].num_rows(), 4);
        assert_eq!(pages[0].column(0).len(), 4);
    }
}

fn uuid_fields(field: &arrow_schema::Field) -> Vec<arrow_schema::Field> {
    use arrow_schema::DataType;
    let children: Vec<_> = match field.data_type() {
        DataType::Struct(fields) => fields.iter().cloned().collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, field)| Arc::clone(field)).collect(),
        DataType::List(field) | DataType::Map(field, _) => vec![Arc::clone(field)],
        _ => vec![],
    };
    let own = (field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY).map(String::as_str) == Some(rtdb_columnar::ExtensionType::Uuid.name())).then(|| field.clone());
    own.into_iter().chain(children.iter().flat_map(|child| uuid_fields(child))).collect()
}

fn assert_jvm_uuid_field(field: &arrow_schema::Field) {
    assert_eq!(field.data_type(), &arrow_schema::DataType::FixedSizeBinary(16));
    assert_eq!(field.metadata().get(rtdb_columnar::EXTENSION_METADATA_KEY).map(String::as_str), Some(""));
}

#[test]
fn uuid_columns_round_trip_through_arrow_file_and_stream() {
    let logical = LogicalType::Scalar(ScalarType::Uuid).maybe();
    let cells = vec![Value::Uuid([0; 16]), Value::Null, Value::Uuid([0xff; 16]), Value::Uuid(std::array::from_fn(|index| index as u8))];
    let field = rtdb_columnar::to_field("id", &logical).unwrap();
    assert_jvm_uuid_field(&field);
    let schema = arrow_schema::Schema::new(vec![field]);
    let page = arrow_array::RecordBatch::try_new(Arc::new(schema.clone()), vec![rtdb_columnar::build_array(&logical, &cells).unwrap()]).unwrap();
    let read_back = |page: &arrow_array::RecordBatch| {
        assert_eq!(uuid_fields(page.schema().field(0)).len(), 1);
        assert_jvm_uuid_field(page.schema().field(0));
        assert_eq!(rtdb_columnar::from_field(page.schema().field(0)).unwrap(), logical);
        (0..page.num_rows()).map(|row| rtdb_columnar::read_value(page.schema().field(0), page.column(0).as_ref(), row).unwrap()).collect::<Vec<_>>()
    };
    let mut file = ipc::ArrowFile::open(ipc::write_file(&schema, &[page.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into(), None).unwrap();
    assert_eq!(read_back(&file.read_page(0).unwrap()), cells);
    let (stream_schema, pages) = ipc::read_stream(Arc::from(ipc::write_stream(&schema, &[page], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap())).unwrap();
    assert_jvm_uuid_field(stream_schema.field(0));
    assert_eq!(pages.len(), 1);
    assert_eq!(read_back(&pages[0]), cells);
}

#[test]
fn uuid_put_documents_are_read_back_through_the_event_schema() {
    let uuid = Value::Uuid(std::array::from_fn(|index| 0xa0 | index as u8));
    let put = |iid: u8, id: Value| StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(1), valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("ref".into(), id)])), recency: None };
    let events = vec![put(1, uuid), put(2, Value::Null), put(3, Value::Uuid([0; 16]))];
    let fields = BTreeMap::from([("ref".into(), LogicalType::Scalar(ScalarType::Uuid).maybe())]);
    let batch = build_event_batch(&events, Some(fields.into()), None).unwrap();
    let bytes = ipc::write_file(batch.schema().as_ref(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut file = ipc::ArrowFile::open(bytes.into(), None).unwrap();
    let uuids: Vec<_> = file.schema().fields().iter().flat_map(|field| uuid_fields(field)).collect();
    assert_eq!(uuids.len(), 1);
    assert_jvm_uuid_field(&uuids[0]);
    let decoded = EventBatch::new(file.read_page(0).unwrap()).unwrap();
    for (row, event) in events.iter().enumerate() { assert_eq!(&decoded.read_event(row).unwrap(), event); }
}

fn operation_legs(batch: &arrow_array::RecordBatch) -> Vec<String> {
    let arrow_schema::DataType::Union(legs, _) = batch.schema().field_with_name("op").unwrap().data_type().clone() else { panic!("op is a union") };
    legs.iter().map(|(_, leg)| leg.name().clone()).collect()
}

#[test]
fn live_and_compacted_pages_share_the_operation_union_order() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
    let fields = || Some(StructFields::from([("price".into(), LogicalType::Scalar(ScalarType::I64))]));
    let live = rtdb_format::batch::owned_event_batch(&events(), fields(), false, &memory).unwrap();
    assert_eq!(operation_legs(live.as_record_batch()), ["delete", "erase", "put"]);
    let decoded = EventBatch::new(live.as_record_batch().clone()).unwrap();
    for (row, event) in events().iter().enumerate() { assert_eq!(&decoded.read_event(row).unwrap(), event); }

    let deletes: Vec<_> = events().into_iter().filter(|event| !matches!(event.operation, StoredOperation::Put(_))).collect();
    let without_puts = rtdb_format::batch::owned_event_batch(&deletes, Some(StructFields::new()), false, &memory).unwrap();
    assert_eq!(operation_legs(without_puts.as_record_batch()), ["delete", "erase"]);

    let compacted = build_event_batch(&events(), fields(), None).unwrap();
    assert_eq!(operation_legs(&compacted), operation_legs(live.as_record_batch()));
    let decoded = EventBatch::new(compacted).unwrap();
    for (row, event) in events().iter().enumerate() { assert_eq!(&decoded.read_event(row).unwrap(), event); }
}

#[test]
fn put_columns_keep_the_order_their_fields_were_first_seen() {
    let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("system_time".into(), LogicalType::Scalar(ScalarType::I64)), ("committed".into(), LogicalType::Scalar(ScalarType::Bool))]);
    let put = StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("system_time".into(), Value::I64(2)), ("committed".into(), Value::Bool(true))])) };
    let batch = build_event_batch(&[put], Some(fields), None).unwrap();
    let arrow_schema::DataType::Union(legs, _) = batch.schema().field_with_name("op").unwrap().data_type().clone() else { panic!("op is a union") };
    let (_, put) = legs.iter().find(|(_, leg)| leg.name() == "put").unwrap();
    let arrow_schema::DataType::Struct(columns) = put.data_type() else { panic!("put is a struct") };
    assert_eq!(columns.iter().map(|column| column.name().as_str()).collect::<Vec<_>>(), ["_id", "system_time", "committed"]);
}

#[test]
fn a_compaction_output_is_named_through_the_highest_of_its_inputs() {
    let inputs = [TrieKey::l0(Version(3)).unwrap(), TrieKey::new(1, None, Vec::new(), Version(7)).unwrap(), TrieKey::l0(Version(5)).unwrap()];
    let output = TrieKey::compacted(1, None, Vec::new(), &inputs).unwrap();
    assert_eq!(output.through(), Version(7));
    assert!(inputs.iter().all(|input| output.through() >= input.through()));
    assert!(TrieKey::compacted(1, None, Vec::new(), &[]).is_err(), "an output with no input has no position");
    assert!(TrieKey::compacted(0, None, Vec::new(), &inputs).is_err(), "level 0 is a flush, never a compaction");
}

#[test]
fn a_dated_run_may_hold_a_current_version_until_its_date() {
    const DAY: i64 = 86_400_000_000;
    let holds = |key: &str, floor: i64| key.parse::<TrieKey>().unwrap().may_hold_at(rtdb_value::timestamp::Timestamp(floor));
    assert!(holds("l02-r19700202-b00", 32 * DAY - 1));
    assert!(!holds("l02-r19700202-b00", 32 * DAY), "no version is current at the instant its recency names");
    assert!(holds("l01-rc-b00", i64::MAX) && holds("l00-rc-b00", i64::MAX), "a file without a date bounds nothing");
}
