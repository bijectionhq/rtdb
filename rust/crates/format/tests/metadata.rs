use rtdb_value::error::public;
use rtdb_storage_encoding::ordered::StructFields;
use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_format::bloom::{BloomFilter, hashes};
use rtdb_format::metadata::{LeafColumns, MetadataFile, MetadataNode};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::timestamp::Timestamp};

#[test]
fn bloom_matches_portable_roaring_without_run_containers() {
    let mut bloom = BloomFilter::default();
    bloom.insert_hashes(1, 1);
    bloom.insert_hashes(1, 1);
    let bytes = bloom.to_bytes().unwrap();
    assert_eq!(bytes, [58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 4, 0, 16, 0, 0, 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0]);
    assert_eq!(BloomFilter::from_bytes(&bytes).unwrap(), bloom);
    assert!(bloom.contains_hashes(1, 1));
    assert!(!bloom.contains_hashes(2, 2));
    assert_eq!(bloom.cardinality(), 5);
    assert_eq!(hashes(-1, i32::MAX), [4_194_303, 4_194_302, 4_194_301, 4_194_300, 4_194_299]);
}

fn columns() -> Vec<Value> {
    vec![Value::Struct(StructFields::from([
        ("col-name".into(), Value::Utf8("_iid".into())),
        ("root-col?".into(), Value::Bool(true)),
        ("count".into(), Value::I64(2)),
        ("bytes".into(), Value::Struct(StructFields::from([
            ("bloom".into(), Value::Binary(BloomFilter::default().to_bytes().unwrap())),
            ("min".into(), Value::Null),
            ("max".into(), Value::Null),
        ]))),
    ]))]
}

#[test]
fn metadata_roundtrip_retains_iid_and_recency_branch_order() {
    let nodes = vec![
        MetadataNode::Leaf { data_page_index: 0, columns: LeafColumns::new(columns()) },
        MetadataNode::Leaf { data_page_index: 1, columns: LeafColumns::new(columns()) },
        MetadataNode::IidBranch(vec![None, Some(0), None, Some(1)]),
        MetadataNode::Leaf { data_page_index: 2, columns: LeafColumns::new(columns()) },
        MetadataNode::RecencyBranch(vec![(Timestamp(100), 2), (Timestamp::MAX, 3)]),
    ];
    let original = MetadataFile::from_nodes(nodes.clone(), true).unwrap();
    let loaded = MetadataFile::read(Arc::from(original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap())).unwrap();
    assert_eq!(loaded.nodes(), &nodes);
    assert_eq!(loaded.leaves(), [(vec![1], 0), (vec![3], 1), (vec![], 2)]);
    assert_eq!(loaded.schema(), original.schema());
    assert_eq!(loaded.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(), original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
}

#[test]
fn imported_metadata_rewrites_raw_decimal_cells_without_declared_precision_validation() {
    for precision in [-1, 1, 256, i32::MAX] {
        let mut columns = columns();
        let Value::Struct(column) = &mut columns[0] else { panic!("Expected column metadata") };
        column.insert("decimal-value".into(), Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(123i128.to_be_bytes().to_vec(), precision, i32::MAX, 128).unwrap()));
        let original = MetadataFile::from_nodes(vec![MetadataNode::Leaf { data_page_index: 0, columns: LeafColumns::new(columns) }], false).unwrap();
        let bytes = original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let loaded = MetadataFile::read(bytes.clone().into()).unwrap();
        assert_eq!(loaded.nodes(), original.nodes());
        assert_eq!(loaded.schema(), original.schema());
        assert_eq!(loaded.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(), bytes);
    }
}

/// Writes IID branches over `nodes` up to one root.
fn branch_over(builder: &mut rtdb_format::metadata::MetadataBuilder, mut nodes: Vec<usize>) {
    while nodes.len() > 1 {
        nodes = nodes.chunks(4).map(|children| {
            builder.write_iid_branch(std::array::from_fn(|slot| children.get(slot).copied())).unwrap()
        }).collect();
    }
}

#[test]
fn stored_metadata_that_does_not_lead_to_each_page_once_is_a_corrupt_object() {
    use rtdb_value::error::Kind;

    let leaf = |data_page_index| MetadataNode::Leaf { data_page_index, columns: LeafColumns::new(columns()) };
    let read = |nodes: Vec<MetadataNode>| {
        let bytes = MetadataFile::from_nodes(nodes, false).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        MetadataFile::read(bytes.into()).map(|file| file.nodes().len())
    };
    let over = |children: [Option<usize>; 4]| MetadataNode::IidBranch(children.to_vec());
    assert_eq!(read(vec![leaf(1), leaf(0), over([Some(0), None, Some(1), None])]).unwrap(), 3);
    for (nodes, place, at) in [
        (vec![leaf(0), leaf(1), over([Some(0), None, None, None])], "node", 1),
        (vec![leaf(0), leaf(1)], "node", 0),
        (vec![leaf(0), over([Some(0), Some(0), None, None])], "node", 0),
        (vec![leaf(0), leaf(0), over([Some(0), Some(1), None, None])], "page", 0),
        (vec![leaf(0), leaf(2), over([Some(0), Some(1), None, None])], "page", 2),
    ] {
        let refused = read(nodes).unwrap_err();
        assert_eq!(refused.code.detail, Some(public::CORRUPT_OBJECT));
        assert_eq!(refused.context.get(place), Some(&at.into()));
    }
}

#[test]
fn metadata_rejects_forward_children_and_unavailable_recency_leg() {
    assert!(MetadataFile::from_nodes(vec![MetadataNode::IidBranch(vec![Some(1), None, None, None])], false).is_err());
    assert!(MetadataFile::from_nodes(vec![MetadataNode::Nil, MetadataNode::RecencyBranch(vec![(Timestamp(100), 0)])], false).is_err());
}

#[test]
fn single_entity_pages_may_share_the_same_recency_ceiling() {
    let nodes = vec![MetadataNode::Nil, MetadataNode::Nil, MetadataNode::RecencyBranch(vec![(Timestamp(100), 0), (Timestamp(100), 1)])];
    let metadata = MetadataFile::from_nodes(nodes.clone(), true).unwrap();
    assert_eq!(MetadataFile::read(metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).unwrap().nodes(), &nodes);
    assert!(MetadataFile::from_nodes(vec![MetadataNode::Nil, MetadataNode::Nil, MetadataNode::RecencyBranch(vec![(Timestamp(100), 0), (Timestamp(99), 1)])], true).is_err());
}

#[test]
fn metadata_counts_masked_struct_children_and_keeps_numeric_bounds() {
    let ty = LogicalType::Struct(StructFields::from([("n".into(), LogicalType::Scalar(ScalarType::I64).maybe())])).maybe();
    let values = [Value::Null, Value::Struct(StructFields::from([("n".into(), Value::I64(-4))])), Value::Struct(StructFields::from([("n".into(), Value::I64(7))]))];
    let field = rtdb_columnar::to_field("doc", &ty).unwrap();
    let array = rtdb_columnar::build_array(&ty, &values).unwrap();
    let mut columns = Vec::new();
    let root = rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
    assert_eq!(root, 1);
    assert_eq!(columns[0].field("count"), Some(&Value::I64(2)));
    assert_eq!(columns[0].field("root-col?"), Some(&Value::Bool(false)));
    assert_eq!(columns[0].field("numbers").unwrap().field("min"), Some(&Value::F64(-4.0)));
    assert_eq!(columns[0].field("numbers").unwrap().field("max"), Some(&Value::F64(7.0)));
    assert_eq!(columns[root].field("struct"), Some(&Value::list(vec![Value::I32(0)])));
    assert_eq!(columns[root].field("count"), Some(&Value::I64(2)));
}

#[test]
fn iid_metadata_builds_bloom_when_other_columns_do_not() {
    let ty = LogicalType::Scalar(ScalarType::FixedSizeBinary(16));
    let values = [Value::FixedSizeBinary(vec![0; 16]), Value::FixedSizeBinary(vec![1; 16])];
    let field = rtdb_columnar::to_field("_iid", &ty).unwrap();
    let array = rtdb_columnar::build_array(&ty, &values).unwrap();
    let mut columns = Vec::new();
    rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]), &mut columns).unwrap();
    let Value::Binary(bytes) = columns[0].field("bytes").unwrap().field("bloom").unwrap() else { panic!("IID bloom is required") };
    let bloom = BloomFilter::from_bytes(bytes).unwrap();
    assert!(bloom.contains_cell(&field, array.as_ref(), 0, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap());
    assert!(bloom.contains_cell(&field, array.as_ref(), 1, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap());
}

#[test]
fn metadata_pages_keep_their_summaries_after_releasing_page_scratch() {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_format::batch::build_event_batch;
    use rtdb_format::metadata::MetadataBuilder;
    use rtdb_value::time::Interval;

    let events = (0..1024).map(|id| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: doc_iid(id), system_from: Timestamp(1), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None,
    }).collect::<Vec<_>>();
    let fields = BTreeMap::from([("_id".into(), LogicalType::Scalar(ScalarType::I64))]);
    let page = build_event_batch(&events, Some(fields.into()), None).unwrap();
    let memory = MemoryBudget::new(64 << 20);
    let mut builder = MetadataBuilder::new(false, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
    let (nodes, leaves): (Vec<_>, Vec<_>) = (0..64).map(|_| builder.write_leaf_reserved(&page, &memory).unwrap()).unzip();
    branch_over(&mut builder, nodes);
    assert!(memory.used_bytes() < 8 << 20);
    let serialization = memory.reserve(builder.serialization_bound().unwrap()).unwrap();
    let (metadata, summary) = builder.finish(35 * 86_400_000_000).unwrap();
    let bytes = metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(summary.row_count, Some(65_536));
    assert_eq!(MetadataFile::read(bytes.into()).unwrap().nodes().len(), 64 + 16 + 4 + 1);
    drop(metadata);
    drop(serialization);
    drop(leaves);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn metadata_builder_rebases_nested_column_indices_across_data_pages() {
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_format::batch::build_event_batch;
    use rtdb_format::metadata::MetadataBuilder;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let document = BTreeMap::from([("nested".into(), Value::Struct(StructFields::from([("n".into(), Value::I64(5))])))]);
    let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::from_micros(0, 100).unwrap(), operation: StoredOperation::Put(document.clone().into()), recency: None };
    let fields = document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
    let batch = build_event_batch(&[event], Some(fields), None).unwrap();
    let mut writer = MetadataBuilder::new(false, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
    let first = writer.write_leaf(&batch).unwrap();
    let second = writer.write_leaf(&batch).unwrap();
    writer.write_iid_branch([Some(first), None, None, Some(second)]).unwrap();
    let grain = 35 * 86_400_000_000;
    let (file, summary) = writer.finish(grain).unwrap();
    let MetadataNode::Leaf { columns: first_columns, .. } = &file.nodes()[first] else { panic!("First node must be a leaf") };
    let MetadataNode::Leaf { columns: second_columns, .. } = &file.nodes()[second] else { panic!("Second node must be a leaf") };
    let nested = |columns: &[Value]| columns.iter().find(|column| column.field("col-name") == Some(&Value::Utf8("nested".into()))).unwrap().field("struct").unwrap().clone();
    assert_eq!(nested(&first_columns.values().unwrap()), Value::list(vec![Value::I32(4)]));
    assert_eq!(nested(&second_columns.values().unwrap()), Value::list(vec![Value::I32(4 + first_columns.values().unwrap().len() as i32)]));
    assert_eq!(summary.row_count, Some(2));
    let temporal = summary.temporal_metadata.unwrap();
    assert_eq!(temporal.min_valid_from, Some(0));
    assert_eq!(temporal.max_valid_to, Some(grain), "a catalog holds valid times to its grain");
    assert_eq!(MetadataFile::read(Arc::from(file.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap())).unwrap().leaves(), [(vec![0], 0), (vec![3], 1)]);
}

#[test]
fn a_sliced_pages_temporal_bounds_are_those_of_its_own_rows() {
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_format::batch::build_event_batch;
    use rtdb_format::metadata::MetadataBuilder;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let grain = 35 * 86_400_000_000;
    let event = |n: i64| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([n as u8; 16]), system_from: Timestamp(10 * n), valid_time: Interval::from_micros(n * grain, 100 * n * grain).unwrap(), operation: StoredOperation::DELETE, recency: None };
    let batch = build_event_batch(&[event(1), event(2), event(3), event(4)], None, None).unwrap().slice(1, 2);
    let mut writer = MetadataBuilder::new(false, false, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
    writer.write_leaf(&batch).unwrap();
    let temporal = writer.finish(grain).unwrap().1.temporal_metadata.unwrap();
    assert_eq!((temporal.min_valid_from, temporal.max_valid_from, temporal.min_valid_to, temporal.max_valid_to),
        (Some(2 * grain), Some(3 * grain), Some(200 * grain), Some(300 * grain)));
    assert_eq!((temporal.min_system_from, temporal.max_system_from), (Some(20), Some(30)));
}

#[test]
fn a_read_metadata_file_retains_its_stored_nodes_rather_than_their_decoded_statistics() {
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_format::batch::build_event_batch;
    use rtdb_ipc::inspect_file_reserved;
    use rtdb_format::metadata::MetadataBuilder;
    use rtdb_value::time::Interval;

    let mut builder = MetadataBuilder::new(false, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
    let mut written = Vec::new();
    let mut leaves = Vec::new();
    for page in 0..64i64 {
        let events = (page * 1024..page * 1024 + 1024).map(|id| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: doc_iid(id), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("sku".into(), Value::Utf8(format!("sku-{id}")))])), recency: None,
        }).collect::<Vec<_>>();
        let fields = BTreeMap::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("sku".into(), LogicalType::Scalar(ScalarType::Utf8))]);
        leaves.push(builder.write_leaf(&build_event_batch(&events, Some(fields.into()), None).unwrap()).unwrap());
    }
    branch_over(&mut builder, leaves);
    let (metadata, _) = builder.finish(35 * 86_400_000_000).unwrap();
    for node in metadata.nodes() { if let MetadataNode::Leaf { columns, .. } = node { written.push(columns.values().unwrap().into_owned()); } }
    let bytes = metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut cursor = std::io::Cursor::new(bytes.clone());
    let bound = inspect_file_reserved(&mut cursor, |bytes| rtdb_budget::memory::MemoryBudget::new(1 << 40).reserve(bytes)).unwrap().full_allocation_bound().unwrap();
    let read = MetadataFile::read(bytes.clone().into()).unwrap();
    assert!(read.stored_bytes() * 2 < bound, "a read file retains {} of the {bound} its decoding is bounded by", read.stored_bytes());
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 30);
    let opened = MetadataFile::read_reserved(std::io::Cursor::new(bytes), None, &budget).unwrap();
    assert_eq!(opened.reservation.bytes(), opened.file.stored_bytes(), "read_reserved settles its reservation to retained stored_bytes");
    assert_eq!(budget.used_bytes(), opened.file.stored_bytes());
    assert!(opened.reservation.bytes() * 2 < bound);
    drop(opened);
    assert_eq!(budget.used_bytes(), 0);
    let decoded = read.nodes().iter().filter_map(|node| match node { MetadataNode::Leaf { columns, .. } => Some(columns.values().unwrap().into_owned()), _ => None }).collect::<Vec<_>>();
    for (page, node) in read.nodes().iter().enumerate() {
        let MetadataNode::Leaf { columns, .. } = node else { continue; };
        let statistics = columns.statistics().unwrap();
        assert_eq!(statistics.root_column("_id").unwrap().bound("numbers", "min"), Some((page * 1024) as f64));
        let sku = statistics.root_column("sku").unwrap();
        assert_eq!(sku.count(), Some(1024));
        let bloom = rtdb_format::bloom::BloomFilter::from_bytes(sku.bloom().unwrap()).unwrap();
        assert!(bloom.contains_value(&Value::Utf8(format!("sku-{}", page * 1024)), rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32])).unwrap());
    }
    let present = |columns: &[Value]| columns.iter().map(|column| match column {
        Value::Struct(fields) => Value::Struct(fields.iter().filter(|(_, value)| !matches!(value, Value::Null)).map(|(key, value)| (key.clone(), value.clone())).collect()),
        other => other.clone(),
    }).collect::<Vec<_>>();
    assert_eq!(decoded.iter().map(|columns| present(columns)).collect::<Vec<_>>(), written.iter().map(|columns| present(columns)).collect::<Vec<_>>(), "a statistic a page lacks reads back as null");
}

#[test]
fn run_index_admits_its_prefix_before_allocating_and_checks_the_recorded_extent() {
    use std::io::Cursor;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::copy_event_batch_with_recency, metadata::MetadataBuilder, page_directory::PageDirectory, run_index::{PointDirectory, PointNode}};
    use rtdb_ipc::write_file;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::{error::{BusyKind, Kind}, time::Interval};

    let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid::MIN, system_from: Timestamp(100), valid_time: Interval::ALL,
        operation: StoredOperation::DELETE, recency: Some(Timestamp(100)) };
    let batch = copy_event_batch_with_recency(&[event], None, None, true).unwrap();
    let data = write_file(&batch.schema(), &[batch.clone(), batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(16 << 20);
    let mut metadata = MetadataBuilder::new(true, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
    let first = metadata.write_leaf(&batch).unwrap();
    let second = metadata.write_leaf(&batch).unwrap();
    metadata.write_recency_branch(vec![(Timestamp(100), first), (Timestamp::MAX, second)]).unwrap();
    let metadata = metadata.finish(35 * 86_400_000_000).unwrap().0;
    let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
    let (index, published) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let prefix = &index[..published.prefix_length as usize];
    published.verify_prefix(prefix, index.len() as u64).unwrap();
    assert!(published.verify_prefix(prefix, prefix.len() as u64).is_err());
    assert!(prefix.len() < index.len());

    let bound = PointDirectory::allocation_bound(prefix).unwrap();
    assert!(bound < 52 * prefix.len() + 65_536);
    assert!(PointDirectory::decode(prefix, memory.reserve(bound - 1).unwrap()).is_err());
    let tight = MemoryBudget::new(prefix.len() + bound - 1);
    let denied = MetadataFile::read_reserved(Cursor::new(index.clone()), Some((&published, index.len() as u64)), &tight).err().unwrap();
    assert!(denied.is(&Kind::Busy(BusyKind::ResourceExhausted)));
    assert_eq!(tight.used_bytes(), 0);

    let point = PointDirectory::decode(prefix, memory.reserve(bound).unwrap()).unwrap();
    assert!(matches!(point.nodes(), [
        PointNode::Leaf { page: 0, rows: 1 },
        PointNode::Leaf { page: 1, rows: 1 },
        PointNode::RecencyBranch(edges),
    ] if edges == &[(Timestamp(100), first), (Timestamp::MAX, second)]));
    let length = index.len() as u64;
    assert_eq!(point.statistics_offset(length).unwrap(), prefix.len() as u64 + 32);
    assert!(point.statistics_offset(prefix.len() as u64 + 32).is_err());
    for page in 0..2 {
        let block = point.iid_block(page).unwrap().unwrap();
        let start = prefix.len() + page * 16;
        assert_eq!(block.range(), start as u64..start as u64 + 16);
        let keys = block.verify(&index[start..start + 16]).unwrap();
        assert!(keys.contains(Iid::MIN));
        assert!(!keys.contains(Iid::MAX));
        assert!(block.verify(&[0; 15]).is_err());
        assert!(block.verify(&[1; 16]).is_err());
    }
    assert!(point.iid_block(2).is_err());
    let opened = MetadataFile::read_reserved(Cursor::new(index), Some((&published, length)), &memory).unwrap();
    let legacy = MetadataFile::read(metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).unwrap();
    assert_eq!(opened.file.nodes(), legacy.nodes());
}

#[test]
fn the_membership_of_a_page_covers_repeated_deletes_erases_and_both_iid_extremes() {
    use std::io::Cursor;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::{
        batch::build_event_batch,
        event::{StoredEvent, StoredOperation},
        metadata::MetadataBuilder,
        page_directory::PageDirectory,
        run_index::RunIndexRef,
    };
    use rtdb_ipc::write_file;
    use rtdb_storage_encoding::id::{Iid, StatsSeed};
    use rtdb_value::time::Interval;

    let event = |iid, operation| StoredEvent { position: None, origin: None, commit_position: 0,
        entity_key: None, iid, system_from: Timestamp(100), valid_time: Interval::ALL, operation, recency: None };
    let batch = build_event_batch(&[
        event(Iid::MAX, StoredOperation::DELETE), event(Iid::MIN, StoredOperation::Erase),
        event(Iid::MAX, StoredOperation::DELETE),
    ], None, None).unwrap();
    let memory = MemoryBudget::new(16 << 20);
    let seed = StatsSeed::from_subkey(&[0x5a; 32]);
    let data = write_file(&batch.schema(), &[batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
    let mut builder = MetadataBuilder::new(false, false, seed);
    builder.write_leaf(&batch).unwrap();
    let metadata = builder.finish(1).unwrap().0;
    for children in [None, Some([Some(0), Some(0), None, None])] {
        let mut builder = MetadataBuilder::new(false, false, seed);
        builder.write_leaf(&batch).unwrap();
        match children {
            Some(children) => builder.write_iid_branch(children).unwrap(),
            None => builder.write_nil().unwrap(),
        };
        let file = builder.finish(1).unwrap().0;
        assert!(file.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).is_err(), "no reader opens a file that is not one tree");
    }
    let (index, published) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let opened = MetadataFile::read_reserved(Cursor::new(index.clone()), None, &memory).unwrap();
    let point = opened.point.unwrap().directory;
    let block = point.iid_block(0).unwrap().unwrap();
    let start = published.prefix_length as usize;
    let keys = block.verify(&index[start..start + 48]).unwrap();
    assert!(keys.contains(Iid::MIN) && keys.contains(Iid::MAX));
    assert!(!keys.meets(Iid([1; 16]), Iid([254; 16])));
    assert!(keys.intersects(&[Iid([1; 16]), Iid::MAX]));
    assert!(!keys.intersects(&[Iid([1; 16]), Iid([254; 16])]));
    assert!(!keys.intersects(&[]));
    assert_eq!(keys.fingerprints().count(), 3);
    let mut damaged = index.clone();
    damaged[start] ^= 1;
    assert!(metadata.write_slot_overlay(&directory, &point, &damaged, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).is_err());

    // A v1 leaf ended immediately after its page and row counts, then padding and IPC statistics.
    let directory_len = u32::from_le_bytes(index[16..20].try_into().unwrap()) as usize;
    let mut old = index[..20 + directory_len + 9].to_vec();
    old.resize(old.len().next_multiple_of(8), 0);
    let reference = RunIndexRef { prefix_length: old.len() as u32 };
    old[..8].copy_from_slice(b"RTDBIDX1");
    old[8..12].copy_from_slice(&reference.prefix_length.to_le_bytes());
    old.extend_from_slice(&index[start + 48..]);
    let opened = MetadataFile::read_reserved(Cursor::new(old.clone()), Some((&reference, old.len() as u64)), &memory).unwrap();
    let legacy = opened.point.unwrap().directory;
    assert!(legacy.iid_block(0).unwrap().is_none());
    let (rewrite, preserved) = metadata.write_slot_overlay(&directory, &legacy, &old, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(preserved, reference);
    assert_eq!(rewrite, old);
}

#[test]
fn a_run_index_publication_holds_no_digest_of_its_meta_files_plaintext() {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::copy_event_batch_with_recency, metadata::MetadataBuilder, page_directory::PageDirectory};
    use rtdb_ipc::write_file;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let published = |value: i64| {
        let put = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(value))])), recency: Some(Timestamp(100)) };
        let columns = StructFields::from([("v".into(), LogicalType::Scalar(ScalarType::I64))]);
        let batch = copy_event_batch_with_recency(&[put], Some(columns), None, true).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut metadata = MetadataBuilder::new(true, true, rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]));
        metadata.write_leaf(&batch).unwrap();
        let metadata = metadata.finish(35 * 86_400_000_000).unwrap().0;
        let directory = PageDirectory::capture_bytes(&data, &MemoryBudget::new(16 << 20)).unwrap();
        let (index, published) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        (index, rtdb_format::trie::proto::RunIndex::from(published))
    };
    let (erased, recorded) = published(10);
    let (guessed, guess) = published(11);
    assert_ne!(erased, guessed, "the meta files hold their column bounds");
    assert_eq!(recorded, guess, "the catalog's record of a meta file confirms no guess at a bound");
    assert_eq!(recorded, rtdb_format::trie::proto::RunIndex { prefix_length: recorded.prefix_length });
}

#[test]
fn a_sealed_meta_file_carries_the_union_of_its_pages_column_sketches() {
    use std::io::Cursor;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::copy_event_batch_with_recency, hll, metadata::MetadataBuilder, page_directory::PageDirectory};
    use rtdb_ipc::write_file;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let put = |iid: u8, value: i64| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([iid; 16]), system_from: Timestamp(100), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(value))])), recency: Some(Timestamp(100)) };
    let columns = StructFields::from([("v".into(), LogicalType::Scalar(ScalarType::I64))]);
    let first = copy_event_batch_with_recency(&[put(1, 10), put(2, 20)], Some(columns.clone()), None, true).unwrap();
    let second = copy_event_batch_with_recency(&[put(3, 20), put(4, 30)], Some(columns), None, true).unwrap();
    let data = write_file(&first.schema(), &[first.clone(), second.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(16 << 20);
    let seed = rtdb_storage_encoding::id::StatsSeed::from_subkey(&[0x5a; 32]);
    let mut metadata = MetadataBuilder::new(true, true, seed).sketching();
    let one = metadata.write_leaf(&first).unwrap();
    let two = metadata.write_leaf(&second).unwrap();
    metadata.write_recency_branch(vec![(Timestamp(100), one), (Timestamp::MAX, two)]).unwrap();
    let metadata = metadata.finish(35 * 86_400_000_000).unwrap().0;
    let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
    let (index, published) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let length = index.len() as u64;
    let opened = MetadataFile::read_reserved(Cursor::new(index), Some((&published, length)), &memory).unwrap();

    let pages = [&first, &second].map(|page| hll::from_event_batch(page, 0..page.num_rows(), seed).unwrap()["v"].clone());
    let expected = BTreeMap::from([("v".to_owned(), rtdb_storage_encoding::hll::combine_hll_registers(&pages[0], &pages[1]).unwrap())]);
    let sketches = opened.file.column_sketches().unwrap().expect("the run index carries the file's sketches");
    assert_eq!(sketches, expected);
    assert_eq!(rtdb_storage_encoding::hll::Hll::from_bytes(sketches["v"].clone()).unwrap().estimate().round(), 3.0);
    assert_eq!(MetadataFile::read(metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).unwrap().column_sketches().unwrap(), Some(expected));

    let mut flushed = MetadataBuilder::new(true, true, seed);
    flushed.write_leaf(&first).unwrap();
    assert_eq!(flushed.finish(35 * 86_400_000_000).unwrap().0.column_sketches().unwrap(), None, "a builder not asked to sketch, as a flush's, carries none");
}

/// A test row's iid: a fixed digest of its integer id, spread as keyed iids are.
fn doc_iid(id: i64) -> rtdb_storage_encoding::id::Iid {
    use sha2::Digest;
    rtdb_storage_encoding::id::Iid(sha2::Sha256::digest(id.to_be_bytes())[..16].try_into().expect("sixteen bytes"))
}
