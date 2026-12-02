use rtdb_types::StructFields;
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::ThreadId;
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_columnar::MemoryBudget;
use rtdb_format::{catalog::{BlockCatalog, TableBlock}, data::{StoredEvent, StoredOperation, EventBatch, build_event_batch}, ipc::{ArrowFile, write_file}, keys::{TableSlug, TrieKey}, metadata::{MetadataBuilder, MetadataFile, MetadataNode}};
use rtdb_index::{PartitionState, PartitionValue, TableCatalog, TrieCatalog};
use rtdb_maintenance::{CompactionExecutor, CompactionJob, MergeConfig, RecencyMode, SegmentCompactor, RecencyPartition, recency_partition};
use rtdb_storage::{Error as StorageError, MemoryStore, ObjectKey, ObjectStore, Result as StorageResult, StoredObject};
use rtdb_trie::TrieConfig;
use rtdb_types::{BlockIndex, Iid, Interval, LogicalType, ScalarType, StorageEpoch, StorageVersion, TableRef, Timestamp, Value};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn compaction_of_a_jvm_checkpoint_matches_the_jvm_output_events() {
    use rtdb_format::{block::proto::{Block, TxKey}, catalog::{FIRST_TABLE_OID, TableEntry}};

    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../src/test/resources/xtdb/compactor-reset-node/objects/v06");
    // The reference table blocks and Arrow files are retained from the JVM capture.
    let tables = [("public", "bar"), ("public", "foo"), ("xt", "txs")].into_iter().enumerate()
        .map(|(index, (schema, table))| TableEntry::new(FIRST_TABLE_OID + index as u32, TableRef::new(schema, table)).unwrap().to_proto())
        .collect();
    let root = BlockCatalog::from_proto(Block {
        block_index: Some(0),
        latest_completed_tx: Some(TxKey { tx_id: Some(2_161), system_time: Some(1_751_665_276_605_353) }),
        latest_processed_msg_id: Some(2_161),
        boundary_replica_msg_id: Some(-1),
        term_id: Some(0),
        tables,
        ..Default::default()
    }).unwrap();
    let table_blocks: BTreeMap<_, _> = root.table_entries().unwrap().into_iter().map(|entry| {
        let path = entry.slug.block_key(root.block_index()).unwrap();
        let block = TableBlock::decode(&std::fs::read(fixture.join(path)).unwrap()).unwrap();
        (entry.table, block)
    }).collect();
    let system_time = root.latest_completed_tx().unwrap().system_time;
    let catalog = TrieCatalog::load(&table_blocks, 100 * 1024 * 1024, system_time).unwrap();
    let tables = TableCatalog::load(Some(root), &table_blocks).unwrap();
    let table = TableRef::new("public", "bar");
    let slug = tables.entry(&table).unwrap().slug.clone();
    let jobs = rtdb_maintenance::available_jobs(&catalog).unwrap();
    let job = jobs.iter().find(|job| job.table == table).unwrap();
    let input = TrieKey::l0(BlockIndex(0)).unwrap();
    assert_eq!(job.inputs, [input.clone()]);
    assert_eq!(job.output.to_string(), "l01-rc-b00");

    let store = Arc::new(MemoryStore::default());
    for path in [slug.data_key(&input), slug.metadata_key(&input)] {
        let bytes = std::fs::read(fixture.join(&path)).unwrap();
        store.put(&ObjectKey::new(path).unwrap(), Bytes::from(bytes)).await.unwrap();
    }
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(catalog, tables, TrieConfig::default()).unwrap()));
    let temporary = tempfile::tempdir().unwrap();
    let compactor = SegmentCompactor::new(store.clone(), state, MemoryBudget::new(64 * 1024 * 1024),
        StorageVersion(6), StorageEpoch(0), MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() }).unwrap();
    let notice = compactor.execute(job, &CancellationToken::new()).await.unwrap();
    let [trie] = notice.tries.as_slice() else { panic!("expected one current output"); };
    let path = slug.data_key(&job.output);
    let bytes = store.get(&ObjectKey::new(path.clone()).unwrap()).await.unwrap();
    assert_eq!(trie.data_file_size, Some(bytes.len() as i64));

    let read_events = |bytes: &[u8]| {
        let mut reader = ArrowFile::open(Arc::from(bytes), None).unwrap();
        let mut events = Vec::new();
        for page in 0..reader.page_count() {
            let batch = EventBatch::new(reader.read_page(page).unwrap()).unwrap();
            events.extend((0..batch.len()).map(|row| batch.read_event(row).unwrap()));
        }
        events
    };
    let expected = read_events(&std::fs::read(fixture.join(path)).unwrap());
    assert!(!expected.is_empty());
    assert_eq!(read_events(&bytes), expected);
}

#[tokio::test]
async fn receipt_compaction_removes_an_older_payload_and_keeps_its_surviving_peer() {
    let temporary = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let table = TableRef::new("xt", "bounded_retry_receipts");
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let slug = tables.entry(&table).unwrap().slug.clone();
    let old = TrieKey::new(1, None, Vec::new(), BlockIndex(0)).unwrap();
    let input = TrieKey::l0(BlockIndex(1)).unwrap();
    let put = |iid, value| StoredEvent { position: None,
        origin: None, commit_position: 0, entity_key: None,
        iid, system_from: Timestamp(10), valid_time: Interval::from_micros(10, 20).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value))])),
        recency: None,
    };
    let expired = put(Iid([1; 16]), 100);
    let retained = put(Iid([2; 16]), 200);
    let erase = StoredEvent { position: None,
        system_from: Timestamp(20), valid_time: Interval::ALL, operation: StoredOperation::Erase,
        ..expired.clone()
    };
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let mut catalog = TrieCatalog::new(1).unwrap();
    for (key, events) in [(old.clone(), vec![expired, retained.clone()]), (input.clone(), vec![erase])] {
        let data = build_event_batch(&events, Some(fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true);
        metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish().unwrap();
        let bytes = write_file(&data.schema(), &[data]).unwrap();
        let size = bytes.len() as i64;
        store.put(&ObjectKey::new(slug.data_key(&key)).unwrap(), bytes.into()).await.unwrap();
        store.put(&ObjectKey::new(slug.metadata_key(&key)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        let trie = rtdb_index::CatalogTrie::notification(key, size, None).unwrap();
        catalog = catalog.with_tries(table.clone(), [trie], Timestamp(20)).unwrap();
    }
    let jobs = rtdb_maintenance::available_jobs(&catalog).unwrap();
    let [job] = jobs.as_slice() else { panic!("expected one receipt compaction"); };
    assert!(job.inputs.contains(&old));
    assert!(job.inputs.contains(&input));

    let state = Arc::new(PartitionState::new(PartitionValue::loaded(catalog.clone(), tables, TrieConfig::default()).unwrap()));
    let executor = SegmentCompactor::new(store.clone(), state, MemoryBudget::new(64 * 1024 * 1024),
        StorageVersion(6), StorageEpoch(0), MergeConfig {
            temporary_directory: temporary.path().into(), ..Default::default()
        }).unwrap();
    let notice = executor.execute(job, &CancellationToken::new()).await.unwrap();
    let next = rtdb_index::CatalogTrie::from_proto(&notice.tries[0]).unwrap();
    let catalog = catalog.with_tries(table.clone(), [next], Timestamp(30)).unwrap();
    let current = catalog.current_tries(&table);
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].key, job.output);
    let bytes = store.get(&ObjectKey::new(slug.data_key(&job.output)).unwrap()).await.unwrap();
    let mut reader = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
    assert_eq!(reader.page_count(), 1);
    let page = EventBatch::new(reader.read_page(0).unwrap()).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page.read_event(0).unwrap(), retained);
}

struct AsyncRangeStore {
    inner: Arc<MemoryStore>,
    runtime_thread: ThreadId,
    denied_key: ObjectKey,
    deny_range: AtomicBool,
}

#[async_trait]
impl ObjectStore for AsyncRangeStore {
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn head(&self, key: &ObjectKey) -> StorageResult<StoredObject> { self.inner.head(key).await }
    async fn get(&self, key: &ObjectKey) -> StorageResult<Bytes> { self.inner.get(key).await }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> StorageResult<(u64, Bytes)> { self.inner.get_tail(key, length).await }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> StorageResult<Bytes> {
        assert_ne!(std::thread::current().id(), self.runtime_thread);
        let inner = Arc::clone(&self.inner);
        let key = key.clone();
        let denied = key == self.denied_key && self.deny_range.load(Ordering::Relaxed);
        tokio::spawn(async move {
            if denied {
                return Err(StorageError::PermissionDenied { key: key.to_string(), message: "injected window failure".into() });
            }
            inner.get_range(&key, range).await
        }).await.unwrap()
    }
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> StorageResult<()> { self.inner.put(key, bytes).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> StorageResult<()> { self.inner.put_file(key, source).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> StorageResult<Vec<StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> StorageResult<()> { self.inner.delete(key).await }
}

#[tokio::test(flavor = "current_thread")]
async fn compaction_reads_an_input_larger_than_its_temporary_disk_budget_through_the_disk_cache() {
    let remote = Arc::new(MemoryStore::default());
    let table = TableRef::new("xt", "bounded_retry_receipts");
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let slug = tables.entry(&table).unwrap().slug.clone();
    let old = TrieKey::new(1, None, Vec::new(), BlockIndex(0)).unwrap();
    let input = TrieKey::l0(BlockIndex(1)).unwrap();
    let put = |iid, value: String| StoredEvent { position: None,
        origin: None, commit_position: 0, entity_key: None,
        iid, system_from: Timestamp(10), valid_time: Interval::from_micros(10, 20).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::Utf8(value))])),
        recency: None,
    };
    let expired = put(Iid([1; 16]), "x".repeat(3 << 20));
    let retained = put(Iid([2; 16]), "kept".into());
    let erase = StoredEvent { position: None,
        system_from: Timestamp(20), valid_time: Interval::ALL, operation: StoredOperation::Erase,
        ..expired.clone()
    };
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::Utf8))]);
    let mut catalog = TrieCatalog::new(1).unwrap();
    let mut input_bytes = 0;
    for (key, events) in [(old.clone(), vec![expired, retained.clone()]), (input.clone(), vec![erase])] {
        let data = build_event_batch(&events, Some(fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true);
        metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish().unwrap();
        let bytes = write_file(&data.schema(), &[data]).unwrap();
        let size = bytes.len() as i64;
        input_bytes = input_bytes.max(bytes.len() as u64);
        remote.put(&ObjectKey::new(slug.data_key(&key)).unwrap(), bytes.into()).await.unwrap();
        remote.put(&ObjectKey::new(slug.metadata_key(&key)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        let trie = rtdb_index::CatalogTrie::notification(key, size, None).unwrap();
        catalog = catalog.with_tries(table.clone(), [trie], Timestamp(20)).unwrap();
    }
    let jobs = rtdb_maintenance::available_jobs(&catalog).unwrap();
    let [job] = jobs.as_slice() else { panic!("expected one receipt compaction"); };
    let compact = |store: Arc<dyn ObjectStore>, temporary_byte_limit: u64| {
        let (catalog, tables, job) = (catalog.clone(), tables.clone(), job.clone());
        async move {
            let temporary = tempfile::tempdir().unwrap();
            let state = Arc::new(PartitionState::new(PartitionValue::loaded(catalog, tables, TrieConfig::default()).unwrap()));
            let executor = SegmentCompactor::new(Arc::clone(&store), state, MemoryBudget::new(64 * 1024 * 1024),
                StorageVersion(6), StorageEpoch(0), MergeConfig { temporary_directory: temporary.path().into(), temporary_byte_limit, ..Default::default() }).unwrap();
            let notice = executor.execute(&job, &CancellationToken::new()).await;
            assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0, "the job's directory is gone");
            notice.map(|notice| notice.tries[0].data_file_size)
        }
    };
    let limit = input_bytes / 2;
    let refused = compact(remote.clone() as Arc<dyn ObjectStore>, limit).await.unwrap_err();
    assert_eq!(refused.message.as_deref(), Some("Compaction temporary disk budget exceeded"), "an input downloaded from the provider counts against the budget");
    let size = compact(remote.clone() as Arc<dyn ObjectStore>, u64::MAX).await.unwrap();
    let expected = remote.get(&ObjectKey::new(slug.data_key(&job.output)).unwrap()).await.unwrap();
    remote.delete(&ObjectKey::new(slug.data_key(&job.output)).unwrap()).await.unwrap();
    remote.delete(&ObjectKey::new(slug.metadata_key(&job.output)).unwrap()).await.unwrap();

    let directory = tempfile::tempdir().unwrap();
    let cache = rtdb_storage::disk_cache::DiskCache::open(directory.path(), 64 << 20, MemoryBudget::new(64 << 20)).unwrap();
    let denied_key = ObjectKey::new(slug.data_key(&old)).unwrap();
    let worker_store = Arc::new(AsyncRangeStore {
        inner: Arc::clone(&remote), runtime_thread: std::thread::current().id(),
        denied_key: denied_key.clone(), deny_range: AtomicBool::new(true),
    });
    let cached = cache.scope(ObjectKey::new("db").unwrap(), worker_store.clone()).unwrap();
    let denied = compact(Arc::clone(&cached), limit).await.unwrap_err();
    assert_eq!(denied.category, rtdb_types::AnomalyCategory::Forbidden);
    assert_eq!(denied.code, "rtdb.storage/permission-denied");
    assert_eq!(denied.context["key"], denied_key.to_string());
    worker_store.deny_range.store(false, Ordering::Relaxed);
    assert_eq!(compact(Arc::clone(&cached), limit).await.unwrap(), size, "an input read through the cache writes no file of its own");
    assert_eq!(remote.get(&ObjectKey::new(slug.data_key(&job.output)).unwrap()).await.unwrap(), expected);
    cache.close_and_wait().await;
}

#[tokio::test]
async fn mixed_trie_depths_preserve_every_row_in_the_requested_partition() {
    use rtdb_format::data::build_event_batch_with_recency;

    let temporary = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let table = TableRef::new("public", "docs");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let rows = |keys: &[u8], origin: i64, recency| -> Vec<StoredEvent> {
        keys.iter().map(|key| {
            let mut iid = [0; 16];
            iid[0] = *key;
            StoredEvent { position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid(iid),
                system_from: Timestamp(origin),
                valid_time: Interval::from_micros(origin * 10, origin * 10 + 5).unwrap(),
                operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(origin * 256 + i64::from(*key)))])),
                recency,
            }
        }).collect()
    };
    let broad = rows(&[0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x80, 0xc0], 1, None);
    let broad_batch = build_event_batch(&broad, Some(fields.clone()), None).unwrap();
    let mut broad_metadata = MetadataBuilder::new(false, true);
    broad_metadata.write_leaf(&broad_batch).unwrap();
    let mut input_rows = broad;

    let mut refined_metadata = MetadataBuilder::new(true, true);
    let mut refined_batches = Vec::new();
    let mut add_leaf = |keys| {
        let events = rows(keys, 2, Some(Timestamp(10)));
        let batch = build_event_batch_with_recency(&events, Some(fields.clone()), None, true).unwrap();
        let node = refined_metadata.write_leaf(&batch).unwrap();
        refined_batches.push(batch);
        input_rows.extend(events);
        node
    };
    let zero = add_leaf(&[0x00, 0x0f]);
    let one = add_leaf(&[0x10]);
    let two = add_leaf(&[0x20]);
    let shallow = add_leaf(&[0x40, 0x50]);
    let older = refined_metadata.write_iid_branch([Some(zero), None, Some(two), None]).unwrap();
    let newer = refined_metadata.write_iid_branch([None, Some(one), None, None]).unwrap();
    let recency = refined_metadata.write_recency_branch(vec![(Timestamp(10), older), (Timestamp(10), newer)]).unwrap();
    refined_metadata.write_iid_branch([Some(recency), Some(shallow), None, None]).unwrap();

    let recency_partition = rtdb_types::CivilDate::from_ymd(1970, 1, 5).unwrap();
    let mut inputs = Vec::new();
    for (index, (batches, builder)) in [(vec![broad_batch], broad_metadata), (refined_batches, refined_metadata)].into_iter().enumerate() {
        let key = TrieKey::new(2, Some(recency_partition), Vec::new(), BlockIndex(index as i64)).unwrap();
        let data = write_file(&batches[0].schema(), &batches).unwrap();
        let (metadata, _) = builder.finish().unwrap();
        store.put(&ObjectKey::new(slug.data_key(&key)).unwrap(), data.into()).await.unwrap();
        store.put(&ObjectKey::new(slug.metadata_key(&key)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        inputs.push(key);
    }

    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let executor = SegmentCompactor::new(store.clone(), state, Arc::clone(&memory), StorageVersion(6), StorageEpoch(0), MergeConfig {
        page_size: 2, temporary_directory: temporary.path().into(), ..Default::default()
    }).unwrap();
    let in_partition = |row: &StoredEvent, part: &[u8]| part.iter().enumerate().all(|(index, bucket)| {
        (row.iid.0[0] >> (6 - 2 * index)) & 3 == *bucket
    });
    for part in [vec![], vec![0], vec![0, 1], vec![1, 0], vec![2], vec![3, 3]] {
        let output = TrieKey::new(3, Some(recency_partition), part.clone(), BlockIndex(1)).unwrap();
        let job = CompactionJob { table: table.clone(), inputs: inputs.clone(), part: part.clone(), output: output.clone(), recency_mode: RecencyMode::Preserve };
        let notice = executor.execute(&job, &CancellationToken::new()).await.unwrap();
        assert_eq!(notice.tries.len(), 1);
        let data = store.get(&ObjectKey::new(slug.data_key(&output)).unwrap()).await.unwrap();
        let mut reader = ArrowFile::open(Arc::from(data.as_ref()), None).unwrap();
        let mut observed = Vec::new();
        for page in 0..reader.page_count() {
            let batch = EventBatch::new(reader.read_page(page).unwrap()).unwrap();
            for row in 0..batch.len() { observed.push(batch.read_event(row).unwrap()); }
        }
        let mut expected: Vec<_> = input_rows.iter().filter(|row| in_partition(row, &part)).cloned().collect();
        expected.sort_by_key(|row| (row.iid, std::cmp::Reverse(row.system_from)));
        for row in &mut expected { row.recency = None; }
        assert_eq!(observed, expected, "compaction changed row occurrences for partition {part:?}");
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn compaction_uses_scan_precedence_at_every_naming_epoch() {
    let temporary = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let table = TableRef::new("public", "docs");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let mut inputs = Vec::new();
    for value in [2, 1] {
        let key = TrieKey::new(1, None, Vec::new(), BlockIndex(value)).unwrap();
        let rows = [StoredEvent { position: None,
            origin: None,
            commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(100),
            valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value))])),
            recency: None,
        }];
        let data = build_event_batch(&rows, Some(fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true);
        metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish().unwrap();
        store.put(&ObjectKey::new(slug.data_key(&key)).unwrap(), write_file(&data.schema(), &[data]).unwrap().into()).await.unwrap();
        store.put(&ObjectKey::new(slug.metadata_key(&key)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        inputs.push(key);
    }
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let executor = SegmentCompactor::new(
        store.clone(), state, Arc::clone(&memory), StorageVersion(6), StorageEpoch(0),
        MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() },
    ).unwrap();
    let output = TrieKey::new(2, None, Vec::new(), BlockIndex(2)).unwrap();
    let mut job = CompactionJob { table, inputs, part: vec![], output: output.clone(), recency_mode: RecencyMode::Preserve };
    let cancel = CancellationToken::new();
    executor.execute(&job, &cancel).await.unwrap();
    let initial_key = ObjectKey::new(slug.data_key(&output)).unwrap();
    let initial = store.get(&initial_key).await.unwrap();
    executor.execute(&job, &cancel).await.unwrap();
    assert_eq!(store.get(&initial_key).await.unwrap(), initial);

    job.output = output.with_epoch(1);
    executor.execute(&job, &cancel).await.unwrap();
    let replacement = store.get(&ObjectKey::new(slug.data_key(&job.output)).unwrap()).await.unwrap();
    let first = |bytes: Bytes| {
        let mut reader = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        let batch = EventBatch::new(reader.read_page(0).unwrap()).unwrap();
        let StoredOperation::Put(document) = batch.read_event(0).unwrap().operation else { panic!("expected a put") };
        document.get("value").unwrap().clone()
    };
    assert_eq!(first(initial), Value::I64(1));
    assert_eq!(first(replacement), Value::I64(1));
}

#[tokio::test]
async fn same_time_clipping_and_erase_preserve_the_surrounding_history() {
    let temporary = tempfile::tempdir().unwrap();
    let table = TableRef::new("public", "docs");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let input = TrieKey::l0(BlockIndex(1)).unwrap();
    let output = TrieKey::new(1, None, Vec::new(), BlockIndex(1)).unwrap();
    let store = Arc::new(MemoryStore::default());
    let a = Iid([1; 16]);
    let b = Iid([2; 16]);
    let row = |iid, system, lower, upper, operation| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
        iid, system_from: Timestamp(system), valid_time: Interval::from_micros(lower, upper).unwrap(), operation, recency: None,
    };
    let put = |value| StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value))]));
    let selected = [
        row(a, 300, 5, 10, StoredOperation::Delete),
        row(a, 300, 0, 10, put(30)),
        row(a, 200, i64::MIN, i64::MAX, StoredOperation::Erase),
        row(a, 100, -4, 12, put(10)),
        row(b, 150, 5, 13, put(15)),
    ];
    let untouched = [row(a, 50, -4, 12, put(5)), row(b, 50, -6, 2, put(6))];
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let data = build_event_batch(&selected, Some(fields), None).unwrap();
    let mut metadata = MetadataBuilder::new(false, true);
    metadata.write_leaf(&data).unwrap();
    let (metadata, _) = metadata.finish().unwrap();
    let bytes = write_file(&data.schema(), &[data]).unwrap();
    store.put(&ObjectKey::new(slug.data_key(&input)).unwrap(), bytes.into()).await.unwrap();
    store.put(&ObjectKey::new(slug.metadata_key(&input)).unwrap(), metadata.write().unwrap().into()).await.unwrap();

    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let executor = SegmentCompactor::new(store.clone(), state, Arc::clone(&memory), StorageVersion(6), StorageEpoch(0), MergeConfig {
        page_size: 2, temporary_directory: temporary.path().into(), ..Default::default()
    }).unwrap();
    let job = CompactionJob { table, inputs: vec![input], part: Vec::new(), output: output.clone(), recency_mode: RecencyMode::Preserve };
    let notice = executor.execute(&job, &CancellationToken::new()).await.unwrap();
    assert_eq!(notice.tries.len(), 1);
    let compacted = store.get(&ObjectKey::new(slug.data_key(&output)).unwrap()).await.unwrap();
    let mut reader = ArrowFile::open(Arc::from(compacted.as_ref()), None).unwrap();
    let mut rows = Vec::new();
    for page in 0..reader.page_count() {
        let batch = EventBatch::new(reader.read_page(page).unwrap()).unwrap();
        for index in 0..batch.len() { rows.push(batch.read_event(index).unwrap()); }
    }
    assert!(rows.iter().all(|row| row.iid != a || row.system_from != Timestamp(100)));

    let read = |input: &[StoredEvent], iid, system: i64, valid: i64| {
        for row in input.iter().filter(|row| row.iid == iid) {
            if matches!(row.operation, StoredOperation::Erase) { return None; }
            if row.system_from.0 <= system && row.valid_time.lower().0 <= valid && valid < row.valid_time.upper().0 {
                return match &row.operation {
                    StoredOperation::Put(document) => document.get("value").cloned(),
                    StoredOperation::Delete => None,
                    StoredOperation::Erase | StoredOperation::Redacted => unreachable!(),
                };
            }
        }
        None
    };
    let original: Vec<_> = selected.into_iter().chain(untouched.iter().cloned()).collect();
    rows.extend(untouched);
    for iid in [a, b] {
        for system in [0, 50, 99, 100, 150, 199, 200, 299, 300, 301] {
            for valid in -7..=14 {
                assert_eq!(read(&rows, iid, system, valid), read(&original, iid, system, valid),
                    "compaction changed the historical point for {iid}, system {system}, valid {valid}");
            }
        }
    }
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn l0_merge_splits_one_history_across_recency_files_and_pages() {
    let temp = tempfile::tempdir().unwrap();
    let table = TableRef::new("public", "docs");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let key = TrieKey::l0(BlockIndex(0)).unwrap();
    let store = Arc::new(MemoryStore::default());
    let fields = BTreeMap::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let week = 7 * 86_400_000_000i64;
    let rows: Vec<_> = (1..=13).rev().map(|time| if time <= 6 { time } else { week + time })
        .map(|time| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(time), valid_time: Interval::new(Timestamp(0), Timestamp::MAX).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(time))])), recency: None }).collect();
    let data = build_event_batch(&rows, Some(fields.into()), None).unwrap();
    let mut metadata = MetadataBuilder::new(false, true);
    metadata.write_leaf(&data).unwrap();
    let (metadata, _) = metadata.finish().unwrap();
    store.put(&ObjectKey::new(slug.data_key(&key)).unwrap(), Bytes::from(write_file(&data.schema(), &[data]).unwrap())).await.unwrap();
    store.put(&ObjectKey::new(slug.metadata_key(&key)).unwrap(), Bytes::from(metadata.write().unwrap())).await.unwrap();
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let executor = SegmentCompactor::new(store.clone(), state, memory.clone(), StorageVersion(6), StorageEpoch(0), MergeConfig {
        page_size: 2, within_file_recency_branching: true, run_end_encoded_iids: true, temporary_directory: temp.path().into(), ..Default::default()
    }).unwrap();
    let job = CompactionJob { table, inputs: vec![key], part: vec![], output: TrieKey::new(1, None, vec![], BlockIndex(0)).unwrap(), recency_mode: RecencyMode::Partition };
    let notification = executor.execute(&job, &CancellationToken::new()).await.unwrap();
    assert_eq!(notification.tries.len(), 3);
    let mut counts = BTreeMap::new();
    let mut versions = Vec::new();
    for detail in &notification.tries {
        let key: TrieKey = detail.trie_key.as_ref().unwrap().parse().unwrap();
        let bytes = store.get(&ObjectKey::new(slug.data_key(&key)).unwrap()).await.unwrap();
        let mut reader = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        let mut count = 0;
        for page in 0..reader.page_count() {
            let page = EventBatch::new(reader.read_page(page).unwrap()).unwrap();
            assert!(page.len() <= 2);
            count += page.len();
            for row in 0..page.len() {
                let header = page.header(row).unwrap();
                assert_eq!(header.iid, Iid([0; 16]));
                versions.push(header.system_from);
            }
        }
        counts.insert(key.recency(), count);
        let metadata = store.get(&ObjectKey::new(slug.metadata_key(&key)).unwrap()).await.unwrap();
        let index = rtdb_format::run_index::RunIndexRef::try_from(detail.run_index.as_ref().unwrap()).unwrap();
        let extent = detail.metadata_file_size.unwrap();
        let opened = MetadataFile::read_reserved(std::io::Cursor::new(metadata), Some((&index, extent)), &memory).unwrap();
        let reopened = &opened.file;
        let point = &opened.point.as_ref().unwrap().directory;
        assert_eq!(point.decoder.page_count(), reader.page_count());
        assert_eq!(point.nodes().iter().filter_map(|node| match node {
            rtdb_format::run_index::PointNode::Leaf { rows, .. } => Some(*rows),
            _ => None,
        }).sum::<usize>(), count);
        if key.recency().is_some() {
            assert!(reader.page_count() >= 3);
            assert!(reopened.nodes().iter().any(|node| matches!(node, MetadataNode::RecencyBranch(_))));
        }
    }
    assert_eq!(counts, BTreeMap::from([
        (None, 1),
        (Some(recency_partition(Timestamp(6), RecencyPartition::Week).unwrap()), 5),
        (Some(recency_partition(Timestamp(week + 7), RecencyPartition::Week).unwrap()), 7),
    ]));
    versions.sort_unstable();
    assert_eq!(versions, rows.iter().rev().map(|row| row.system_from).collect::<Vec<_>>());
    assert_eq!(executor.execute(&job, &CancellationToken::new()).await.unwrap(), notification);
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn compressed_data_and_metadata_compact_with_identical_retry_bytes() {
    use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
    for codec in [arrow_ipc::CompressionType::LZ4_FRAME, arrow_ipc::CompressionType::ZSTD] {
        let temporary = tempfile::tempdir().unwrap();
        let table = TableRef::new("public", "compressed"); let slug = TableSlug::for_unrecorded_table(&table).unwrap();
        let input = TrieKey::l0(BlockIndex(0)).unwrap(); let store = Arc::new(MemoryStore::default());
        let rows = vec![StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(42))])), recency: None }];
        let data = build_event_batch(&rows, Some(StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))])), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true); metadata.write_leaf(&data).unwrap(); let (metadata, _) = metadata.finish().unwrap();
        for (key, bytes) in [(ObjectKey::new(slug.data_key(&input)).unwrap(), write_file(&data.schema(), &[data]).unwrap()), (ObjectKey::new(slug.metadata_key(&input)).unwrap(), metadata.write().unwrap())] {
            let mut reader = ArrowFile::open(bytes.into(), None).unwrap();
            let options = IpcWriteOptions::default().try_with_compression(Some(codec)).unwrap();
            let mut writer = FileWriter::try_new_with_options(Vec::new(), &reader.schema(), options).unwrap();
            for page in 0..reader.page_count() { writer.write(&reader.read_page(page).unwrap()).unwrap(); }
            writer.finish().unwrap(); store.put(&key, writer.into_inner().unwrap().into()).await.unwrap();
        }
        let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
        let memory = MemoryBudget::new(1 << 29);
        let executor = SegmentCompactor::new(store.clone(), state, Arc::clone(&memory), StorageVersion(6), StorageEpoch(0), MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() }).unwrap();
        let job = CompactionJob { table, inputs: vec![input], part: vec![], output: TrieKey::new(1, None, vec![], BlockIndex(0)).unwrap(), recency_mode: RecencyMode::Partition };
        let first = executor.execute(&job, &CancellationToken::new()).await.unwrap();
        let output: TrieKey = first.tries[0].trie_key.as_ref().unwrap().parse().unwrap();
        let key = ObjectKey::new(slug.data_key(&output)).unwrap(); let bytes = store.get(&key).await.unwrap();
        let mut reader = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        assert_eq!(EventBatch::new(reader.read_page(0).unwrap()).unwrap().read_event(0).unwrap(), rows[0]);
        assert_eq!(executor.execute(&job, &CancellationToken::new()).await.unwrap(), first);
        assert_eq!(store.get(&key).await.unwrap(), bytes);
        assert_eq!(memory.used_bytes(), 0); assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0);
    }
}

#[test]
fn recency_partition_boundaries_are_inclusive() {
    let monday = rtdb_types::CivilDate::from_ymd(2020, 1, 6).unwrap();
    let micros = monday.epoch_day() * 86_400_000_000;
    assert_eq!(recency_partition(Timestamp(micros), RecencyPartition::Week).unwrap(), monday);
    assert_eq!(recency_partition(Timestamp(micros + 1), RecencyPartition::Week).unwrap(), rtdb_types::CivilDate::from_ymd(2020, 1, 13).unwrap());
}

#[test]
fn recency_partitions_cover_wide_calendar_years_and_all_timestamp_values() {
    use rtdb_types::CivilDate;
    for year in [-280_000, 0, 280_000] {
        for (partition, month, day, next_year, next_month, next_day) in [
            (RecencyPartition::Week, 1, 3, year, 1, 10),
            (RecencyPartition::Month, 1, 1, year, 2, 1),
            (RecencyPartition::Quarter, 1, 1, year, 4, 1),
            (RecencyPartition::Year, 1, 1, year + 1, 1, 1),
        ] {
            let boundary = CivilDate::from_ymd(year, month, day).unwrap();
            let micros = boundary.epoch_day() * 86_400_000_000;
            assert_eq!(recency_partition(Timestamp(micros), partition).unwrap(), boundary);
            assert_eq!(recency_partition(Timestamp(micros + 1), partition).unwrap(), CivilDate::from_ymd(next_year, next_month, next_day).unwrap());
        }
    }
    for partition in [RecencyPartition::Week, RecencyPartition::Month, RecencyPartition::Quarter, RecencyPartition::Year] {
        assert!(recency_partition(Timestamp::MIN, partition).is_ok());
        assert!(recency_partition(Timestamp::MAX, partition).is_ok());
    }
}

#[tokio::test]
async fn compaction_preserves_raw_decimal_coefficients_in_current_and_historical_pages() {
    use rtdb_format::data::copy_event_batch;
    use rtdb_types::DecimalValue;
    let temporary = tempfile::tempdir().unwrap();
    let table = TableRef::new("public", "decimals");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let input = TrieKey::l0(BlockIndex(0)).unwrap();
    let store = Arc::new(MemoryStore::default());
    let ty = LogicalType::Scalar(ScalarType::Decimal { precision: -1, scale: i32::MAX, bit_width: 128 });
    let fields = BTreeMap::from([("value".into(), ty)]);
    let events: Vec<_> = [123i128, 456].into_iter().enumerate().map(|(index, coefficient)| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([0; 16]), system_from: Timestamp(20 - index as i64), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::Decimal(DecimalValue::new(coefficient.to_be_bytes().to_vec(), -1, i32::MAX, 128).unwrap()))])), recency: None,
    }).collect();
    let data = copy_event_batch(&events, Some(fields.into()), None).unwrap();
    let mut metadata = MetadataBuilder::new(false, true);
    metadata.write_leaf(&data).unwrap();
    let (metadata, _) = metadata.finish().unwrap();
    store.put(&ObjectKey::new(slug.data_key(&input)).unwrap(), Bytes::from(write_file(&data.schema(), &[data]).unwrap())).await.unwrap();
    store.put(&ObjectKey::new(slug.metadata_key(&input)).unwrap(), Bytes::from(metadata.write().unwrap())).await.unwrap();
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 << 20);
    let executor = SegmentCompactor::new(store.clone(), state, memory.clone(), StorageVersion(6), StorageEpoch(0), MergeConfig {
        page_size: 1, run_end_encoded_iids: true, temporary_directory: temporary.path().into(), ..Default::default()
    }).unwrap();
    let job = CompactionJob { table, inputs: vec![input], part: vec![], output: TrieKey::new(1, None, vec![], BlockIndex(0)).unwrap(), recency_mode: RecencyMode::Partition };
    let notification = executor.execute(&job, &CancellationToken::new()).await.unwrap();
    let mut actual = BTreeMap::new();
    let mut written = BTreeMap::new();
    for detail in &notification.tries {
        let key: TrieKey = detail.trie_key.as_ref().unwrap().parse().unwrap();
        let object = ObjectKey::new(slug.data_key(&key)).unwrap();
        let bytes = store.get(&object).await.unwrap();
        written.insert(object, bytes.clone());
        let mut file = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        for page in 0..file.page_count() {
            let batch = EventBatch::new(file.read_page(page).unwrap()).unwrap();
            for row in 0..batch.len() {
                let event = batch.read_event(row).unwrap();
                assert_eq!(event.valid_time, Interval::ALL);
                actual.insert((key.recency().is_some(), event.system_from), event.operation);
            }
        }
    }
    assert_eq!(actual, BTreeMap::from([((false, events[0].system_from), events[0].operation.clone()), ((true, events[1].system_from), events[1].operation.clone())]));
    assert_eq!(executor.execute(&job, &CancellationToken::new()).await.unwrap(), notification);
    for (object, bytes) in written { assert_eq!(store.get(&object).await.unwrap(), bytes); }
    assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn reinsertion_keeps_erase_effective_at_earlier_system_times_after_compaction() {
    use rtdb_temporal::HistoryResolver;
    use rtdb_types::{EventOp, TemporalBounds};

    let temporary = tempfile::tempdir().unwrap();
    let table = TableRef::new("public", "docs");
    let slug = TableSlug::for_unrecorded_table(&table).unwrap();
    let store = Arc::new(MemoryStore::default());
    let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
    let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, TrieConfig::default()).unwrap()));
    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let executor = SegmentCompactor::new(store.clone(), state, Arc::clone(&memory), StorageVersion(6), StorageEpoch(0), MergeConfig {
        temporary_directory: temporary.path().into(), ..Default::default()
    }).unwrap();
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let row = |system, valid_time, operation| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
        system_from: Timestamp(system), valid_time, operation, recency: None,
    };
    let put = |value| StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value))]));
    let erase = row(200, Interval::ALL, StoredOperation::Erase);
    let older = row(100, Interval::ALL, put(10));
    let read = |rows: &[StoredEvent], system, valid| {
        let mut resolver = HistoryResolver::new_in(
            TemporalBounds {
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
                system_time: Interval::from_micros(system, system + 1).unwrap(),
            },
            false,
            Arc::clone(&memory),
        );
        rows.iter().flat_map(|row| resolver.resolve(&row.header(), &row.operation).unwrap())
            .map(|row| match row.source {
                StoredOperation::Put(document) => document.get("value").unwrap().clone(),
                _ => unreachable!(),
            }).collect::<Vec<_>>()
    };

    for (block, (system, validity)) in [
        (300, Interval::from_micros(300, i64::MAX).unwrap()),
        (200, Interval::from_micros(200, i64::MAX).unwrap()),
        (200, Interval::ALL),
        (200, Interval::from_micros(200, 400).unwrap()),
    ].into_iter().enumerate() {
        let block = BlockIndex(block as i64 + 1);
        let input = TrieKey::l0(block).unwrap();
        let selected = [row(system, validity, put(11)), erase.clone()];
        let original = [selected[0].clone(), erase.clone(), older.clone()];
        assert!(read(&original, 100, 350).is_empty());
        assert_eq!(read(&original, system, 350), [Value::I64(11)]);

        let batch = build_event_batch(&selected, Some(fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true);
        metadata.write_leaf(&batch).unwrap();
        let (metadata, _) = metadata.finish().unwrap();
        store.put(&ObjectKey::new(slug.data_key(&input)).unwrap(), write_file(&batch.schema(), &[batch]).unwrap().into()).await.unwrap();
        store.put(&ObjectKey::new(slug.metadata_key(&input)).unwrap(), metadata.write().unwrap().into()).await.unwrap();

        let output = TrieKey::new(1, None, vec![], block).unwrap();
        let job = CompactionJob { table: table.clone(), inputs: vec![input], part: vec![], output, recency_mode: RecencyMode::Partition };
        let notice = executor.execute(&job, &CancellationToken::new()).await.unwrap();
        let mut outputs: Vec<TrieKey> = notice.tries.iter().map(|detail| detail.trie_key().parse().unwrap()).collect();
        outputs.sort();
        let mut compacted = Vec::new();
        for key in outputs {
            let bytes = store.get(&ObjectKey::new(slug.data_key(&key)).unwrap()).await.unwrap();
            let mut file = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
            for page in 0..file.page_count() {
                let batch = EventBatch::new(file.read_page(page).unwrap()).unwrap();
                for index in 0..batch.len() {
                    compacted.push(batch.read_event(index).unwrap());
                }
            }
        }
        assert_eq!(compacted.iter().filter(|row| row.header().op == EventOp::Erase).collect::<Vec<_>>(), [&erase],
            "erase marker after reinsertion at {system} over {validity:?}");
        compacted.push(older.clone());
        compacted.sort_by_key(|row| std::cmp::Reverse(row.system_from));
        assert_eq!(read(&compacted, 100, 350), read(&original, 100, 350));
        assert_eq!(read(&compacted, system, 350), read(&original, system, 350));
    }
    assert_eq!(memory.used_bytes(), 0);
}
