use super::*;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{OpenedRange, PointRowRead, PointVisitor, RangeFile, RangeMetadata, RangePageRead, RangeReadBatch, ScanSource};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

struct Source {
    pages: BTreeMap<TrieKey, (Arc<MetadataFile>, Arc<IndexBatch>)>,
    gate: Arc<Notify>,
    decodes: Arc<AtomicUsize>,
}

struct File {
    key: ObjectKey,
    rows: Arc<IndexBatch>,
    bucket: u8,
    gate: Arc<Notify>,
    decodes: Arc<AtomicUsize>,
}

#[async_trait]
impl ScanSource for Source {
    async fn point_events(&self, _: PointEventRead<'_>, _: &mut PointVisitor<'_>) -> Result<Option<usize>> {
        unreachable!("The scan has no point predicate")
    }

    async fn point_rows(&self, _: PointRowRead<'_>, _: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()> {
        unreachable!("The scan has no point predicate")
    }

    async fn open_range(
        &self, _: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange> {
        admit(size_of::<File>())?;
        let (metadata, rows) = &self.pages[&trie.key];
        let bucket = trie.key.part()[0];
        let file = File { key: ObjectKey::new(format!("pages/{bucket}")).unwrap(), bucket,
            rows: Arc::clone(rows), gate: Arc::clone(&self.gate), decodes: Arc::clone(&self.decodes) };
        let metadata = RangeMetadata::new(Arc::clone(metadata), None, memory.reserve(512)?);
        Ok(OpenedRange { metadata, file: Box::new(file) })
    }
}

#[async_trait]
impl RangeFile for File {
    fn key(&self) -> &ObjectKey { &self.key }

    async fn read_grouped(&mut self, _: &[usize], _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }

    fn read_ahead(&self, _: &mut dyn Iterator<Item = usize>, _: usize, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
        assert_eq!(read.page, 0);
        self.decodes.fetch_add(1, Ordering::SeqCst);
        if self.bucket == 0 { self.gate.notified().await; }
        else { self.gate.notify_one(); }
        Ok(Arc::clone(&self.rows))
    }
}

#[tokio::test]
async fn disjoint_iid_partitions_read_concurrently_and_deliver_in_range_order() {
    use rtdb_value::coord::Version;
    let (state, table, events) = live_table();
    let captured = state.value();
    let put_fields = captured.live().tables()[&table].column_types().clone();
    let source_memory = MemoryBudget::new(1 << 20);
    let mut pages = BTreeMap::new();
    let mut tries = Vec::new();
    for (bucket, event) in events[..2].iter().enumerate() {
        let page = build_event_batch(std::slice::from_ref(event), Some(put_fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
        metadata.write_leaf(&page).unwrap();
        let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let key = TrieKey::new(1, None, vec![bucket as u8], Version(1)).unwrap();
        let mut trie = published_fixture_trie(&key, 1, (bucket as u64 + 1) * 2);
        trie.metadata = Some(statistics);
        tries.push(trie);
        pages.insert(key, (Arc::new(metadata), IndexBatch::new(page, &source_memory).unwrap()));
    }
    state.add_tries(&BTreeMap::from([(table.clone(), tries)]), Timestamp(200)).unwrap();
    let snapshot = absorbed_fixture_snapshot(&state);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, Arc::clone(&storage));
    let before = memory.used_bytes();
    let mut read = bind_partition(snapshot, storage, scan, execution, TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }).unwrap();
    let decodes = Arc::new(AtomicUsize::new(0));
    read.source = Arc::new(Source { pages, gate: Arc::new(Notify::new()), decodes: Arc::clone(&decodes) });
    let mut scan = PartitionScan::new(read, rtdb_query_scan::discarding_scan_observation());
    let first = tokio::time::timeout(std::time::Duration::from_secs(2), scan.next_batch()).await.unwrap().unwrap().unwrap();
    assert_eq!(decodes.load(Ordering::SeqCst), 2);
    assert_eq!(first.columns[0].value(0).unwrap(), Value::I64(1));
    let second = scan.next_batch().await.unwrap().unwrap();
    assert_eq!(second.columns[0].value(0).unwrap(), Value::I64(2));
    assert!(scan.next_batch().await.unwrap().is_none());
    drop((first, second, scan));
    assert!(memory.used_bytes() <= before);
    assert_eq!(source_memory.used_bytes(), 0);
}
