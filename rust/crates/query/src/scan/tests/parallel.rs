use super::*;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_fold_persisted::persisted::ScanProjection;
use rtdb_query_scan::{OpenedRange, PointRowRead, PointVisitor, RangeFile, RangeMetadata, RangePageRead, RangeReadBatch, ScanSource};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

struct Source {
    pages: BTreeMap<TrieKey, (Arc<MetadataFile>, Arc<IndexBatch>)>,
    gate: Arc<Notify>,
    decodes: Arc<AtomicUsize>,
    refuse_parallel_once: bool,
}

struct File {
    key: ObjectKey,
    rows: Arc<IndexBatch>,
    bucket: u8,
    first_read: bool,
    refuse_parallel_once: bool,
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
        &self, _: &TableSlug, trie: &CatalogTrie, _: rtdb_query_scan::RangeDemand, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange> {
        admit(size_of::<File>())?;
        let (metadata, rows) = &self.pages[&trie.key];
        let bucket = trie.key.part()[0];
        let file = File { key: ObjectKey::new(format!("pages/{bucket}")).unwrap(), bucket,
            rows: Arc::clone(rows), gate: Arc::clone(&self.gate), decodes: Arc::clone(&self.decodes),
            first_read: true, refuse_parallel_once: self.refuse_parallel_once };
        let metadata = RangeMetadata::new(Arc::clone(metadata), None, memory.reserve(512)?);
        Ok(OpenedRange { metadata, file: Box::new(file) })
    }
}

#[async_trait]
impl RangeFile for File {
    fn damaged(&self, message: &str) -> rtdb_value::error::Anomaly { unreachable!("The page {} has its published rows: {message}", self.key) }

    async fn read_grouped(&mut self, _: &[usize], _: &ScanProjection, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }

    fn read_ahead(&self, _: &mut dyn Iterator<Item = usize>, _: usize, _: &ScanProjection, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
        assert_eq!(read.page, 0);
        self.decodes.fetch_add(1, Ordering::SeqCst);
        if std::mem::take(&mut self.first_read) {
            if self.bucket == 0 { self.gate.notified().await; }
            else {
                self.gate.notify_one();
                if self.refuse_parallel_once { read.memory.reserve(read.memory.limit_bytes())?; }
            }
        }
        Ok(Arc::clone(&self.rows))
    }
}

#[tokio::test]
async fn disjoint_iid_partitions_with_pushdowns_read_concurrently_and_deliver_in_range_order() {
    check_parallel_scan(Dispatch::Parallel).await;
}

#[tokio::test]
async fn disjoint_iid_partitions_with_pushdowns_retry_sequentially_on_memory_pressure() {
    check_parallel_scan(Dispatch::Retry).await;
}

#[tokio::test]
async fn a_one_row_prefix_decodes_only_the_first_independent_file() {
    check_parallel_scan(Dispatch::FirstRow).await;
}

enum Dispatch { Parallel, Retry, FirstRow }

async fn check_parallel_scan(mode: Dispatch) {
    use rtdb_storage_encoding::coord::Version;
    let refuse_parallel_once = matches!(mode, Dispatch::Retry);
    let (state, table, events) = live_table_with_values((1..=3).map(|n| Value::Utf8(format!("v{n}"))));
    let captured = state.value();
    let put_fields = captured.live().tables()[&table].column_types().clone();
    let source_memory = MemoryBudget::new(1 << 20);
    let mut pages = BTreeMap::new();
    let mut tries = Vec::new();
    for (bucket, event) in events[..2].iter().enumerate() {
        let page = build_event_batch(std::slice::from_ref(event), Some(put_fields.clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
        let mut children = [None; 4];
        children[bucket] = Some(metadata.write_leaf(&page).unwrap());
        metadata.write_iid_branch(children).unwrap();
        let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let key = TrieKey::new(1, None, vec![bucket as u8], Version(1)).unwrap();
        let mut trie = published_fixture_trie(&key, 1, (bucket as u64 + 1) * 2);
        trie.metadata = Some(statistics);
        tries.push(trie);
        pages.insert(key, (Arc::new(metadata), IndexBatch::new(page, &source_memory).unwrap()));
    }
    state.replace_live_tries(table.clone(), tries).unwrap();
    let snapshot = absorbed_fixture_snapshot(&state);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, Arc::clone(&storage));
    let before = memory.used_bytes();
    let probe = rtdb_plan::Relation::scan(scan.clone()).unwrap();
    let mut field = scan.columns[0].clone();
    field.id = ColumnId(1);
    let equality = rtdb_plan::Expr::binary(rtdb_plan::BinaryOp::Eq, field.expression(), scan.columns[0].expression());
    let build = Schema::new(vec![field]).unwrap();
    let mut filters = crate::operators::join_filters::PushdownBuilder::new(
        Some(&equality), &build, probe.schema(), &probe, 2, true, execution.context.as_ref(),
    ).unwrap();
    let keys = rtdb_columnar::ColumnBatch::from_rows(&[vec![Value::Utf8("v1".into())], vec![Value::Utf8("v2".into())]], &memory).unwrap();
    for row in 0..keys.len { filters.insert_arrow(&build, &keys, row, &memory).unwrap(); }
    drop(keys);
    let pushdowns = filters.finish(&memory).unwrap().unwrap();
    let cut = snapshot.tx_basis().unwrap().system_time;
    let system_time = Interval::new(Timestamp::MIN, cut.next().unwrap()).unwrap();
    let mut read = bind_partition(snapshot, storage, scan, execution, TemporalBounds { valid_time: Interval::ALL, system_time }).unwrap();
    read.pushdowns = Some(crate::scan::PushdownFilters(pushdowns));
    let decodes = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    if matches!(mode, Dispatch::FirstRow) { gate.notify_one(); }
    read.source = Arc::new(Source { pages, gate, decodes: Arc::clone(&decodes), refuse_parallel_once });
    let observation = rtdb_query_scan::discarding_scan_observation();
    let part = ScanPart::Local(PartitionScan::new(read, Arc::clone(&observation)));
    let mut scan = ScanParts::new([part].into(), None, observation, Arc::clone(&memory));
    if matches!(mode, Dispatch::FirstRow) { scan.request_prefix(std::num::NonZeroUsize::MIN); }
    let first = tokio::time::timeout(std::time::Duration::from_secs(2), scan.next_batch()).await.unwrap().unwrap().unwrap();
    assert_eq!(first.columns[0].value(0).unwrap(), Value::Utf8("v1".into()));
    if matches!(mode, Dispatch::FirstRow) {
        assert!(scan.next_batch().await.unwrap().is_none());
        assert_eq!(decodes.load(Ordering::SeqCst), 1);
    } else {
        assert_eq!(decodes.load(Ordering::SeqCst), if refuse_parallel_once { 3 } else { 2 });
        let second = scan.next_batch().await.unwrap().unwrap();
        assert_eq!(second.columns[0].value(0).unwrap(), Value::Utf8("v2".into()));
        assert!(scan.next_batch().await.unwrap().is_none());
        assert_eq!(decodes.load(Ordering::SeqCst), if refuse_parallel_once { 4 } else { 2 });
    }
    drop((first, scan));
    assert!(memory.used_bytes() <= before);
    assert_eq!(source_memory.used_bytes(), 0);
}
