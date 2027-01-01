//! In-memory published Arrow files shared by the scan fixtures and SQL benchmarks.
#![allow(clippy::unwrap_used, reason = "Invalid fixture setup must fail the caller.")]

use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::{PartitionState, live::LiveTable};
use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, trie::StoredNode};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_ipc::write_file;
use rtdb_storage_encoding::coord::Version;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

/// Hold the in-memory key lease clock at the captured cut for a long series of reads.
/// The object store, buffer pool and execution timers still use their normal clocks.
pub fn fixed_lease_writer() -> Arc<UnitStore> {
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
    use rtdb_unit_store::memory::{WRITER_LINEAGE, publisher, units_of};
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let leaf = rtdb_blob::memory::MemoryBlobStore::new("captured-reads");
    publisher(&units_of(&leaf, keys), WRITER_LINEAGE)
}

#[derive(Clone, Copy)]
pub enum Pages { Single, Leaves, Indexed }

impl Pages {
    fn write(self, live: &LiveTable, metadata: &mut MetadataBuilder) -> Result<Vec<u8>> {
        let memory = MemoryBudget::new(1 << 30);
        if let Self::Single = self {
            let events = live.ordered_events()?.iter().map(|event| event.source.event()).collect::<Result<Vec<_>>>()?;
            let batch = build_event_batch(&events, Some(live.column_types().clone()), None)?;
            metadata.write_leaf(&batch)?;
            return write_file(batch.schema().as_ref(), &[batch], &memory);
        }
        let pages = live.block_pages(&memory)?;
        let mut offsets = Vec::new();
        let mut batches = Vec::new();
        for node in live.trie().stored_order() {
            let offset = match node {
                StoredNode::Branch(children) => {
                    let children = children.map(|child| child.map(|at| *offsets.get(at).unwrap()));
                    metadata.write_iid_branch(children)?
                }
                StoredNode::Leaf(leaf) => {
                    let rows = leaf.sorted_rows(live)?;
                    let batch = pages.copy(&rows)?;
                    let offset = metadata.write_leaf(batch.as_record_batch())?;
                    batches.push(batch);
                    offset
                }
            };
            offsets.push(offset);
        }
        let schema = batches.first().unwrap().as_record_batch().schema();
        rtdb_ipc::write_file_pages(&schema, batches.iter().map(|batch| batch.as_record_batch()), &memory)
    }
}

pub async fn persist(state: &PartitionState, store: &Arc<UnitStore>, pages: Pages, blooms: bool) -> TrieKey {
    use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_storage_encoding::coord::SpaceId;

    let frozen = state.freeze().unwrap();
    let hi = frozen.hi();
    let key = TrieKey::l0(Version(u64::try_from(hi.tx_id.0).unwrap())).unwrap();
    let snapshot = state.snapshot();
    let seed = snapshot.stats_seed();
    let catalog = snapshot.table_catalog();
    let mut trie_catalog = snapshot.trie_catalog().clone();
    let mut table_stats = BTreeMap::new();
    for (table, live) in frozen.tables() {
        let mut metadata = MetadataBuilder::new(false, blooms, seed);
        let bytes = pages.write(live, &mut metadata).unwrap();
        let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let (metadata, run_index) = if let Pages::Indexed = pages {
            let memory = MemoryBudget::new(1 << 30);
            let directory = rtdb_format::page_directory::PageDirectory::capture_bytes(&bytes, &memory).unwrap();
            let (encoded, index) = metadata.write_run_index(&directory, Vec::new(), &memory).unwrap();
            (encoded.into(), Some(index))
        } else {
            (fixture_metadata(&bytes, metadata), None)
        };
        let trie = publish_fixture_trie(store, &key, bytes.into(), metadata, Some(statistics), run_index).await;
        let live_tries = trie_catalog.iter_tries(table).cloned().chain([trie]);
        trie_catalog = trie_catalog.with_live_tries(table.clone(), live_tries).unwrap();
        table_stats.insert(table.clone(), live.block_metadata(seed).unwrap().0);
    }
    let schema = catalog.fold(&table_stats).unwrap();
    let store: Arc<UnitStore> = store.clone();
    let catalog = BoundedCatalog::empty(
        SpaceId([1; 32]),
        schema,
        store.clone(),
        snapshot.lineage_keys().object_names().clone(),
        PageCache::new(MemoryBudget::new(1 << 20)),
    );
    state.install_head(
        Arc::new(catalog),
        Arc::new(DbHead::genesis([1; 16])),
        Arc::new(trie_catalog),
    );
    state.absorb(hi).unwrap();
    key
}

pub fn fixture_metadata(data: &[u8], metadata: rtdb_format::metadata::MetadataFile) -> bytes::Bytes {
    let directory = rtdb_format::page_directory::PageDirectory::capture_bytes(data, &MemoryBudget::new(1 << 24)).unwrap();
    metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()
}

pub async fn publish_fixture_trie(
    store: &UnitStore, key: &TrieKey, data: bytes::Bytes, metadata: bytes::Bytes,
    statistics: Option<rtdb_format::trie::proto::TrieMetadata>,
    run_index: Option<rtdb_format::run_index::RunIndexRef>,
) -> CatalogTrie {
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;
    use rtdb_storage_encoding::page_layout::{FIXED, Paging};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let put = |bytes, paging: &'static dyn Paging| async move {
        let name = PhysicalObjectName { sequence: NEXT_SEQUENCE.fetch_add(1, Ordering::Relaxed), ..producer };
        let key = ObjectKey::new(name.to_string()).unwrap();
        let stored = rtdb_unit_store::memory::put(store, &key, paging, bytes).await.unwrap();
        Some(publication::PhysicalObject {
            name: Some(name.history_name().into()), length: Some(stored.length),
            sha256: Some(stored.sha256.to_vec()), ..Default::default()
        })
    };
    CatalogTrie::published(&publication::File {
        data: put(data, &ARROW_FILE).await,
        metadata: put(metadata, if run_index.is_some() { &FIXED } else { &ARROW_FILE }).await,
        run_index: run_index.map(Into::into),
        trie_key: Some(key.to_string()),
        summary: Some(publication::Summary { metadata: statistics, ..Default::default() }),
        ..Default::default()
    }).unwrap()
}

