//! In-memory published Arrow files shared by the scan fixtures and SQL benchmarks.
#![allow(clippy::unwrap_used, reason = "Invalid fixture setup must fail the caller.")]

use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::PartitionState;
use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_ipc::write_file;
use rtdb_storage_encoding::coord::Version;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

pub async fn persist_with_blooms(state: &PartitionState, store: &Arc<UnitStore>, blooms: bool) -> TrieKey {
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
        let events = live.ordered_events().unwrap().iter().map(|event| event.source.event()).collect::<Result<Vec<_>>>().unwrap();
        let batch = build_event_batch(&events, Some(live.column_types().clone()), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, blooms, seed);
        metadata.write_leaf(&batch).unwrap();
        let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let bytes = write_file(batch.schema().as_ref(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let metadata = fixture_metadata(&bytes, metadata);
        let trie = publish_fixture_trie(store, &key, bytes.into(), metadata, Some(statistics)).await;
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
) -> CatalogTrie {
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let put = |bytes| async {
        let name = PhysicalObjectName { sequence: NEXT_SEQUENCE.fetch_add(1, Ordering::Relaxed), ..producer };
        let key = ObjectKey::new(name.to_string()).unwrap();
        let stored = rtdb_unit_store::memory::put(store, &key, &ARROW_FILE, bytes).await.unwrap();
        Some(publication::PhysicalObject {
            name: Some(name.history_name().into()), length: Some(stored.length),
            sha256: Some(stored.sha256.to_vec()), ..Default::default()
        })
    };
    CatalogTrie::published(&publication::File {
        data: put(data).await,
        metadata: put(metadata).await,
        trie_key: Some(key.to_string()),
        summary: Some(publication::Summary { metadata: statistics, ..Default::default() }),
        ..Default::default()
    }).unwrap()
}

