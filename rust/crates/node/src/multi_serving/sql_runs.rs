use std::{collections::BTreeMap, sync::Arc};

use ring::rand::{SecureRandom, SystemRandom};
use rtdb_index::{LiveIndex, Snapshot, TableCatalog, TrieCatalog, branches::{BranchCut, BranchView}};
use rtdb_storage::{IoRegion, LocalStore, ObjectKey, ObjectStore, cache::{BufferPool, CacheBudget}, sealing::EncryptingStore};
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, BlockIndex, Result, MemoryBudget};
use tokio::sync::{Mutex, OnceCell};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct RunCut {
    pub cut: BranchCut,
    pub generation: u64,
}

struct MountedRuns {
    snapshot: Snapshot,
    storage: Arc<BufferPool>,
}

#[derive(Default)]
pub(super) struct SqlRuns {
    current: Mutex<Option<(RunCut, Arc<OnceCell<Option<MountedRuns>>>)>>,
}

impl SqlRuns {
    pub async fn open(
        &self, cut: RunCut, view: &BranchView<'_>, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken,
    ) -> Result<Option<(Snapshot, Arc<BufferPool>)>> {
        let entry = {
            let mut current = self.current.lock().await;
            match current.as_ref() {
                Some((previous, entry)) if *previous == cut => Arc::clone(entry),
                Some((previous, _)) if previous.cut.basis > cut.cut.basis => Arc::new(OnceCell::new()),
                _ => {
                    let entry = Arc::new(OnceCell::new());
                    *current = Some((cut, Arc::clone(&entry)));
                    entry
                }
            }
        };
        let mounted = entry.get_or_try_init(|| async {
            let tables = view.tables().map(|(table, _)| table.clone()).collect();
            let snapshot = rtdb_query::branch_primary_snapshot(view, memory, &tables)?;
            match mount(&snapshot, memory, cancellation).await {
                Ok(mounted) => Ok(mounted),
                Err(error) if cancellation.is_cancelled() => Err(error),
                Err(error) => {
                    tracing::debug!(code = %error.code, "Native SQL could not stage its local runs");
                    Ok(None)
                }
            }
        }).await?;
        Ok(mounted.as_ref().map(|mounted| (mounted.snapshot.clone(), Arc::clone(&mounted.storage))))
    }

    pub async fn invalidate(&self) {
        self.current.lock().await.take();
    }
}

async fn mount(
    source: &Snapshot, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<Option<MountedRuns>> {
    let mut schemas = BTreeMap::new();
    let mut charges = Vec::new();
    let mut tables = Vec::new();
    for table in source.tables() {
        let mut segments = source.iter_segments(&table);
        let Some(segment) = segments.next() else { return Ok(None) };
        if segments.next().is_some() { return Ok(None); }
        let (metadata, charge) = segment.block_metadata()?;
        schemas.insert(table.clone(), metadata);
        charges.extend(charge);
        if segment.row_count() > 0 { tables.push((table.clone(), Arc::clone(segment))); }
    }
    if tables.is_empty() { return Ok(None); }
    let catalog = TableCatalog::default().fold(&schemas)?;
    let directory = tempfile::tempdir().map_err(stage_error)?;
    let root = directory.path().to_owned();
    let region = IoRegion::new().child_holding(Some(Arc::new((directory, charges))));
    let mut key = [0; 32];
    SystemRandom::new().fill(&mut key).map_err(stage_error)?;
    let store = EncryptingStore::new(Arc::new(LocalStore::open_in(root, region)?), &key)?;
    key.fill(0);

    let mut tries = TrieCatalog::default();
    let mut bytes = 0usize;
    let basis = source.tx_basis().ok_or_else(|| stage_error("missing applied basis"))?;
    for (table, segment) in tables {
        let (trie, data, index) = rtdb_replication::stage_live_primary_bytes(&segment, memory, cancellation).await?;
        bytes = bytes.saturating_add(data.len()).saturating_add(index.len());
        if bytes > memory.limit_bytes() { return Ok(None); }
        let entry = catalog.entry(&table).ok_or_else(|| stage_error("missing table entry"))?;
        store.put(&ObjectKey::new(entry.slug.data_key(&trie.key))?, data).await?;
        store.put(&ObjectKey::new(entry.slug.metadata_key(&trie.key))?, index).await?;
        tries = tries.with_tries(table, [trie], basis.system_time)?;
    }
    let live = LiveIndex::new(BlockIndex(1), Some(basis), TrieConfig::default());
    let snapshot = Snapshot::new(Arc::new(tries), Arc::new(catalog), Arc::new(live));
    let storage = Arc::new(BufferPool::with_budget(Arc::new(store), CacheBudget::with_memory(Arc::clone(memory))));
    Ok(Some(MountedRuns { snapshot, storage }))
}

fn stage_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/native-sql-run", error.to_string())
}
