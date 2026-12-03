//! One test cell for Multi serving: a reference journal, a domain store and key service, and residences over them.

use std::{sync::Arc, time::Duration};

use journal_contract::{MemoryJournal, Principal};
use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_db::{DomainOptions, DomainStorage, MultiDatabase};
use rtdb_index::catalog::Limits;
use rtdb_storage::cache::BufferPool;
use rtdb_store::{MemoryStore, ObjectStore};
use rtdb_stream_journal::{
    CellId, CellLimits, ClaimKind, Durability, Epoch, Keepers, LogHandle, LogSpec, NodeId, PoolId, Scope, StreamConfig,
};
use rtdb_types::{MemoryBudget, Timestamp};
use uuid::Uuid;

const LIMITS: CellLimits = CellLimits { q_cell_ms: 100, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, max_batch_bytes: 4 << 20 };

pub struct TestCell {
    journal: MemoryJournal,
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    storage: DomainStorage,
}

fn scope() -> Scope {
    Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() }
}

impl TestCell {
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::over(Arc::new(MemoryStore::default()), clock)
    }

    /// A cell whose domain objects live in `store`.
    pub fn over(store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        let memory = MemoryBudget::new(64 << 20);
        let buffers = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let options = DomainOptions {
            drift_micros: 1,
            limits: Limits { unannounced_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffers: Arc::clone(&buffers),
            stamps: Arc::new(crate::FixedStamps { lower: Timestamp(0), upper: Timestamp(1) }),
            clock,
            collection_grace: Duration::from_secs(60),
        };
        let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store, Arc::new(LocalKeyService::default()), options);
        Self { journal: MemoryJournal::new(), memory, buffers, storage }
    }

    /// `log` as node `node` of the cell opens it.
    pub fn log_on(&self, node: u8, log: &LogHandle) -> LogHandle {
        self.keepers(node).log(log.stream())
    }

    fn keepers(&self, node: u8) -> Keepers {
        let principal = Principal::node([node; 32], NodeId(u128::from(node)), scope());
        Keepers::over(Arc::new(self.journal.handle(principal)), rtdb_stream_journal::JournalId(1), NodeId(u128::from(node)), scope(), LIMITS)
    }

    pub async fn log(&self, inc: Uuid) -> LogHandle {
        let keepers = self.keepers(1);
        let genesis = keepers.genesis(LogSpec {
            nonce: inc.as_u128(), writer_scope: scope(), reader_scope: scope(), quiet_ms: None,
            config: StreamConfig::default(), durability: Durability::default(),
        }).unwrap();
        keepers.create(genesis).await.unwrap()
    }

    /// The writer residence of `inc`, opened from its root under a fresh claim at `epoch`.
    pub async fn writer(&self, inc: Uuid, log: &LogHandle, epoch: u64) -> MultiDatabase {
        let epoch = Epoch(epoch);
        log.claim(epoch, ClaimKind::Writer).await.unwrap();
        let mut database = self.storage.residence(inc, log.clone(), epoch).await.unwrap();
        database.open_from_root().await.unwrap();
        database
    }

    /// A reader of `inc` that never claims.
    pub async fn reader(&self, inc: Uuid, log: &LogHandle) -> MultiDatabase {
        let mut database = self.storage.scratch(inc, Some(log.clone())).await.unwrap();
        database.open_from_root().await.unwrap();
        database
    }
}
