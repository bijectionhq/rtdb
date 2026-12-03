//! One test cell for Multi serving: a reference journal, a domain store and key service, and residences over them.

use std::{sync::Arc, time::Duration};

use journal_contract::{MemoryJournal, Principal};
use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_db::{DomainOptions, DomainStorage, MultiDatabase};
use rtdb_index::catalog::Limits;
use rtdb_storage::cache::BufferPool;
use rtdb_store::{MemoryStore, ObjectStore};
use rtdb_stream_journal::{
    CellId, CellLimits, ClaimKind, Durability, Epoch, Journal, Keepers, LogHandle, LogSpec, NodeId, PoolId, Scope,
    StreamConfig, testing::FaultJournal,
};
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp};
use uuid::Uuid;

use crate::{FixedStamps, StampSource};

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
    /// A cell whose keepers sign the interval `[0, 1]` over every challenge.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        let stamps = Arc::new(FixedStamps { lower: Timestamp(0), upper: Timestamp(1) });
        Self::over(Arc::new(MemoryStore::default()), clock, stamps)
    }

    /// A cell whose domain objects live in `store` and whose signed time comes from `stamps`.
    pub fn over(
        store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, stamps: Arc<dyn StampSource>,
    ) -> Self {
        let memory = MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            drift_micros: 1,
            limits: Limits { unannounced_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            clock,
            disposal_pace: Duration::from_secs(5 * 60),
            notice_cadence: Duration::from_secs(5 * 60),
            retired_generation_grace: Duration::from_secs(7 * 24 * 60 * 60),
            artefact_kinds: Vec::new(),
            erasure_observer: None,
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets: Arc::new(rtdb_types::TestLineageSecret),
        };
        let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store, Arc::new(LocalKeyService::default()), options)
            .unwrap().with_stamps(stamps);
        Self { journal: MemoryJournal::new(), memory, buffers: storage.buffers(), storage }
    }

    /// `log` as node `node` of the cell opens it.
    pub fn storage(&self) -> &DomainStorage {
        &self.storage
    }

    pub fn log_on(&self, node: u8, log: &LogHandle) -> LogHandle {
        self.keepers(node).log(log.stream())
    }

    /// `log` as node `node` opens it through a journal whose calls fault as the returned script says.
    pub fn faulted_log_on(&self, node: u8, log: &LogHandle) -> (LogHandle, Arc<FaultJournal<dyn Journal>>) {
        let journal = Arc::new(FaultJournal::new(self.handle(node)));
        (Self::keepers_over(journal.clone(), node).log(log.stream()), journal)
    }

    fn handle(&self, node: u8) -> Arc<dyn Journal> {
        Arc::new(self.journal.handle(Principal::node([node; 32], NodeId(u128::from(node)), scope())))
    }

    fn keepers(&self, node: u8) -> Keepers {
        Self::keepers_over(self.handle(node), node)
    }

    fn keepers_over(journal: Arc<dyn Journal>, node: u8) -> Keepers {
        Keepers::over(journal, rtdb_stream_journal::JournalId(1), NodeId(u128::from(node)), scope(), LIMITS)
    }

    pub async fn log(&self, inc: Uuid) -> LogHandle {
        let keepers = self.keepers(1);
        let genesis = keepers.genesis(LogSpec {
            nonce: inc.as_u128(), writer_scope: scope(), reader_scope: scope(), quiet_ms: None,
            config: StreamConfig::default(), durability: Durability::default(), fork: None,
        }).unwrap();
        keepers.create(genesis).await.unwrap()
    }

    /// The writer residence of `inc`, opened from its root under a fresh claim at `epoch`.
    pub async fn writer(&self, inc: Uuid, log: &LogHandle, epoch: u64) -> MultiDatabase {
        self.try_writer(inc, log, epoch).await.unwrap()
    }

    /// [`Self::writer`], refusing when the claim or the open does.
    pub async fn try_writer(&self, inc: Uuid, log: &LogHandle, epoch: u64) -> Result<MultiDatabase> {
        let epoch = Epoch(epoch);
        log.claim(epoch, ClaimKind::Writer).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.test-cell/claim", format!("The Writer claim failed: {error:?}"))
        })?;
        let mut database = self.storage.claimed_residence(inc, log.clone(), epoch, rtdb_identity::NodeKey::generate()?.signer()).await?;
        database.open_from_root().await?;
        Ok(database)
    }

    /// A reader of `inc` that never claims.
    pub async fn reader(&self, inc: Uuid, log: &LogHandle) -> MultiDatabase {
        let mut database = self.storage.scratch_on(inc, log.clone()).await.unwrap();
        database.open_from_root().await.unwrap();
        database
    }
}
