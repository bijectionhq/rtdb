use std::{collections::BTreeMap, sync::Arc, time::Duration};

use logkeeper_contract::{Head, Versioned};
use rtdb_cell::{DomainCollection, erasure_storage};
use rtdb_erasure::{ByReachability, Collector, ErasureStorage, Reclamation};
pub use rtdb_erasure::{Audit, AwaitReason, Collected, DisposalProgress, EraseOutcome, LossReleaseRefusal};
use rtdb_fold_persisted::{catalog::Limits, catalog::Successors, catalog::roots::FollowedSuccessors};
use rtdb_log::{DatabaseLog, KeeperTime, lost_end::LostEnd};
use rtdb_store::directory::{Registers, log_ended::LogEnded};
use rtdb_unit_store::{ObjectStore, keyrings::UnitKeyrings, unit_store::UnitStore};
use rtdb_writer::{DomainId, DomainOptions, DomainStorage};
use {
    rtdb_budget::memory::MemoryBudget,
    rtdb_keys::lineage::LineageSecrets,
    rtdb_value::{error::Result, timestamp::Timestamp},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct WriterCollectionStorage(DomainStorage);

impl WriterCollectionStorage {
    pub fn storage(&self) -> &DomainStorage {
        &self.0
    }

    pub fn erasure(&self) -> ErasureStorage {
        erasure_storage(&self.0)
    }

    pub async fn collect(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> {
        ByReachability::without_retirement().collect(&self.erasure(), log, head).await
    }

    /// The real disposal pass, its step told as [`FixtureDisposal`]: the writer's own unit tests link a second copy of
    /// the writer, whose `DisposalStep` they cannot name.
    pub async fn dispose(&self, pool: &rtdb_log::PoolLog, ended: LogEnded) -> Result<FixtureDisposal> {
        Ok(match ByReachability::without_retirement().dispose(&self.erasure(), pool, ended).await? {
            rtdb_erasure::DisposalStep::Gone => FixtureDisposal::Gone,
            rtdb_erasure::DisposalStep::Deferred => FixtureDisposal::Deferred,
            rtdb_erasure::DisposalStep::Remaining { until } => FixtureDisposal::Remaining { until },
        })
    }

    pub async fn collect_parked(&self, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()> {
        ByReachability::without_retirement().collect_parked(&self.erasure(), pool, db).await
    }

    pub async fn close_fork_edge(&self, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        ByReachability::without_retirement().close_fork_edge(&self.erasure(), parent, child).await
    }

    pub async fn audit(&self, time: &KeeperTime, db: Uuid) -> Result<()> {
        ByReachability::without_retirement().audit(&self.erasure(), time, db).await
    }

    pub async fn page_unfinished_drop(&self, time: &KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        ByReachability::without_retirement().page_unfinished_drop(&self.erasure(), time, db, deadline).await
    }

    pub async fn page_unread_suspension(&self, time: &KeeperTime, db: Uuid, end: u64, erase_by: Timestamp) {
        ByReachability::without_retirement().page_unread_suspension(&self.erasure(), time, db, end, erase_by).await
    }

    pub async fn run_erasures(&self, time: &KeeperTime, issuer: Uuid) -> Result<()> {
        ByReachability::without_retirement().run_erasures(&self.erasure(), time, issuer).await
    }

    pub fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability::without_retirement().followed_successors(store, units, db)
    }

    pub fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        ByReachability::without_retirement().successors_through(store, units, db, chain)
    }
}

/// Fixture handle for running [`rtdb_erasure::Reclamation`] in tests without depending on `rtdb-erasure`.
pub struct FixtureReclamation {
    storage: ErasureStorage,
    time: KeeperTime,
}

impl FixtureReclamation {
    pub fn over(passes: &WriterCollectionStorage, time: KeeperTime) -> Self {
        Self { storage: passes.erasure(), time }
    }

    pub async fn collect_db(&self, log: &DatabaseLog) -> Result<Collected> {
        Reclamation::over(&self.storage, self.time.clone()).collect_db(log).await
    }

    pub async fn collect_disposed(&self, db_id: Uuid) -> Result<DisposalProgress> {
        Reclamation::over(&self.storage, self.time.clone()).collect_disposed(db_id).await
    }

    pub async fn root_registered(&self, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        Reclamation::over(&self.storage, self.time.clone()).root_registered(db_id, through, digest).await
    }

    pub async fn close_fork_edge(&self, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        Reclamation::over(&self.storage, self.time.clone()).close_fork_edge(parent, child).await
    }

    pub async fn audit(&self, db: Uuid) -> Result<Audit> {
        Reclamation::over(&self.storage, self.time.clone()).audit(db).await
    }

    pub async fn release_lost(&self, lost: LostEnd) -> std::result::Result<Collected, LossReleaseRefusal> {
        Reclamation::over(&self.storage, self.time.clone()).release_lost(lost).await
    }

    pub async fn release_lost_to_dropped(&self, lost: LostEnd, dropped: LogEnded) -> Result<()> {
        Reclamation::over(&self.storage, self.time.clone()).release_lost_to_dropped(lost, dropped).await
    }

    pub async fn lost_predecessor(&self, db: Uuid) -> Result<Option<Uuid>> {
        Reclamation::over(&self.storage, self.time.clone()).lost_predecessor(db).await
    }
}

/// Fixture handle for running [`rtdb_erasure::Collector`] in tests without depending on `rtdb-erasure`.
pub struct FixtureCollector {
    storage: ErasureStorage,
    time: KeeperTime,
}

impl FixtureCollector {
    pub fn over(passes: &WriterCollectionStorage, time: KeeperTime) -> Self {
        Self { storage: passes.erasure(), time }
    }

    pub async fn dispose(&self, ended: LogEnded) -> Result<()> {
        Collector::over(&self.storage, self.time.clone()).dispose(ended).await
    }

    pub async fn page_unfinished_drop(&self, database: Uuid, unreadable_by: Option<Timestamp>) -> bool {
        Collector::over(&self.storage, self.time.clone()).page_unfinished_drop(database, unreadable_by).await
    }

    pub async fn run_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseOutcome>> {
        Collector::over(&self.storage, self.time.clone()).run_erasures(issuer).await
    }
}

/// Forwards adapter erasure through `rtdb-cell` for lower-layer erasure integration tests.
pub async fn erase_rows(
    writer: &rtdb_writer::WriterHandle,
    request: rtdb_tx::adapter_erase::EraseRows,
) -> Result<rtdb_tx::adapter_erase::ErasedRows> {
    rtdb_cell::database_handle::adapter_erase::erase_rows(writer, request).await
}

pub async fn erase_selection(
    store: &dyn ObjectStore,
    domain: &str,
    issuer: Uuid,
    key: &[u8],
) -> Result<Option<bytes::Bytes>> {
    rtdb_cell::database_handle::erase_progress::selection(store, domain, issuer, key).await
}

pub fn erase_selection_key(
    domain: &str,
    issuer: Uuid,
    key: &[u8],
) -> Result<rtdb_blob::key::ObjectKey> {
    rtdb_cell::database_handle::erase_progress::selection_key(domain, issuer, key)
}

/// A disposal pass's step, as [`WriterCollectionStorage::dispose`] reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixtureDisposal {
    Gone,
    Deferred,
    Remaining { until: Timestamp },
}

/// The real erasure passes over the objects and keys a writer unit test has opened.
pub fn collection_fixture(
    store: Arc<dyn ObjectStore>,
    keys: Arc<dyn rtdb_unit_store::crypt::KeyService>,
    keyrings: Arc<UnitKeyrings>,
    memory: Arc<MemoryBudget>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    lineage_secrets: Arc<dyn LineageSecrets>,
    marks: Registers,
) -> WriterCollectionStorage {
    let options = DomainOptions {
        monotonic: rtdb_effects::system::monotonic(),
        wall,
        limits: Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: Default::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory,
        buffer_bytes: 1 << 20,
        disposal_pace: Duration::from_secs(60),
        derived_kinds: Default::default(),
        read_cache: None,
        plaintext_tier: rtdb_unit_store::unit_store::PlaintextTier::Off,
        lineage_secrets,
        erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
        erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
        erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
    };
    WriterCollectionStorage(DomainStorage::new(
        DomainId::new("test").unwrap(), store, keys, keyrings, options,
        Arc::new(DomainCollection(ByReachability::without_retirement())),
    ).unwrap().with_masking_marks(marks))
}
