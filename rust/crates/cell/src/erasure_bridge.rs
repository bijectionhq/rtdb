//! Bridge between `rtdb-writer`'s [`DomainStorage`]/[`Collection`] port and `rtdb-erasure`'s
//! writer-independent [`ErasureStorage`]/[`ByReachability`] executors.

use std::sync::Arc;

use logkeeper_contract::{Head, Versioned};
use rtdb_erasure::{ByReachability, DisposalStep as ErasureDisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};
use rtdb_fold_persisted::catalog::{Successors, roots::FollowedSuccessors};
use rtdb_maintenance::jobs::SuccessorSource;
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, restorable_floor::RestorableFloor};
use rtdb_store::directory::log_ended::LogEnded;
use rtdb_unit_store::{ObjectStore, unit_store::UnitStore};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::{Collection, DomainStorage, domain::DisposalStep};
use uuid::Uuid;

struct WriterParkedFloor(DomainStorage);

#[async_trait::async_trait]
impl ParkedFloorReader for WriterParkedFloor {
    async fn retention_floor(
        &self,
        log: &DatabaseLog,
        head: &Versioned<Head>,
        witnessed: Timestamp,
    ) -> Result<RestorableFloor> {
        let database = self.0.reader_at_head(log.clone(), head.clone(), self.0.store().as_ref(), None).await?;
        database.retention_floor(Some(witnessed)).await
    }

    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        self.0.retains_terminal_root(database, through).await
    }
}

/// Projects `rtdb-writer`'s [`DomainStorage`] onto `rtdb-erasure`'s passive [`ErasureStorage`].
pub fn erasure_storage(storage: &DomainStorage) -> ErasureStorage {
    let options = storage.options();
    ErasureStorage::new(
        storage.domain(),
        Arc::clone(storage.store()),
        Arc::clone(storage.keys()),
        ErasureOptions {
            cache_bytes: options.cache_bytes,
            memory: Arc::clone(&options.memory),
            buffer_bytes: options.buffer_bytes,
            monotonic: Arc::clone(&options.monotonic),
            wall: Arc::clone(&options.wall),
            disposal_pace: options.disposal_pace,
            lineage_secrets: Arc::clone(&options.lineage_secrets),
            erase_ledger_bytes: options.erase_ledger_bytes,
            erase_audit_pages: options.erase_audit_pages,
        },
        storage.families().clone(),
        storage.units().clone(),
        storage.reclaim_registers().clone(),
        Arc::clone(storage.incidents()),
        Arc::new(WriterParkedFloor(storage.clone())),
    )
}

/// Adapts `rtdb-erasure`'s writer-independent [`ByReachability`] executor to `rtdb-writer`'s
/// [`Collection`] port at the cell/host boundary.
pub struct DomainCollection(pub ByReachability);

#[async_trait::async_trait]
impl Collection for DomainCollection {
    async fn dispose(&self, storage: &DomainStorage, pool: &PoolLog, ended: LogEnded) -> Result<DisposalStep> {
        let erasure = erasure_storage(storage);
        Ok(match self.0.dispose(&erasure, pool, ended).await? {
            ErasureDisposalStep::Gone => DisposalStep::Gone,
            ErasureDisposalStep::Deferred => DisposalStep::Deferred,
            ErasureDisposalStep::Remaining { until } => DisposalStep::Remaining { until },
        })
    }

    async fn collect_parked(&self, storage: &DomainStorage, pool: &PoolLog, db: Uuid) -> Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect_parked(&erasure, pool, db).await
    }

    async fn close_fork_edge(&self, storage: &DomainStorage, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        let erasure = erasure_storage(storage);
        self.0.close_fork_edge(&erasure, parent, child).await
    }

    async fn audit(&self, storage: &DomainStorage, time: &KeeperTime, db: Uuid) -> Result<()> {
        let erasure = erasure_storage(storage);
        self.0.audit(&erasure, time, db).await
    }

    async fn page_unfinished_drop(&self, storage: &DomainStorage, time: &KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        let erasure = erasure_storage(storage);
        self.0.page_unfinished_drop(&erasure, time, db, deadline).await;
    }

    async fn page_unread_suspension(&self, storage: &DomainStorage, time: &KeeperTime, db: Uuid, end: u64, erase_by: Timestamp) {
        let erasure = erasure_storage(storage);
        self.0.page_unread_suspension(&erasure, time, db, end, erase_by).await;
    }

    async fn collect(&self, storage: &DomainStorage, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect(&erasure, log, head).await
    }

    async fn run_erasures(&self, storage: &DomainStorage, time: &KeeperTime, issuer: Uuid) -> Result<()> {
        let erasure = erasure_storage(storage);
        self.0.run_erasures(&erasure, time, issuer).await
    }
}

impl SuccessorSource for DomainCollection {
    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.0.followed_successors(store, units, database)
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.0.successors_through(store, units, database, chain)
    }
}
