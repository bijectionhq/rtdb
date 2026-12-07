use rtdb_erasure::{Collected, Reclamation};
use rtdb_fold_persisted::{catalog::roots::FollowedSuccessors, pages::Successors};
use rtdb_unit_store::{ObjectStore, unit_store::UnitStore};
use rtdb_testkit::{FixtureDisposal, WriterCollectionStorage};
use rtdb_tx::adapter_erase::{EraseRows, ErasedRows};

use crate::domain::{AdapterErasure, Collection, DisposalStep};

rtdb_testkit::writer_cell_fixture!(
    crate::log_cell::LogCell,
    WriterOnly,
    |passes: &WriterCollectionStorage| FixtureCollection(passes.clone()),
    passes
);

struct WriterOnly;

#[async_trait::async_trait]
impl AdapterErasure for WriterOnly {
    async fn erase(&self, _: &mut MultiDatabase, _: EraseRows) -> Result<ErasedRows> {
        panic!("adapter erase scenarios run in the erasure crate")
    }
}

struct FixtureCollection(WriterCollectionStorage);

#[async_trait::async_trait]
impl Collection for FixtureCollection {
    async fn dispose(&self, _: &DomainStorage, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep> {
        Ok(match self.0.dispose(pool, ended).await? {
            FixtureDisposal::Gone => DisposalStep::Gone,
            FixtureDisposal::Deferred => DisposalStep::Deferred,
            FixtureDisposal::Remaining { until } => DisposalStep::Remaining { until },
        })
    }

    async fn collect_parked(&self, _: &DomainStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()> {
        self.0.collect_parked(pool, db).await
    }

    async fn close_fork_edge(&self, _: &DomainStorage, parent: &rtdb_log::DatabaseLog, child: Uuid) -> Result<()> {
        self.0.close_fork_edge(parent, child).await
    }

    async fn audit(&self, _: &DomainStorage, db: Uuid) -> Result<()> {
        self.0.audit(db).await
    }

    async fn page_unfinished_drop(&self, _: &DomainStorage, db: Uuid, deadline: Option<rtdb_value::timestamp::Timestamp>) {
        self.0.page_unfinished_drop(db, deadline).await
    }

    async fn page_unread_suspension(&self, _: &DomainStorage, db: Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp) {
        self.0.page_unread_suspension(db, end, erase_by).await
    }

    async fn collect(
        &self, storage: &DomainStorage, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.0.collect(log, head, storage.collection_clock()).await
    }

    async fn run_erasures(&self, _: &DomainStorage, issuer: Uuid) -> Result<()> {
        self.0.run_erasures(issuer).await
    }

    async fn discharge_custody_destroys(&self, _: &DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>> {
        self.0.discharge_custody_destroys(db).await
    }

    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.0.followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.0.successors_through(store, units, db, chain)
    }
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> Collected {
    let mut collected = Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(db)).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
        collected.bytes_held_unknown = collected.bytes_held_unknown.saturating_add(pass.bytes_held_unknown);
    }
    collected
}
