//! Physical log addresses of ended owners that stay behind when their home moves.

use std::sync::Arc;

use rtdb_log::{KeeperTime, PoolLog, Verdict};
use rtdb_store::register::{CasOutcome, Db, Pool, Register, RegisterKey, Tagged};
use rtdb_unit_store::{reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::{PoolLogs, records::ControlFamily, registers::Registers};

/// Passive resolver for one pool's databases over the cell's durable owner locations.
pub struct OwnerPools {
    locations: Register<Pool>,
    home: PoolLog,
    pools: Arc<dyn PoolLogs>,
    store: UnitStore,
}

impl OwnerPools {
    pub fn new(registers: &Registers, home: PoolLog, pools: Arc<dyn PoolLogs>, store: UnitStore) -> Self {
        let locations = registers.shared().objects().family(ControlFamily::OwnerPool.declaration());
        Self { locations, home, pools, store }
    }

    fn key(&self, db: Db, owner: Uuid) -> Result<RegisterKey> {
        self.locations.key(self.home.scope.cell.as_str(), &[&db.to_string(), &Db(owner).to_string()])
    }

    /// Resolves an owner left in an earlier pool, or uses this database's home pool for a local owner.
    /// A settled disposal retires the location and leaves the permanent receipt as the evidence of absence.
    pub async fn owner_pool(&self, db: Db, owner: Uuid) -> Result<PoolLog> {
        let key = self.key(db, owner)?;
        if let Some(location) = self.locations.read(&key).await?
            && let Some(pool) = self.pending_pool(&key, owner, location).await?
            && pool.as_str() != self.home.scope.pool.name.as_str()
        {
            return self.pools.of(&pool).await;
        }
        Ok(self.home.clone())
    }

    /// Called at adoption with the source pool and the owner inventory of its End.
    /// A location already carried by an earlier move remains in the cell register under the same key.
    pub(crate) async fn carry(&self, db: Db, source: &Pool, owners: Vec<Uuid>) -> Result<()> {
        for owner in owners {
            let key = self.key(db, owner)?;
            let location = match self.locations.read(&key).await? {
                existing @ Some(_) => existing,
                None if self.disposal_settled(owner).await? => None,
                None => match self.locations.create(&key, source).await? {
                    CasOutcome::Applied(tag) => Some(Tagged { value: source.clone(), tag }),
                    CasOutcome::Conflict => self.locations.read(&key).await?,
                },
            };
            if let Some(location) = location {
                // Recheck after a create in case disposal settled while the register was being written.
                self.pending_pool(&key, owner, location).await?;
            }
        }
        Ok(())
    }

    async fn pending_pool(&self, key: &RegisterKey, owner: Uuid, location: Tagged<Pool>) -> Result<Option<Pool>> {
        if self.disposal_settled(owner).await? {
            self.locations.delete_tagged(key, &location.tag).await?;
            return Ok(None);
        }
        Ok(Some(location.value))
    }

    async fn disposal_settled(&self, owner: Uuid) -> Result<bool> {
        let records = CollectionRecords::new(&self.store);
        let Some(receipt) = records.disposal_settled(owner).await? else { return Ok(false) };
        let now = KeeperTime::new(&self.home.database(owner)).witness().await?;
        Ok(receipt.lease_deadline.judge(now) == Verdict::Past)
    }
}

#[async_trait::async_trait]
impl rtdb_writer::OwnerPoolResolver for OwnerPools {
    async fn owner_pool(&self, db: Db, owner: Uuid) -> Result<PoolLog> {
        OwnerPools::owner_pool(self, db, owner).await
    }

    async fn bind_owner_birth(&self, db: Db, owner: Uuid) -> Result<PoolLog> {
        let pool = Pool::new(self.home.scope.pool.name.as_str());
        let key = self.key(db, owner)?;
        match self.locations.create(&key, &pool).await? {
            CasOutcome::Applied(_) => Ok(self.home.clone()),
            CasOutcome::Conflict => match self.locations.read(&key).await? {
                Some(existing) if existing.value == pool => Ok(self.home.clone()),
                _ => Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT,
                    "The owner database already has a different birth pool")),
            },
        }
    }

    fn seat_pool(&self) -> PoolLog { self.home.clone() }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use logkeeper_contract::{Refusal};
    use rtdb_fold_persisted::durable_roots::ParentRoots;
    use rtdb_log::{CellLimits, WitnessedDeadline, log_error, memory::KeeperCell};
    use rtdb_unit_store::reclaim_ledger::{DisposalEnd, SegmentExtent};

    use super::*;

    struct Logs(BTreeMap<Pool, PoolLog>);

    #[async_trait::async_trait]
    impl PoolLogs for Logs {
        async fn of(&self, pool: &Pool) -> Result<PoolLog> {
            self.0.get(pool).cloned().ok_or_else(|| log_error(Refusal::NotFound))
        }
    }

    #[tokio::test]
    async fn owner_pool_resolver_is_available_to_local_and_remote_owner_construction() {
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_value::timestamp::Timestamp;

        let cell = HostedCell::new(Arc::new(|| Timestamp(0)));
        let home = cell.logs().observer_pool();
        let earlier = Pool::new("earlier");
        let mut earlier_log = home.clone();
        earlier_log.scope.pool = logkeeper_testkit::test_pool(earlier.as_str());
        let logs = Arc::new(Logs([(earlier.clone(), earlier_log)].into()));
        let registers = Registers::in_memory();
        let resolver = Arc::new(OwnerPools::new(&registers, home, logs, cell.store().as_ref().clone()));
        let db = Db(Uuid::from_u128(1));
        let owner = Uuid::from_u128(2);
        cell.create(db.0).await;
        resolver.carry(db, &earlier, vec![owner]).await.unwrap();

        let opener = cell.storage().reattached(|ports| ports.owner_pools = Some(resolver));
        let remote = opener.owner_pool_resolver().unwrap();
        let core = opener.reader_state(db.0).await.unwrap();
        let local = core.owner_pool_resolver().unwrap();
        assert!(Arc::ptr_eq(remote, local));
        assert_eq!(remote.owner_pool(db, owner).await.unwrap().scope.pool.name.as_str(), earlier.as_str());
    }

    #[tokio::test]
    async fn owner_pools_survive_two_moves_and_retire_only_on_settlement() {
        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let log = Arc::new(keepers.handle(1, Arc::new(ParentRoots::cached())));
        let c = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope());
        let earlier = |pool_name: &str| {
            let mut log = c.clone();
            log.scope.pool = logkeeper_testkit::test_pool(pool_name);
            (Pool::new(pool_name), log)
        };
        let (a_pool, a) = earlier("a");
        let (b_pool, b) = earlier("b");
        let c_pool = c.scope.pool.clone();
        let logs: Arc<dyn PoolLogs> = Arc::new(Logs([(a_pool.clone(), a.clone()), (b_pool.clone(), b.clone())].into()));
        let registers = Registers::in_memory();
        let store = rtdb_unit_store::memory::writer();
        let db = Db(Uuid::from_u128(1));
        let a_owner = Uuid::from_u128(2);
        let b_owner = Uuid::from_u128(3);

        let first = OwnerPools::new(&registers, b, Arc::clone(&logs), store.as_ref().clone());
        first.carry(db, &a_pool, vec![a_owner]).await.unwrap();
        first.carry(db, &a_pool, vec![a_owner]).await.unwrap();
        assert_eq!(first.owner_pool(db, a_owner).await.unwrap().scope.pool, a.scope.pool);
        drop(first);

        let second = OwnerPools::new(&registers, c.clone(), Arc::clone(&logs), store.as_ref().clone());
        second.carry(db, &b_pool, vec![a_owner, b_owner]).await.unwrap();
        drop(second);

        let restarted = OwnerPools::new(&registers, c, logs, store.as_ref().clone());
        assert_eq!(restarted.owner_pool(db, a_owner).await.unwrap().scope.pool, a.scope.pool);
        assert_eq!(restarted.owner_pool(db, b_owner).await.unwrap().scope.pool.name.as_str(), b_pool.as_str());
        assert_eq!(restarted.owner_pool(Db(Uuid::from_u128(4)), a_owner).await.unwrap().scope.pool, c_pool);

        keepers.set_time(1_000_000);
        let deadline = WitnessedDeadline::from_micros(2_000_000);
        let segment = Uuid::from_u128(5);
        let records = CollectionRecords::new(store.as_ref());
        records.write_tombstone(a_owner, None, DisposalEnd::Dropped { end: 1 }).await.unwrap();
        let tombstone = records.tombstones(a_owner).await.unwrap().pop().unwrap();
        records.record_segment_drop(a_owner, segment, SegmentExtent { base: 1, end: 1, begins_log: true }).await.unwrap();
        records.settle_segment_drop(a_owner, segment, deadline).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstone, false).await.unwrap());
        records.delete_tombstone(tombstone).await.unwrap();
        assert!(records.finish_disposal(a_owner).await.unwrap().is_some());
        assert_eq!(restarted.owner_pool(db, a_owner).await.unwrap().scope.pool, a.scope.pool);

        keepers.set_time(3_000_000);
        assert_eq!(restarted.owner_pool(db, a_owner).await.unwrap().scope.pool, c_pool);
        restarted.carry(db, &b_pool, vec![a_owner, b_owner]).await.unwrap();
        assert!(restarted.locations.read(&restarted.key(db, a_owner).unwrap()).await.unwrap().is_none());
        assert_eq!(restarted.owner_pool(db, b_owner).await.unwrap().scope.pool.name.as_str(), b_pool.as_str());
    }
}
