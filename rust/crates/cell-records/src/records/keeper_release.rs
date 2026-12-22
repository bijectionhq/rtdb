//! What keeps a pool's nodes needed after its databases left, and the operator's word on a keeper that never comes back.

use super::*;
use logkeeper_contract::Member as KeeperMember;

/// Written by a database's pool before it lets the database move or declares it lost (`ControlFamily::PoolSegmentHold`).
/// Its segments stay on that pool's keepers, and only the pool's own nodes may ask for them to be dropped, so the pool may
/// not retire while this record stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSegmentHold {
    pub database: Db,
}

/// An operator's statement that one keeper's store no longer exists (`ControlFamily::DestroyedKeeperStore`). It stands in
/// for the keeper's own answer, for that exact store and no later one of the same keeper. A disposal that rests on it copies
/// the statement into its incident.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestroyedKeeperStore {
    pub keeper: Uuid,
    pub store: Uuid,
    /// How the operator knows, for the audit.
    pub statement: String,
}

/// The longest statement an operator can record.
pub const MAX_DESTROYED_STORE_STATEMENT: usize = 1024;

impl ControlRecords {
    fn pool_segment_holds(&self) -> Register<PoolSegmentHold> {
        self.store.family(ControlFamily::PoolSegmentHold.declaration())
    }

    fn pool_segment_hold_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::PoolSegmentHold.key(pool.as_str(), &[&db.to_string()])
    }

    /// Keeps `pool` from retiring while `db`'s segments may still be on its keepers. The pool's node writes it before the
    /// move is prepared, while the route still names the pool, so no retirement can miss both.
    pub async fn hold_pool_segments(&self, pool: &Pool, db: Db) -> Result<()> {
        // A record already there says the same thing.
        let _ = self.pool_segment_holds().create(&self.pool_segment_hold_key(pool, db)?, &PoolSegmentHold { database: db }).await?;
        Ok(())
    }

    /// The databases that left `pool` and may still have segments on its keepers.
    pub async fn held_pool_segments(&self, pool: &Pool) -> Result<Vec<Db>> {
        let prefix = ControlFamily::PoolSegmentHold.prefix(pool.as_str(), &[])?;
        let mut databases = Vec::new();
        for key in self.store.list_all(prefix.as_str()).await? {
            if let Some(hold) = self.listed::<PoolSegmentHold>(ControlFamily::PoolSegmentHold, &key).await? {
                databases.push(hold.database);
            }
        }
        Ok(databases)
    }

    /// Whether some database that left `pool` may still have segments on its keepers. The pool may not retire then.
    pub async fn pool_holds_segments(&self, pool: &Pool) -> Result<bool> {
        let prefix = ControlFamily::PoolSegmentHold.prefix(pool.as_str(), &[])?;
        Ok(!self.store.list(prefix.as_str(), None, 1).await?.is_empty())
    }

    /// Ends the hold once every segment that `db` left in `pool` is gone from its keepers.
    pub async fn release_pool_segments(&self, pool: &Pool, db: Db) -> Result<()> {
        self.pool_segment_holds().delete(&self.pool_segment_hold_key(pool, db)?).await
    }

    fn destroyed_keeper_stores(&self) -> Register<DestroyedKeeperStore> {
        self.store.family(ControlFamily::DestroyedKeeperStore.declaration())
    }

    fn destroyed_keeper_store_key(&self, cell: &Cell, keeper: Uuid, store: Uuid) -> Result<RegisterKey> {
        ControlFamily::DestroyedKeeperStore.key(cell.as_str(), &[&keeper.simple().to_string(), &store.simple().to_string()])
    }

    /// Records an operator's statement for good. The first statement for a store stands.
    pub async fn record_destroyed_keeper_store(&self, cell: &Cell, destroyed: &DestroyedKeeperStore) -> Result<()> {
        if destroyed.statement.trim().is_empty() || destroyed.statement.len() > MAX_DESTROYED_STORE_STATEMENT {
            return Err(Anomaly::from_code(crate::errors::DESTROYED_STORE_STATEMENT, format!(
                "The statement must say how the store is known to be destroyed, in at most {MAX_DESTROYED_STORE_STATEMENT} bytes")));
        }
        let key = self.destroyed_keeper_store_key(cell, destroyed.keeper, destroyed.store)?;
        let _ = self.destroyed_keeper_stores().create(&key, destroyed).await?;
        Ok(())
    }

    /// Whether an operator recorded that the exact store of `member` is destroyed.
    pub async fn keeper_store_destroyed(&self, cell: &Cell, member: &KeeperMember) -> Result<bool> {
        Ok(self.destroyed_keeper_store(cell, member).await?.is_some())
    }

    /// The operator's record that the exact store of `member` is destroyed.
    pub async fn destroyed_keeper_store(&self, cell: &Cell, member: &KeeperMember) -> Result<Option<DestroyedKeeperStore>> {
        let (keeper, store) = (Uuid::from_u128(member.keeper.0), Uuid::from_u128(member.store.0));
        let record = self.destroyed_keeper_stores().read(&self.destroyed_keeper_store_key(cell, keeper, store)?).await?;
        Ok(record.map(|record| record.value).filter(|record| record.keeper == keeper && record.store == store))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_pool_with_segments_left_behind_does_not_retire() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (cell, pool, db) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(7)));
        records.hold_pool_segments(&pool, db).await.unwrap();
        records.hold_pool_segments(&pool, db).await.unwrap();
        assert_eq!(records.held_pool_segments(&pool).await.unwrap(), [db]);
        assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
        assert!(records.route_pool_retired(&cell, &pool).await.unwrap().is_none());
        records.release_pool_segments(&pool, db).await.unwrap();
        records.retire_route_pool(&cell, &pool).await.unwrap();
    }

    #[tokio::test]
    async fn a_destroyed_store_never_covers_its_replacement() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let member = |store| KeeperMember {
            keeper: logkeeper_contract::KeeperId(3), zone: logkeeper_contract::Zone::new("z1").unwrap(),
            store: logkeeper_contract::StoreIncarnation(store),
        };
        let mut destroyed = DestroyedKeeperStore {
            keeper: Uuid::from_u128(3), store: Uuid::from_u128(1), statement: String::new(),
        };
        assert_eq!(records.record_destroyed_keeper_store(&cell, &destroyed).await.unwrap_err().code,
            crate::errors::DESTROYED_STORE_STATEMENT);
        destroyed.statement = "The volume was deleted.".to_owned();
        records.record_destroyed_keeper_store(&cell, &destroyed).await.unwrap();
        assert!(records.keeper_store_destroyed(&cell, &member(1)).await.unwrap());
        assert!(!records.keeper_store_destroyed(&cell, &member(2)).await.unwrap());
    }
}
