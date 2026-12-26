//! What keeps a pool's nodes needed after its databases left, and the operator's word on a keeper that never comes back.

use super::*;
use logkeeper_contract::Member as KeeperMember;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release_step;

/// Written by a database's pool before it lets the database move or declares it lost (`ControlFamily::PoolSegmentHold`).
/// Its segments stay on that pool's keepers, and only the pool's own nodes may ask for them to be dropped, so the pool may
/// not retire while this record stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSegmentHold {
    pub database: Db,
}

/// One database's hold on a pool, as one write left it. Only [`ControlRecords::held_pool_segments`] forms one.
///
/// A database can come back to a pool and leave it again, and each leaving writes the hold anew. So a release names the write
/// that its caller judged, and leaves a later one.
#[derive(Debug)]
pub struct HeldPoolSegments {
    database: Db,
    tag: Tag,
}

impl HeldPoolSegments {
    pub fn database(&self) -> Db { self.database }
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
    fn pool_segment_holds(&self) -> RemovableRegister<PoolSegmentHold> {
        self.store.removable(removable_family!(ControlFamily::PoolSegmentHold.declaration()))
    }

    fn pool_segment_hold_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::PoolSegmentHold.key(pool.as_str(), &[&db.to_string()])
    }

    /// Keeps `pool` from retiring while `db`'s segments may still be on its keepers. The pool's node writes it before the
    /// move is prepared, while the route still names the pool, so no retirement can miss both.
    ///
    /// It writes also over a record that stands. A release that judged the pool empty before this call then no longer holds
    /// the record's tag, and cannot end the hold of segments it never saw.
    pub async fn hold_pool_segments(&self, pool: &Pool, db: Db) -> Result<()> {
        let key = self.pool_segment_hold_key(pool, db)?;
        self.pool_segment_holds()
            .exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |_| Ruling::Write(PoolSegmentHold { database: db })).await?
            .into_update(&key)?
            .or_contended(&key)?;
        Ok(())
    }

    /// The databases that left `pool` and may still have segments on its keepers. A hold is named by its key alone, so one whose
    /// bytes are damaged is found and released like any other.
    pub async fn held_pool_segments(&self, pool: &Pool) -> Result<Vec<HeldPoolSegments>> {
        let prefix = ControlFamily::PoolSegmentHold.prefix(pool.as_str(), &[])?;
        let mut held = Vec::new();
        for key in self.store.list_all(prefix.as_str()).await? {
            let named = key.strip_prefix(prefix.as_str()).and_then(rtdb_value::ordered_hex::parse_simple_uuid).map(Db);
            let Some(database) = named else {
                tracing::error!(target: "rtdb::incident", %pool, key, "A hold on a pool names no database. It is not released, and the pool does not retire");
                continue;
            };
            if self.pool_segment_hold_key(pool, database)?.as_str() != key {
                tracing::error!(target: "rtdb::incident", %pool, key, %database, "A hold on a pool stands under another key than its own. It is not released, and the pool does not retire");
                continue;
            }
            let Some((_, tag)) = self.store.get_tagged(&key).await? else { continue };
            held.push(HeldPoolSegments { database, tag });
        }
        Ok(held)
    }

    /// Whether some database that left `pool` may still have segments on its keepers. The pool may not retire then.
    pub async fn pool_holds_segments(&self, pool: &Pool) -> Result<bool> {
        let prefix = ControlFamily::PoolSegmentHold.prefix(pool.as_str(), &[])?;
        Ok(release_step::holds_any(self.store.list(prefix.as_str(), None, 1).await?.as_slice().len()))
    }

    /// Ends the hold that `held` read, once every segment its database left in `pool` is gone from its keepers. The caller
    /// checks that after it read the hold. A hold written since then stands, and answers `false`.
    pub async fn release_pool_segments(&self, held: &HeldPoolSegments) -> Result<bool> {
        Ok(self.pool_segment_holds().delete_tagged(&held.tag).await?.is_absent())
    }

    fn destroyed_keeper_stores(&self) -> Register<DestroyedKeeperStore> {
        self.store.family(ControlFamily::DestroyedKeeperStore.declaration())
    }

    fn destroyed_keeper_store_key(&self, cell: &Cell, keeper: Uuid, store: Uuid) -> Result<RegisterKey> {
        ControlFamily::DestroyedKeeperStore.key(cell.as_str(), &[&keeper.simple().to_string(), &store.simple().to_string()])
    }

    /// Records an operator's statement for good. The first statement for a store stands.
    pub async fn record_destroyed_keeper_store(&self, cell: &Cell, destroyed: &DestroyedKeeperStore) -> Result<()> {
        if !records_step::statement_allowed(
            destroyed.statement.trim().len(), destroyed.statement.len(), MAX_DESTROYED_STORE_STATEMENT,
        ) {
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
        let statement = record.map(|record| record.value);
        let covers = statement.as_ref().is_some_and(|statement| records_step::destroyed_store_matches(
            keeper.as_u128(), store.as_u128(), statement.keeper.as_u128(), statement.store.as_u128(),
        ));
        Ok(release_step::covering_statement(statement, covers))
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
        let held = records.held_pool_segments(&pool).await.unwrap().pop().unwrap();
        assert_eq!(held.database(), db);
        let refused = records.retire_route_pool(&cell, &pool).await.unwrap_err();
        assert_eq!((refused.pool_need(), refused.code), (Some(rtdb_value::error::PoolNeed {
            work: rtdb_value::error::PoolWork::Segments, database: Some(*db.0.as_bytes()), next_at_micros: None, draining: false,
        }), crate::errors::POOL_NOT_EMPTY));
        assert!(records.route_pool_retired(&cell, &pool).await.unwrap().is_none());
        assert!(records.release_pool_segments(&held).await.unwrap());
        records.retire_route_pool(&cell, &pool).await.unwrap();
    }

    #[tokio::test]
    async fn a_damaged_hold_is_released_by_its_key_and_hides_no_other() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let (first, second) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
        for db in [first, second] { records.hold_pool_segments(&pool, db).await.unwrap(); }
        let key = records.pool_segment_hold_key(&pool, first).unwrap();
        let (_, tag) = records.store.get_tagged(key.as_str()).await.unwrap().unwrap();
        records.store.cas(Expected::held(&tag), b"{ no record".as_slice()).await.unwrap().applied().unwrap();
        let held = records.held_pool_segments(&pool).await.unwrap();
        assert_eq!(held.iter().map(HeldPoolSegments::database).collect::<Vec<_>>(), [first, second]);
        for held in &held { assert!(records.release_pool_segments(held).await.unwrap()); }
        assert!(!records.pool_holds_segments(&pool).await.unwrap());
    }

    /// The database comes back to the pool and leaves it again while a release is stopped between its judgement and its
    /// delete. The second leaving's hold stands, so the pool does not retire over the segments it left.
    #[tokio::test]
    async fn a_stopped_release_does_not_end_the_hold_of_a_later_leaving() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (cell, pool, db) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(7)));
        records.hold_pool_segments(&pool, db).await.unwrap();
        let stopped = records.held_pool_segments(&pool).await.unwrap().pop().unwrap();
        records.hold_pool_segments(&pool, db).await.unwrap();
        assert!(!records.release_pool_segments(&stopped).await.unwrap());
        assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
        let held = records.held_pool_segments(&pool).await.unwrap().pop().unwrap();
        assert!(records.release_pool_segments(&held).await.unwrap());
        assert!(!records.pool_holds_segments(&pool).await.unwrap());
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
