use crate::registers::grant_roots::GrantRootRegisters;
use std::{collections::BTreeMap, sync::Arc};

use logkeeper::{Condition, RegisterError, Tag};
use rtdb_budget::runtime::HostClock;
use rtdb_identity::Clock as _;
use rtdb_log::head_feed::HeadFeed;
use rtdb_store::directory::{Cell, Db, Pool, RegisterObjects, Registers};
use rtdb_store::{ObjectStore};
use {
    rtdb_value::error::{Anomaly, AnomalyCategory, Result},
    rtdb_identity::capability::{GrantRootRotations, GrantRootSource, Root, RootDefinition, RootEdit, RootSet, Rotation, Scope},
};

/// Reads a public verification root through a cell control replica.
pub struct RemoteFootprintRoots {
    registers: crate::registers::Registers,
    dialer: crate::peer::Dialer,
    clock: &'static dyn HostClock,
}

impl RemoteFootprintRoots {
    pub fn new(registers: crate::registers::Registers, dialer: crate::peer::Dialer, clock: &'static dyn HostClock) -> Self {
        Self { registers, dialer, clock }
    }

    pub async fn read(&self, pool: &str, root_id: &str) -> Result<Option<Root>> {
        use crate::peer::{Answer, Request};
        use std::time::Duration;

        let control = Pool::new(rtdb_identity::CONTROL_POOL);
        let members = self.registers.members();
        let ring = crate::registers::ring_position(pool);
        let request = Request::ReadFootprintRoot { pool: Pool::new(pool), root_id: root_id.into() };
        for key in members.ring_from(&control, &ring, crate::rank::K).await? {
            let Some(member) = members.member(&control, &key).await? else { continue };
            if member.expires_at <= self.clock.unix_millis() || member.draining { continue; }
            let reply = tokio::time::timeout(Duration::from_secs(2), self.dialer.request(&member.addr, &request)).await;
            if let Ok(Ok((Answer::FootprintRoot(root), _, peer))) = reply
                && peer.scope.is_control() && peer.node.to_string() == key.node.as_str()
                && crate::edge::writer_digest(peer.key) == member.key_digest
            {
                return Ok(root);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/footprint-root", "No live control replica returned the pool's footprint root"))
    }
}

pub struct GrantRoots {
    registers: Registers,
    feed: HeadFeed,
}

impl GrantRoots {
    pub fn new(store: Arc<dyn ObjectStore>, clock: &'static dyn HostClock) -> Self {
        Self {
            registers: Registers::new(store.clone()),
            feed: HeadFeed::new(Arc::new(crate::registers::log::LogRegisters::new(RegisterObjects::new(store), clock))),
        }
    }

    pub async fn replace(&self, pool: &Pool, version: u64, roots: BTreeMap<String, RootDefinition>) -> Result<()> {
        self.change(pool, |current| current.replace(version, roots)).await
    }

    pub async fn edit(&self, cell: &Cell, pool: &Pool, version: u64, edit: RootEdit) -> Result<()> {
        let (current, condition) = self.current(pool).await?;
        let mut birth = None;
        if let RootEdit::Widen { root_id, maximum_scope } = &edit
            && matches!(maximum_scope.coverage(), Scope::FeedKey { .. })
            && let Some(Scope::DatabaseId { database_id }) = current.roots.get(root_id).map(|root| root.definition.maximum_scope.coverage())
        {
            let db = uuid::Uuid::from_bytes(*database_id);
            birth = self.registers.named_records().named(cell, Db(db)).await?
                .map(|held| (*database_id, rtdb_log::feed_key::at_birth(&held.value.feed_key, db)));
        }
        let database = birth.as_ref().map(|(id, key)| (*id, key.as_slice()));
        self.publish(pool, condition, current.edit(version, edit, database)).await
    }

    pub async fn rotate(&self, cell: &Cell, pool: &Pool, rotation: &Rotation) -> Result<()> {
        self.change(pool, |current| current.rotate(cell.as_str(), pool.as_str(), rotation)).await
    }

    pub async fn replace_due(&self, pool: &Pool, root: Root) -> Result<()> {
        self.change(pool, |current| current.replace_due(root)).await
    }

    async fn change(&self, pool: &Pool, next: impl FnOnce(&RootSet) -> Option<RootSet>) -> Result<()> {
        let (value, condition) = self.current(pool).await?;
        self.publish(pool, condition, next(&value)).await
    }

    async fn current(&self, pool: &Pool) -> Result<(RootSet, Condition)> {
        let held = GrantRootRegisters::new(self.registers.objects()).current(pool).await?;
        Ok(held.map_or_else(|| (RootSet::default(), Condition::Absent), |held| {
            (held.value, Condition::Matches(Tag(held.tag.entity_tag().expect("Logkeeper registers supply entity tags").to_owned())))
        }))
    }

    async fn publish(&self, pool: &Pool, condition: Condition, next: Option<RootSet>) -> Result<()> {
        let value = next.ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden,
            "rtdb.cell/grant-root-change", "The requested grant root change is not authorized at the current version"))?;
        let pool_id = crate::pool_id(pool)?;
        self.feed.put_roots(&pool_id, GrantRootRegisters::key(pool)?, GrantRootRegisters::encode(&value)?.into(),
            condition, value.version).await.map_err(|error| {
            let category = match error { RegisterError::Lost => AnomalyCategory::Busy, _ => AnomalyCategory::Unavailable };
            Anomaly::new(category, "rtdb.cell/grant-root-write", format!("{error:?}"))
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_testkit::memory_store::MemoryStore;
    use {rtdb_value::timestamp::Timestamp, rtdb_identity::capability::{DUE_ROOT_ID, DueSigner, Target}};

    #[tokio::test]
    async fn operator_edits_publish_only_registration_widening_and_removal() {
        use rtdb_store::directory::registers::named::NamedRecord;

        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let database_id = [8; 16];
        let db = Db(uuid::Uuid::from_bytes(database_id));
        let mut birth = NamedRecord::new("orders");
        birth.feed_key = vec![3];
        grants.registers.named_records().create_named(&cell, db, &birth).await.unwrap();

        let due = DueSigner::new(1, &[1; 32]).root();
        grants.replace_due(&pool, due.clone()).await.unwrap();
        let mut definition = DueSigner::new(2, &[2; 32]).root().definition;
        definition.maximum_scope = Scope::DatabaseId { database_id };
        let register = || RootEdit::Register { root_id: "custodian".into(), definition: definition.clone() };
        let widen = |maximum_scope| RootEdit::Widen { root_id: "custodian".into(), maximum_scope };
        let remove = |root_id: &str| RootEdit::Remove { root_id: root_id.into() };

        grants.edit(&cell, &pool, 2, register()).await.unwrap();
        assert!(grants.edit(&cell, &pool, 3, register()).await.is_err());
        assert!(grants.edit(&cell, &pool, 3, widen(Scope::FeedKey { start: vec![4], end: vec![9] })).await.is_err());
        let wide = Scope::FeedKey { start: vec![2], end: vec![4] };
        grants.edit(&cell, &pool, 3, widen(wide.clone())).await.unwrap();
        let held = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(held.roots["custodian"].version, 3);
        assert_eq!(held.roots["custodian"].definition.rule, definition.rule);
        assert_eq!(held.roots["custodian"].definition.maximum_scope, wide);
        assert!(grants.edit(&cell, &pool, 4, widen(definition.maximum_scope)).await.is_err());
        assert!(grants.edit(&cell, &pool, 4, remove(DUE_ROOT_ID)).await.is_err());
        assert!(grants.replace(&pool, 4, BTreeMap::from([
            ("custodian".into(), DueSigner::new(4, &[4; 32]).root().definition),
        ])).await.is_err());
        grants.edit(&cell, &pool, 4, remove("custodian")).await.unwrap();
        let held = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(held.version, 4);
        assert_eq!(held.roots, BTreeMap::from([(DUE_ROOT_ID.into(), due)]));
        for version in 1..=4 {
            assert_eq!(grants.feed.roots_rotated_after(&scope, version - 1).await.unwrap(), Some((version, version)));
        }
        assert_eq!(grants.feed.roots_rotated_after(&scope, 4).await.unwrap(), None);
    }

    #[tokio::test]
    async fn concurrent_admin_updates_publish_only_the_winning_version_to_the_pool_feed() {
        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let roots = |seed| BTreeMap::from([("root".into(), DueSigner::new(1, &[seed; 32]).root().definition)]);
        let (one, other) = tokio::join!(grants.replace(&pool, 1, roots(1)), grants.replace(&pool, 1, roots(1)));
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(grants.feed.roots_rotated_after(&scope, 0).await.unwrap(), Some((1, 1)));
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), None);
        let installed = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(installed.version, 1);
        assert!(grants.replace(&pool, 3, roots(3)).await.is_err());
        grants.replace(&pool, 2, BTreeMap::new()).await.unwrap();
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), Some((2, 2)));
        assert!(GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value.roots.is_empty());
    }

    #[tokio::test]
    async fn due_root_rotation_publishes_the_version_that_refuses_old_tickets() {
        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let first = DueSigner::new(1, &[1; 32]);
        let second = DueSigner::new(2, &[2; 32]);
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let old = first.issue("cell", pool.as_str(), db, cert, now).unwrap();
        grants.replace_due(&pool, first.root()).await.unwrap();
        let (cursor, version) = grants.feed.roots_rotated_after(&scope, 0).await.unwrap().unwrap();
        assert_eq!(version, 1);
        let before = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert!(old.admit(&before.roots[DUE_ROOT_ID], target, cert, now).is_some());

        grants.replace_due(&pool, second.root()).await.unwrap();
        let (_, version) = grants.feed.roots_rotated_after(&scope, cursor).await.unwrap().unwrap();
        let after = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(version, 2);
        assert_eq!(after.version, version);
        assert!(old.admit(&after.roots[DUE_ROOT_ID], target, cert, now).is_none());
        let fresh = second.issue("cell", pool.as_str(), db, cert, now).unwrap();
        assert!(fresh.admit(&after.roots[DUE_ROOT_ID], target, cert, now).is_some());
    }
}

pub struct GrantSource {
    registers: Registers,
    pool: Pool,
    due_keys: rtdb_unit_store::crypt::due_signing::DueSigningKeys,
}

impl GrantSource {
    pub fn new(registers: Registers, pool: Pool, due_keys: rtdb_unit_store::crypt::due_signing::DueSigningKeys) -> Self {
        Self { registers, pool, due_keys }
    }
}

impl GrantRootSource for GrantSource {
    async fn current(&self) -> Result<RootSet> {
        Ok(GrantRootRegisters::new(self.registers.objects()).current(&self.pool).await?.map(|held| held.value).unwrap_or_default())
    }

    async fn signer(&self, version: u64) -> Result<rtdb_identity::capability::DueSigner> {
        self.due_keys.open(version).await.map_err(|_| Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable"))
    }
}

pub struct GrantRotations {
    feed: Arc<HeadFeed>,
    pool: logkeeper_contract::PoolId,
}

impl GrantRotations {
    pub(crate) fn new(feed: Arc<rtdb_log::head_feed::HeadFeed>, pool: logkeeper_contract::PoolId) -> Self {
        Self { feed, pool }
    }
}

impl GrantRootRotations for GrantRotations {
    async fn after(&self, position: u64) -> Result<Option<(u64, u64)>> {
        self.feed.roots_rotated_after(&self.pool, position).await.map_err(|_| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
        })
    }
}
