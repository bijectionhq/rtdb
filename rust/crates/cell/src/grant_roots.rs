use rtdb_trust::rotation::Rotation;
use std::sync::Arc;

use logkeeper::{Condition, RegisterError, Tag};
use rtdb_budget::runtime::HostClock;
use rtdb_identity::Clock as _;
use rtdb_log::head_feed::HeadFeed;
use rtdb_store::directory::{
    Cell, Db, Pool, RegisterObjects, Registers, Tagged,
    registers::{component, encode_at, read_at},
};
use rtdb_store::ObjectStore;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use {
    rtdb_value::error::{Anomaly, AnomalyCategory, Result},
    rtdb_trust::{admin::{Held, RootRegisterWrite, Successor, TrustRootAdmin}, capability::{RootRotationFeed, RootRegisterRead, Root, RootEdit, RootSet, SignerCustody}},
};

const GRANT_ROOTS_FORMAT: u32 = 3;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    write_id: Uuid,
    roots: RootSet,
}

pub struct GrantRootRegisters<'a> {
    store: &'a RegisterObjects,
}

impl<'a> GrantRootRegisters<'a> {
    pub fn new(store: &'a RegisterObjects) -> Self { Self { store } }

    pub fn key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("grant-roots/{pool}/current"))
    }

    pub fn encode(roots: &RootSet) -> Result<Vec<u8>> {
        if roots.version == 0 || !roots.valid() { return Err(invalid_roots()); }
        encode_at(GRANT_ROOTS_FORMAT, &Snapshot { write_id: Uuid::new_v4(), roots: roots.clone() })
    }

    pub async fn current(&self, pool: &Pool) -> Result<Option<Tagged<RootSet>>> {
        let held = read_at::<Snapshot>(self.store, &Self::key(pool)?, GRANT_ROOTS_FORMAT).await?;
        let Some(Tagged { value: Snapshot { write_id, roots }, tag }) = held else { return Ok(None); };
        if write_id.is_nil() || roots.version == 0 || !roots.valid() { return Err(invalid_roots()); }
        Ok(Some(Tagged { value: roots, tag }))
    }
}

fn invalid_roots() -> Anomaly { Anomaly::incorrect("rtdb.directory/grant-roots", "Invalid pool grant trust roots") }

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
        let now = self.clock.unix_millis();
        let records = self.registers.control_records();
        let live: Vec<_> = records
            .list_members(&control)
            .await?
            .into_iter()
            .filter(|member| member.is_control() && member.expires_at_millis > now)
            .collect();
        let ordered = rtdb_value::rendezvous::rank(
            b"rtdb.cell.footprint-root.v1\0",
            pool,
            &live,
            |member| member.rank_id(),
        );
        let request = Request::ReadFootprintRoot { pool: Pool::new(pool), root_id: root_id.into() };
        for member in ordered.into_iter().take(crate::rank::K) {
            let reply = tokio::time::timeout(Duration::from_secs(2), self.dialer.request(member.addr(), &request)).await;
            if let Ok(Ok((Answer::FootprintRoot(root), _, peer))) = reply
                && peer.scope.is_control() && peer.node.to_string() == member.node.as_str()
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

    fn admin<'a>(&'a self, pool: &'a Pool) -> TrustRootAdmin<PoolRegister<'a>> {
        TrustRootAdmin::new(PoolRegister { grants: self, pool })
    }

    pub async fn edit(&self, cell: &Cell, pool: &Pool, version: u64, edit: RootEdit) -> Result<()> {
        self.admin(pool).edit(version, edit, |database_id| async move {
            let db = uuid::Uuid::from_bytes(database_id);
            Ok(self.registers.named_records().named(cell, Db(db)).await?
                .map(|held| rtdb_log::feed_key::at_birth(&held.value.feed_key, db)))
        }).await
    }

    pub async fn rotate(&self, cell: &Cell, pool: &Pool, rotation: &Rotation) -> Result<()> {
        self.admin(pool).rotate(cell.as_str(), pool.as_str(), rotation).await
    }

    pub async fn activate_signer(&self, pool: &Pool, version: u64, custody: &impl SignerCustody) -> Result<()> {
        self.admin(pool).activate_signer(version, custody).await
    }
}

struct PoolRegister<'a> {
    grants: &'a GrantRoots,
    pool: &'a Pool,
}

impl RootRegisterWrite for PoolRegister<'_> {
    type Tag = Condition;

    async fn current(&self) -> Result<Held<Condition>> {
        let held = GrantRootRegisters::new(self.grants.registers.objects()).current(self.pool).await?;
        Ok(held.map_or_else(|| Held::new(RootSet::default(), Condition::Absent), |held| {
            let tag = held.tag.entity_tag().expect("Logkeeper registers supply entity tags").to_owned();
            Held::new(held.value, Condition::Matches(Tag(tag)))
        }))
    }

    async fn publish(&self, successor: Successor<Condition>) -> Result<()> {
        let (value, condition) = successor.into_parts();
        let pool_id = crate::pool_id(self.pool)?;
        self.grants.feed.put_roots(&pool_id, GrantRootRegisters::key(self.pool)?, GrantRootRegisters::encode(&value)?.into(),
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
    use {rtdb_value::timestamp::Timestamp, rtdb_trust::capability::{DUE_ROOT_ID, PoolSigner, Scope, Target}};

    struct SeedCustody(u8);

    impl SignerCustody for SeedCustody {
        async fn stage(&self, version: u64) -> Result<PoolSigner> {
            Ok(PoolSigner::new(version, &[self.0; 32]))
        }

        async fn open(&self, version: u64) -> Result<PoolSigner> {
            self.stage(version).await
        }
    }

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

        let due = PoolSigner::new(1, &[1; 32]).root();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let mut definition = PoolSigner::new(2, &[2; 32]).root().definition;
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
        grants.edit(&cell, &pool, 4, remove("custodian")).await.unwrap();
        let held = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(held.version, 4);
        assert_eq!(held.roots.len(), 1);
        assert_eq!(held.roots[DUE_ROOT_ID], due);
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
        let cell = Cell::new("cell");
        let register = |name: &str| RootEdit::Register {
            root_id: name.into(),
            definition: PoolSigner::new(1, &[1; 32]).root().definition,
        };
        let (one, other) = tokio::join!(
            grants.edit(&cell, &pool, 1, register("root")),
            grants.edit(&cell, &pool, 1, register("root")),
        );
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(grants.feed.roots_rotated_after(&scope, 0).await.unwrap(), Some((1, 1)));
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), None);
        let installed = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(installed.version, 1);
        assert!(grants.edit(&cell, &pool, 3, register("other")).await.is_err());
        grants.edit(&cell, &pool, 2, RootEdit::Remove { root_id: "root".into() }).await.unwrap();
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), Some((2, 2)));
        assert!(GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value.roots.is_empty());
    }

    #[tokio::test]
    async fn due_root_rotation_publishes_the_version_that_refuses_old_tickets() {
        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let old = first.issue("cell", pool.as_str(), db, cert, now).unwrap();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let (cursor, version) = grants.feed.roots_rotated_after(&scope, 0).await.unwrap().unwrap();
        assert_eq!(version, 1);
        let before = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert!(old.admit(&before.roots[DUE_ROOT_ID], target, cert, now).is_some());

        grants.activate_signer(&pool, 2, &SeedCustody(2)).await.unwrap();
        let (_, version) = grants.feed.roots_rotated_after(&scope, cursor).await.unwrap().unwrap();
        let after = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(version, 2);
        assert_eq!(after.version, version);
        assert!(old.admit(&after.roots[DUE_ROOT_ID], target, cert, now).is_none());
        let fresh = second.issue("cell", pool.as_str(), db, cert, now).unwrap();
        assert!(fresh.admit(&after.roots[DUE_ROOT_ID], target, cert, now).is_some());
    }

    #[tokio::test]
    async fn root_set_format_refuses_the_previous_snapshot() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let legacy = Snapshot { write_id: Uuid::new_v4(), roots: RootSet { version: 1, roots: Default::default() } };
        store.put_if(&GrantRootRegisters::key(&pool).unwrap(), encode_at(2, &legacy).unwrap(), rtdb_store::Condition::Absent).await.unwrap();
        let error = GrantRootRegisters { store: &store }.current(&pool).await.err().unwrap();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
    }
}

pub struct GrantSource {
    registers: Registers,
    pool: Pool,
}

impl GrantSource {
    pub fn new(registers: Registers, pool: Pool) -> Self {
        Self { registers, pool }
    }
}

impl RootRegisterRead for GrantSource {
    async fn current(&self) -> Result<RootSet> {
        Ok(GrantRootRegisters::new(self.registers.objects()).current(&self.pool).await?.map(|held| held.value).unwrap_or_default())
    }
}

pub struct GrantRotations {
    feed: Option<Arc<HeadFeed>>,
    pool: logkeeper_contract::PoolId,
}

impl GrantRotations {
    pub fn new(feed: Option<Arc<HeadFeed>>, pool: logkeeper_contract::PoolId) -> Self {
        Self { feed, pool }
    }
}

impl RootRotationFeed for GrantRotations {
    async fn after(&self, position: u64) -> Result<Option<(u64, u64)>> {
        let Some(feed) = &self.feed else { return Ok(None); };
        feed.roots_rotated_after(&self.pool, position).await.map_err(|_| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
        })
    }
}
