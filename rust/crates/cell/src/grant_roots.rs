use std::sync::Arc;

use logkeeper::{Condition, RegisterError, Tag};
use rtdb_budget::runtime::HostClock;
use rtdb_log::head_feed::HeadFeed;
use rtdb_store::{
    ObjectStore,
    directory::{
        Cell, Pool, RegisterObjects, Registers, Tagged,
        registers::{component, encode_at, read_at},
    },
};
use rtdb_trust::{
    admin::{Held, RootRegisterWrite, Successor, TrustRootAdmin},
    capability::{RootRegisterRead, RootRotationFeed, RootSet, RootTransition, SignerCustody},
    rotation::Rotation,
};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    names::{CellName, PoolName},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const GRANT_ROOTS_FORMAT: u32 = 4;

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
    pub fn new(store: &'a RegisterObjects) -> Self {
        Self { store }
    }

    pub fn key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("grant-roots/{pool}/current"))
    }

    pub fn encode(roots: &RootSet) -> Result<Vec<u8>> {
        if roots.version() == 0 || !roots.valid() {
            return Err(invalid_roots());
        }
        encode_at(GRANT_ROOTS_FORMAT, &Snapshot { write_id: Uuid::new_v4(), roots: roots.clone() })
    }

    pub async fn current(&self, pool: &Pool) -> Result<Option<Tagged<RootSet>>> {
        let held = read_at::<Snapshot>(self.store, &Self::key(pool)?, GRANT_ROOTS_FORMAT).await?;
        let Some(Tagged { value: Snapshot { write_id, roots }, tag }) = held else {
            return Ok(None);
        };
        if write_id.is_nil() || roots.version() == 0 || !roots.valid() {
            return Err(invalid_roots());
        }
        Ok(Some(Tagged { value: roots, tag }))
    }
}

fn invalid_roots() -> Anomaly {
    Anomaly::incorrect("rtdb.directory/grant-roots", "Invalid pool grant trust roots")
}

/// Reads a pool's public verification roots through a cell control replica.
pub struct RemoteFootprintRoots {
    registers: crate::registers::Registers,
    dialer: crate::peer::Dialer,
    clock: &'static dyn HostClock,
}

impl RemoteFootprintRoots {
    pub fn new(registers: crate::registers::Registers, dialer: crate::peer::Dialer, clock: &'static dyn HostClock) -> Self {
        Self { registers, dialer, clock }
    }

    pub async fn read(&self, pool: &str) -> Result<Option<RootSet>> {
        use crate::peer::{Answer, Request};
        use std::time::Duration;

        let control = Pool::new(rtdb_identity::CONTROL_POOL);
        let now = crate::wall_millis(self.clock);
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
        let request = Request::ReadFootprintRoot { pool: Pool::new(pool) };
        for member in ordered.into_iter().take(crate::rank::K) {
            let reply = tokio::time::timeout(Duration::from_secs(2), self.dialer.request(member.addr(), &request)).await;
            if let Ok(Ok((Answer::FootprintRoot(roots), _, peer))) = reply
                && peer.scope.is_control()
                && peer.node.to_string() == member.node.as_str()
            {
                return Ok(roots);
            }
        }
        Err(Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb.multi/footprint-root",
            "No live control replica returned the pool's trust roots",
        ))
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

    pub async fn apply(&self, pool: &Pool, version: u64, transition: RootTransition) -> Result<()> {
        self.admin(pool).apply(version, transition).await
    }

    pub async fn rotate(&self, cell: &Cell, pool: &Pool, rotation: Rotation) -> Result<()> {
        let cell = CellName::try_from(cell.as_str().to_owned())?;
        let pool_name = PoolName::try_from(pool.as_str().to_owned())?;
        self.admin(pool).rotate(&cell, &pool_name, rotation).await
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
        Ok(held.map_or_else(
            || Held::new(RootSet::genesis(), Condition::Absent),
            |held| {
                let tag = held.tag.entity_tag().expect("Logkeeper registers supply entity tags").to_owned();
                Held::new(held.value, Condition::Matches(Tag(tag)))
            },
        ))
    }

    async fn publish(&self, successor: Successor<Condition>) -> Result<()> {
        let (value, condition) = successor.into_parts();
        let pool_id = crate::pool_id(self.pool)?;
        self.grants
            .feed
            .put_roots(
                &pool_id,
                GrantRootRegisters::key(self.pool)?,
                GrantRootRegisters::encode(&value)?.into(),
                condition,
                value.version(),
            )
            .await
            .map_err(|error| {
                let category = match error {
                    RegisterError::Lost => AnomalyCategory::Busy,
                    _ => AnomalyCategory::Unavailable,
                };
                Anomaly::new(category, "rtdb.cell/grant-root-write", format!("{error:?}"))
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_trust::{
        capability::{Coverage, LabelCoverage, PoolSigner, RootCeiling, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{key_range::KeyRange, names::RootId, timestamp::Timestamp};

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
        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let database_id = [8; 16];
        let custodian = RootId::try_from("custodian".to_owned()).unwrap();

        let slot = PoolSigner::new(1, &[1; 32]).slot();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let rule = PoolSigner::new(2, &[2; 32]).slot().rule();
        let narrow = RootCeiling {
            coverage: Coverage::Database { id: database_id, birth_key: vec![3], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read),
        };
        let register = || RootTransition::Register {
            id: custodian.clone(),
            ceiling: narrow.clone(),
            rule: rule.clone(),
        };
        let widen = |ceiling| RootTransition::Widen { id: custodian.clone(), ceiling };
        let remove = || RootTransition::Remove { id: custodian.clone() };

        grants.apply(&pool, 2, register()).await.unwrap();
        assert!(grants.apply(&pool, 3, register()).await.is_err());
        let outside = RootCeiling {
            coverage: Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![4], vec![9]).unwrap()] },
            rights: RightSet::only(Right::Read),
        };
        assert!(grants.apply(&pool, 3, widen(outside)).await.is_err());
        let wide = RootCeiling {
            coverage: Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![2], vec![4]).unwrap()] },
            rights: RightSet::only(Right::Read).with(Right::ReadFootprint),
        };
        grants.apply(&pool, 3, widen(wide.clone())).await.unwrap();
        let held = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(held.root(&custodian).unwrap().version(), 3);
        assert_eq!(held.root(&custodian).unwrap().rule(), &rule);
        assert_eq!(held.root(&custodian).unwrap().ceiling(), &wide);
        assert!(grants.apply(&pool, 4, widen(narrow)).await.is_err());
        grants.apply(&pool, 4, remove()).await.unwrap();
        let held = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(held.version(), 4);
        assert!(held.roots().is_empty());
        assert_eq!(held.pool_signer(), Some(&slot));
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
        let register = |name: &str| RootTransition::Register {
            id: RootId::try_from(name.to_owned()).unwrap(),
            ceiling: RootCeiling { coverage: Coverage::Pool, rights: RightSet::only(Right::Read) },
            rule: RootRule::Single { key: PoolSigner::new(1, &[1; 32]).slot().key().clone() },
        };
        let (one, other) = tokio::join!(
            grants.apply(&pool, 1, register("root")),
            grants.apply(&pool, 1, register("root")),
        );
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(grants.feed.roots_rotated_after(&scope, 0).await.unwrap(), Some((1, 1)));
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), None);
        let installed = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(installed.version(), 1);
        assert!(grants.apply(&pool, 3, register("other")).await.is_err());
        grants
            .apply(&pool, 2, RootTransition::Remove { id: RootId::try_from("root".to_owned()).unwrap() })
            .await
            .unwrap();
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), Some((2, 2)));
        assert!(
            GrantRootRegisters::new(grants.registers.objects())
                .current(&pool)
                .await
                .unwrap()
                .unwrap()
                .value
                .roots()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn pool_signer_rotation_publishes_the_version_that_refuses_old_chains() {
        let grants = GrantRoots::new(Arc::new(MemoryStore::default()), &rtdb_testkit::TestHostClock);
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let pool_name = PoolName::try_from("pool".to_owned()).unwrap();
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let (db, subject_key, now) = ([1; 16], [2; 32], Timestamp(1));
        let old = first.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let (cursor, version) = grants.feed.roots_rotated_after(&scope, 0).await.unwrap().unwrap();
        assert_eq!(version, 1);
        let before = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert!(old.verify(&before, subject_key, now).is_ok());

        grants.activate_signer(&pool, 2, &SeedCustody(2)).await.unwrap();
        let (_, version) = grants.feed.roots_rotated_after(&scope, cursor).await.unwrap().unwrap();
        let after = GrantRootRegisters::new(grants.registers.objects()).current(&pool).await.unwrap().unwrap().value;
        assert_eq!(version, 2);
        assert_eq!(after.version(), version);
        assert!(old.verify(&after, subject_key, now).is_err());
        let fresh = second.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        assert!(fresh.verify(&after, subject_key, now).is_ok());
    }

    #[tokio::test]
    async fn root_set_format_refuses_the_previous_snapshot() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let legacy = Snapshot { write_id: Uuid::new_v4(), roots: RootSet::genesis() };
        store
            .put_if(
                &GrantRootRegisters::key(&pool).unwrap(),
                encode_at(3, &legacy).unwrap(),
                rtdb_store::Condition::Absent,
            )
            .await
            .unwrap();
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
        Ok(GrantRootRegisters::new(self.registers.objects())
            .current(&self.pool)
            .await?
            .map(|held| held.value)
            .unwrap_or_else(RootSet::genesis))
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
        let Some(feed) = &self.feed else {
            return Ok(None);
        };
        feed.roots_rotated_after(&self.pool, position).await.map_err(|_| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
        })
    }
}
