//! The cell's grant root register and each pool's signer register (Pass M §3.2, round 28 item 6).
//!
//! A cell has one grant root set, which every pool of the cell admits chains under: its roots are registered once for
//! the cell and rotate in-band. Each pool has its own signer slot, which only that pool trusts.

use rtdb_blob::{RegisterSpace, Tag};
use rtdb_log::terminal_register::Registers;
use rtdb_store::register::{CasOutcome, Cell, Pool, RegisterStore, Tagged, decode_envelope, encode_envelope};
use crate::records::ControlFamily;
use rtdb_trust::{
    access::AssignmentRoot,
    admin::{Genesis, Held, RootRegisterWrite, SignerRegisterWrite, Successor, TrustRootAdmin},
    capability::{PoolRoots, PoolSignerSlot, RootRegisterRead, RootRotationFeed, RootSet, RootTransition, RootVersions, SignerCustody},
    rotation::Rotation,
};
use rtdb_value::{
    error::{Anomaly, Result},
    names::{CellName, PoolName},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const GRANT_ROOTS_FORMAT: u32 = ControlFamily::GrantRoots.declaration().format();
const POOL_SIGNER_FORMAT: u32 = ControlFamily::PoolSigner.declaration().format();

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    write_id: Uuid,
    roots: RootSet,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignerSnapshot {
    write_id: Uuid,
    signer: PoolSignerSlot,
}

pub struct GrantRootRegisters<'a> {
    store: &'a RegisterStore,
}

impl<'a> GrantRootRegisters<'a> {
    pub fn new(store: &'a RegisterStore) -> Self {
        Self { store }
    }

    /// The cell's one grant root register.
    pub fn key(cell: &Cell) -> Result<String> {
        Ok(ControlFamily::GrantRoots.key(cell.as_str(), &["current"])?.into_string())
    }

    /// `pool`'s signer register.
    pub fn signer_key(pool: &Pool) -> Result<String> {
        Ok(ControlFamily::PoolSigner.key(pool.as_str(), &["current"])?.into_string())
    }

    pub fn encode(roots: &RootSet) -> Result<Vec<u8>> {
        if roots.version() == 0 || !roots.valid() {
            return Err(invalid_roots());
        }
        encode_envelope(GRANT_ROOTS_FORMAT, &Snapshot { write_id: Uuid::new_v4(), roots: roots.clone() })
    }

    fn encode_signer(signer: &PoolSignerSlot) -> Result<Vec<u8>> {
        encode_envelope(POOL_SIGNER_FORMAT, &SignerSnapshot { write_id: Uuid::new_v4(), signer: signer.clone() })
    }

    pub async fn current(&self, cell: &Cell) -> Result<Option<Tagged<RootSet>>> {
        let Some((bytes, tag)) = self.store.get_tagged(&Self::key(cell)?).await? else {
            return Ok(None);
        };
        let Snapshot { write_id, roots } = decode_envelope::<Snapshot>(GRANT_ROOTS_FORMAT, &bytes)?;
        if write_id.is_nil() || roots.version() == 0 || !roots.valid() {
            return Err(invalid_roots());
        }
        Ok(Some(Tagged { value: roots, tag }))
    }

    pub async fn signer(&self, pool: &Pool) -> Result<Option<Tagged<PoolSignerSlot>>> {
        let Some((bytes, tag)) = self.store.get_tagged(&Self::signer_key(pool)?).await? else {
            return Ok(None);
        };
        let SignerSnapshot { write_id, signer } = decode_envelope::<SignerSnapshot>(POOL_SIGNER_FORMAT, &bytes)?;
        if write_id.is_nil() {
            return Err(invalid_roots());
        }
        Ok(Some(Tagged { value: signer.checked().map_err(|_| invalid_roots())?, tag }))
    }
}

fn invalid_roots() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOTS, "Invalid cell grant roots or pool signer")
}

fn write_conflict() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOT_WRITE, "Grant root register changed concurrently")
}

/// The cell's grant root administration and its pools' signer activation, over the cell's registers.
pub struct GrantRoots {
    registers: Registers,
    cell: Cell,
}

impl GrantRoots {
    pub fn new(space: RegisterSpace, cell: Cell) -> Self {
        Self { registers: Registers::new(space), cell }
    }

    pub(crate) fn for_pool(&self, pool: Pool) -> GrantSource {
        GrantSource::new(self.registers.clone(), self.cell.clone(), pool)
    }

    #[cfg(test)]
    fn in_memory() -> Self {
        Self { registers: Registers::in_memory(), cell: Cell::new("cell") }
    }

    /// The cell's current grant root set, when it has published one.
    pub async fn current(&self) -> Result<Option<RootSet>> {
        Ok(GrantRootRegisters::new(self.registers.objects()).current(&self.cell).await?.map(|held| held.value))
    }

    /// `pool`'s activated signer slot, when it has one.
    pub async fn signer(&self, pool: &Pool) -> Result<Option<PoolSignerSlot>> {
        Ok(GrantRootRegisters::new(self.registers.objects()).signer(pool).await?.map(|held| held.value))
    }

    /// Registers the deployment's assignment root as the cell's first root, once, when the cell has published no set.
    pub async fn genesis(&self, root: &AssignmentRoot) -> Result<Genesis> {
        TrustRootAdmin::new(CellRegister { grants: self }).genesis(root).await
    }

    /// One operator edit of the cell's grant root set, as its version `version`.
    pub async fn apply(&self, version: u64, transition: RootTransition) -> Result<()> {
        TrustRootAdmin::new(CellRegister { grants: self }).apply(version, transition).await
    }

    /// An in-band rotation of one cell root, signed under its current rule.
    pub(crate) async fn rotate(&self, rotation: Rotation) -> Result<u64> {
        let cell = CellName::try_from(self.cell.as_str().to_owned())?;
        TrustRootAdmin::new(CellRegister { grants: self }).rotate(&cell, rotation).await
    }

    pub async fn activate_signer(&self, pool: &Pool, version: u64, custody: &impl SignerCustody) -> Result<()> {
        TrustRootAdmin::new(SignerRegister { grants: self, pool }).activate_signer(version, custody).await
    }
}

struct CellRegister<'a> {
    grants: &'a GrantRoots,
}

impl RootRegisterWrite for CellRegister<'_> {
    /// The tag the register held when read; `None` while it holds no roots, so the first publication creates it.
    type Tag = Option<Tag>;

    async fn current(&self) -> Result<Held<RootSet, Option<Tag>>> {
        let held = GrantRootRegisters::new(self.grants.registers.objects()).current(&self.grants.cell).await?;
        Ok(held.map_or_else(
            || Held::new(RootSet::genesis(), None),
            |held| Held::new(held.value, Some(held.tag)),
        ))
    }

    async fn publish(&self, successor: Successor<RootSet, Option<Tag>>) -> Result<()> {
        let (value, observed) = successor.into_parts();
        match self.grants.registers.objects().cas(
            &GrantRootRegisters::key(&self.grants.cell)?,
            observed.as_ref(),
            GrantRootRegisters::encode(&value)?,
        ).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => Err(write_conflict()),
        }
    }
}

struct SignerRegister<'a> {
    grants: &'a GrantRoots,
    pool: &'a Pool,
}

impl SignerRegisterWrite for SignerRegister<'_> {
    type Tag = Option<Tag>;

    async fn current(&self) -> Result<Held<Option<PoolSignerSlot>, Option<Tag>>> {
        let held = GrantRootRegisters::new(self.grants.registers.objects()).signer(self.pool).await?;
        Ok(held.map_or_else(|| Held::new(None, None), |held| Held::new(Some(held.value), Some(held.tag))))
    }

    async fn publish(&self, successor: Successor<Option<PoolSignerSlot>, Option<Tag>>) -> Result<()> {
        let (value, observed) = successor.into_parts();
        let slot = value.ok_or_else(invalid_roots)?;
        match self.grants.registers.objects().cas(
            &GrantRootRegisters::signer_key(self.pool)?,
            observed.as_ref(),
            GrantRootRegisters::encode_signer(&slot)?,
        ).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => Err(write_conflict()),
        }
    }
}

/// What one pool's nodes admit under: the cell's grant roots and the pool's own signer, read from their registers.
pub struct GrantSource {
    registers: Registers,
    cell: Cell,
    pool: Pool,
}

impl GrantSource {
    pub fn new(registers: Registers, cell: Cell, pool: Pool) -> Self {
        Self { registers, cell, pool }
    }
}

impl RootRegisterRead for GrantSource {
    async fn current(&self) -> Result<PoolRoots> {
        let registers = GrantRootRegisters::new(self.registers.objects());
        let (roots, signer) = tokio::try_join!(registers.current(&self.cell), registers.signer(&self.pool))?;
        Ok(PoolRoots::new(
            CellName::try_from(self.cell.as_str().to_owned())?,
            PoolName::try_from(self.pool.as_str().to_owned())?,
            roots.map_or_else(RootSet::genesis, |held| held.value),
            signer.map(|held| held.value),
        ))
    }
}

/// The versions the cell's grant root register and one pool's signer register hold.
pub struct GrantRotations {
    registers: Registers,
    cell: Cell,
    pool: Pool,
}

impl GrantRotations {
    pub fn new(registers: Registers, cell: Cell, pool: Pool) -> Self {
        Self { registers, cell, pool }
    }
}

impl RootRotationFeed for GrantRotations {
    async fn after(&self, position: RootVersions) -> Result<Option<RootVersions>> {
        let registers = GrantRootRegisters::new(self.registers.objects());
        let (roots, signer) = tokio::try_join!(registers.current(&self.cell), registers.signer(&self.pool))?;
        let versions = RootVersions {
            cell: roots.map_or(0, |held| held.value.version()),
            signer: signer.map_or(0, |held| held.value.version()),
        };
        Ok((!position.reach(versions)).then_some(versions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_trust::{
        capability::{Chain, Coverage, LabelCoverage, Leaf, PoolSigner, RootCeiling, RootRef, RootRule, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_crypto::signed::Signed;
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

    fn source(grants: &GrantRoots, pool: &str) -> GrantSource {
        GrantSource::new(grants.registers.clone(), grants.cell.clone(), Pool::new(pool))
    }

    #[tokio::test]
    async fn operator_edits_publish_only_registration_widening_and_removal() {
        let grants = GrantRoots::in_memory();
        let pool = Pool::new("pool");
        let rotations = GrantRotations::new(grants.registers.clone(), grants.cell.clone(), pool.clone());
        let database_id = [8; 16];
        let custodian = RootId::try_from("custodian".to_owned()).unwrap();

        let slot = PoolSigner::new(1, &[1; 32]).slot();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let rule = PoolSigner::new(2, &[2; 32]).slot().rule();
        let narrow = RootCeiling {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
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

        grants.apply(1, register()).await.unwrap();
        assert!(grants.apply(2, register()).await.is_err());
        let outside = RootCeiling {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            coverage: Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![4], vec![9]).unwrap()] },
            rights: RightSet::only(Right::Read),
        };
        assert!(grants.apply(2, widen(outside)).await.is_err());
        let wide = RootCeiling {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            coverage: Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![2], vec![4]).unwrap()] },
            rights: RightSet::only(Right::Read).with(Right::ReadFootprint),
        };
        grants.apply(2, widen(wide.clone())).await.unwrap();
        let held = grants.current().await.unwrap().unwrap();
        assert_eq!(held.root(&custodian).unwrap().version(), 2);
        assert_eq!(held.root(&custodian).unwrap().rule(), &rule);
        assert_eq!(held.root(&custodian).unwrap().ceiling(), &wide);
        assert!(grants.apply(3, widen(narrow)).await.is_err());
        grants.apply(3, remove()).await.unwrap();
        let held = grants.current().await.unwrap().unwrap();
        assert_eq!(held.version(), 3);
        assert!(held.roots().is_empty());
        assert_eq!(grants.signer(&pool).await.unwrap(), Some(slot));
        assert_eq!(rotations.after(RootVersions::default()).await.unwrap(), Some(RootVersions { cell: 3, signer: 1 }));
        assert_eq!(rotations.after(RootVersions { cell: 3, signer: 1 }).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_root_registered_once_for_the_cell_admits_its_chain_in_every_pool() {
        let grants = GrantRoots::in_memory();
        let issuer = PoolSigner::new(1, &[4; 32]);
        let id = RootId::try_from("assignment".to_owned()).unwrap();
        grants
            .apply(1, RootTransition::Register {
                id: id.clone(),
                ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) },
                rule: RootRule::Single { key: issuer.slot().key().clone() },
            })
            .await
            .unwrap();
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(),
            root: RootRef::Operator(id),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: [6; 32],
            coverage: Coverage::Database { id: [7; 16], birth_key: vec![1], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(60_000_000),
            access: Some(rtdb_trust::access::Access::READ),
        };
        let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, Signed::sign(&leaf, &issuer).unwrap()).unwrap();
        for pool in ["pool-a", "pool-b"] {
            let roots = source(&grants, pool).current().await.unwrap();
            assert_eq!(roots.pool().as_str(), pool);
            assert_eq!(chain.verify(&roots, [6; 32], Timestamp(1)).unwrap(), leaf);
        }
    }

    #[tokio::test]
    async fn genesis_publishes_the_assignment_root_as_the_cells_first_set_and_every_pool_admits_under_it() {
        let grants = GrantRoots::in_memory();
        let issuer = PoolSigner::new(1, &[5; 32]);
        let root = AssignmentRoot::new(issuer.slot().key().clone());
        assert!(grants.current().await.unwrap().is_none());
        assert_eq!(grants.genesis(&root).await.unwrap(), Genesis::Registered);
        assert_eq!(grants.genesis(&root).await.unwrap(), Genesis::Past);
        let held = grants.current().await.unwrap().unwrap();
        assert_eq!(held.version(), 1);
        let id = RootId::try_from(rtdb_trust::access::ASSIGNMENT_ROOT.to_owned()).unwrap();
        assert_eq!(held.root(&id).unwrap().ceiling(), &AssignmentRoot::ceiling());
        for pool in ["pool-a", "pool-b"] {
            assert_eq!(source(&grants, pool).current().await.unwrap().roots(), &held);
        }
        let other = AssignmentRoot::new(PoolSigner::new(1, &[6; 32]).slot().key().clone());
        assert_eq!(grants.genesis(&other).await.unwrap(), Genesis::Past);
        assert_eq!(grants.current().await.unwrap().unwrap(), held);
    }

    #[tokio::test]
    async fn genesis_after_an_operator_edit_is_past() {
        let grants = GrantRoots::in_memory();
        grants
            .apply(1, RootTransition::Register {
                id: RootId::try_from("gateway".to_owned()).unwrap(),
                ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) },
                rule: RootRule::Single { key: PoolSigner::new(1, &[7; 32]).slot().key().clone() },
            })
            .await
            .unwrap();
        let root = AssignmentRoot::new(PoolSigner::new(1, &[5; 32]).slot().key().clone());
        assert_eq!(grants.genesis(&root).await.unwrap(), Genesis::Past);
        let id = RootId::try_from(rtdb_trust::access::ASSIGNMENT_ROOT.to_owned()).unwrap();
        assert!(grants.current().await.unwrap().unwrap().root(&id).is_none());
    }

    #[tokio::test]
    async fn concurrent_admin_updates_publish_only_the_winning_version() {
        let grants = GrantRoots::in_memory();
        let rotations = GrantRotations::new(grants.registers.clone(), grants.cell.clone(), Pool::new("pool"));
        let register = |name: &str| RootTransition::Register {
            id: RootId::try_from(name.to_owned()).unwrap(),
            ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) },
            rule: RootRule::Single { key: PoolSigner::new(1, &[1; 32]).slot().key().clone() },
        };
        let (one, other) = tokio::join!(grants.apply(1, register("root")), grants.apply(1, register("root")));
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(rotations.after(RootVersions::default()).await.unwrap(), Some(RootVersions { cell: 1, signer: 0 }));
        assert_eq!(grants.current().await.unwrap().unwrap().version(), 1);
        assert!(grants.apply(3, register("other")).await.is_err());
        grants.apply(2, RootTransition::Remove { id: RootId::try_from("root".to_owned()).unwrap() }).await.unwrap();
        assert_eq!(rotations.after(RootVersions { cell: 1, signer: 0 }).await.unwrap(), Some(RootVersions { cell: 2, signer: 0 }));
        assert!(grants.current().await.unwrap().unwrap().roots().is_empty());
    }

    #[tokio::test]
    async fn pool_signer_rotation_refuses_old_chains_in_its_pool_and_leaves_other_pools_alone() {
        let grants = GrantRoots::in_memory();
        let pool = Pool::new("pool");
        let rotations = GrantRotations::new(grants.registers.clone(), grants.cell.clone(), pool.clone());
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let pool_name = PoolName::try_from("pool".to_owned()).unwrap();
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let (db, subject_key, now) = ([1; 16], [2; 32], Timestamp(1));
        let old = first.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        grants.activate_signer(&pool, 1, &SeedCustody(1)).await.unwrap();
        let versions = rotations.after(RootVersions::default()).await.unwrap().unwrap();
        assert_eq!(versions, RootVersions { cell: 0, signer: 1 });
        assert!(old.verify(&source(&grants, "pool").current().await.unwrap(), subject_key, now).is_ok());
        assert!(old.verify(&source(&grants, "other").current().await.unwrap(), subject_key, now).is_err());

        grants.activate_signer(&pool, 2, &SeedCustody(2)).await.unwrap();
        assert_eq!(rotations.after(versions).await.unwrap(), Some(RootVersions { cell: 0, signer: 2 }));
        let after = source(&grants, "pool").current().await.unwrap();
        assert!(old.verify(&after, subject_key, now).is_err());
        let fresh = second.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        assert!(fresh.verify(&after, subject_key, now).is_ok());
    }

    #[tokio::test]
    async fn root_set_format_refuses_the_previous_snapshot() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("c");
        let legacy = Snapshot { write_id: Uuid::new_v4(), roots: RootSet::genesis() };
        store
            .create(&GrantRootRegisters::key(&cell).unwrap(), encode_envelope(4, &legacy).unwrap())
            .await
            .unwrap();
        let error = GrantRootRegisters { store: &store }.current(&cell).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
    }
}
