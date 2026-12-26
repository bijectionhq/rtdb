//! The cell's grant root register and each pool's signer register (Pass M §3.2, round 28 item 6).
//!
//! A cell has one grant root set, which every pool of the cell admits chains under: its roots are registered once for
//! the cell and rotate in-band. Each pool has its own signer slot, which only that pool trusts.

use rtdb_blob::RegisterSpace;
use rtdb_log::terminal_register::Registers;
use rtdb_store::register::{CasOutcome, Cell, Expected, Pool, RegisterStore, Tag, Tagged, decode_envelope, encode_envelope};
use crate::records::ControlFamily;
use rtdb_trust::{
    access::AssignmentRoot,
    admin::{Genesis, Held, RootRegisterWrite, SignerRegisterWrite, Successor, TrustRootAdmin},
    capability::{PoolRoots, PoolSignerSlot, RootRegisterRead, RootSet, RootStream, RootTransition, SignerCustody},
    rotation::Rotation,
};
use rtdb_value::{
    error::{Anomaly, Result},
    hash::Digest,
};
use rtdb_domain::{
    names::{CellName, PoolName},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roots_step;

const GRANT_ROOTS_FORMAT: u32 = ControlFamily::GrantRoots.declaration().format();
const POOL_SIGNER_FORMAT: u32 = ControlFamily::PoolSigner.declaration().format();

/// One version of the cell's grant-root stream inside the active authority incarnation.
/// Version zero is the empty predecessor that Control installs when it activates the epoch.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    incarnation: Uuid,
    roots: RootSet,
}

/// The cell's grant roots as read from its register, with the authority incarnation they belong to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldRoots {
    pub incarnation: Uuid,
    pub roots: RootSet,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignerSnapshot {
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

    /// The authenticated source of the cell's grant-root stream.
    pub fn stream(cell: &Cell) -> Result<Digest> {
        Ok(Sha256::new_with_prefix(b"rtdb.authz/grant-root-source/v1\0").chain_update(Self::key(cell)?.as_bytes()).finalize().into())
    }

    pub fn encode(incarnation: Uuid, roots: &RootSet) -> Result<Vec<u8>> {
        if !valid_snapshot(incarnation, roots) {
            return Err(invalid_roots());
        }
        encode_envelope(GRANT_ROOTS_FORMAT, &Snapshot { incarnation, roots: roots.clone() })
    }

    /// Installs the empty predecessor of the grant-root stream for the activated `incarnation`, once.
    /// A register already holding another incarnation keeps the epoch closed.
    pub(crate) async fn install_epoch(&self, cell: &Cell, incarnation: Uuid) -> Result<()> {
        let key = Self::key(cell)?;
        if let CasOutcome::Applied(_) = self.store.create(&key, Self::encode(incarnation, &RootSet::genesis())?).await? {
            return Ok(());
        }
        let held = self.current(cell).await?.map(|record| record.value.incarnation.as_u128());
        if roots_step::installed_epoch(held, incarnation.as_u128()) { Ok(()) } else { Err(invalid_roots()) }
    }

    fn encode_signer(signer: &PoolSignerSlot) -> Result<Vec<u8>> {
        encode_envelope(POOL_SIGNER_FORMAT, &SignerSnapshot { signer: signer.clone() })
    }

    pub async fn current(&self, cell: &Cell) -> Result<Option<Tagged<HeldRoots>>> {
        let Some((bytes, tag)) = self.store.get_tagged(&Self::key(cell)?).await? else {
            return Ok(None);
        };
        let Snapshot { incarnation, roots } = decode_envelope::<Snapshot>(GRANT_ROOTS_FORMAT, &bytes)?;
        if !valid_snapshot(incarnation, &roots) {
            return Err(invalid_roots());
        }
        Ok(Some(Tagged { value: HeldRoots { incarnation, roots }, tag }))
    }

    pub async fn signer(&self, pool: &Pool) -> Result<Option<Tagged<PoolSignerSlot>>> {
        let Some((bytes, tag)) = self.store.get_tagged(&Self::signer_key(pool)?).await? else {
            return Ok(None);
        };
        let SignerSnapshot { signer } = decode_envelope::<SignerSnapshot>(POOL_SIGNER_FORMAT, &bytes)?;
        Ok(Some(Tagged { value: signer.checked().map_err(|_| invalid_roots())?, tag }))
    }
}

/// A nonzero version carries a valid set; version zero is only the empty predecessor.
fn valid_snapshot(incarnation: Uuid, roots: &RootSet) -> bool {
    roots_step::admits_snapshot(incarnation.as_u128(), roots.valid(), roots.version(), roots.roots().len())
}

fn epoch_closed() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOTS, "The cell's root authority epoch is not active")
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

    pub fn for_pool(&self, pool: Pool) -> GrantSource {
        GrantSource::new(self.registers.clone(), self.cell.clone(), pool)
    }

    #[cfg(test)]
    async fn in_memory() -> Self {
        let grants = Self { registers: Registers::in_memory(), cell: Cell::new("cell") };
        GrantRootRegisters::new(grants.registers.objects()).install_epoch(&grants.cell, Uuid::from_u128(7)).await.unwrap();
        grants
    }

    /// Installs the grant-root stream's empty predecessor for fixtures that bypass Control start.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn install_test_epoch(&self) -> Result<Uuid> {
        let incarnation = Uuid::from_u128(7);
        GrantRootRegisters::new(self.registers.objects()).install_epoch(&self.cell, incarnation).await?;
        Ok(incarnation)
    }

    /// The cell's current grant root set, when it has published one.
    pub async fn current(&self) -> Result<Option<RootSet>> {
        Ok(GrantRootRegisters::new(self.registers.objects()).current(&self.cell).await?
            .map(|held| held.value.roots).filter(|roots| roots_step::is_published(roots.version())))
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

    /// Records `digest` as the cell's configured access policy at the next stream version, unless it is the latest
    /// revision already.
    pub async fn record_policy(&self, digest: [u8; 32]) -> Result<()> {
        TrustRootAdmin::new(CellRegister { grants: self }).record_policy(digest).await
    }

    /// Carries Control's accepted terminal revocation snapshot in the root set at the next stream version, unless the
    /// latest version already carries every row.
    pub async fn record_revocations(&self, accepted: &rtdb_domain::principal_revocation::PrincipalRevocations) -> Result<()> {
        TrustRootAdmin::new(CellRegister { grants: self }).record_revocations(accepted).await
    }

    /// An in-band rotation of one cell root, signed under its current rule.
    pub async fn rotate(&self, rotation: Rotation) -> Result<u64> {
        let cell = CellName::try_from(self.cell.as_str().to_owned())?;
        TrustRootAdmin::new(CellRegister { grants: self }).rotate(&cell, rotation).await
    }

    /// [`TrustRootAdmin::activate_signer`] over the signer register of `pool`.
    pub async fn activate_signer(
        &self, pool: &Pool, version: u64, custody: &impl SignerCustody, still_home: impl Future<Output = Result<()>> + Send,
    ) -> Result<()> {
        TrustRootAdmin::new(SignerRegister { grants: self, pool }).activate_signer(version, custody, still_home).await
    }
}

struct CellRegister<'a> {
    grants: &'a GrantRoots,
}

/// The register version read and the active incarnation every successor keeps.
struct Observed {
    tag: Tag,
    incarnation: Uuid,
}

impl RootRegisterWrite for CellRegister<'_> {
    /// Control writes the stream only after activating the epoch installed its empty predecessor.
    type Tag = Observed;

    async fn current(&self) -> Result<Held<RootSet, Observed>> {
        let held = GrantRootRegisters::new(self.grants.registers.objects()).current(&self.grants.cell).await?
            .ok_or_else(epoch_closed)?;
        Ok(Held::new(held.value.roots, Observed { tag: held.tag, incarnation: held.value.incarnation }))
    }

    async fn publish(&self, successor: Successor<RootSet, Observed>) -> Result<()> {
        let (value, observed) = successor.into_parts();
        match self.grants.registers.objects().cas(
            Expected::held(&observed.tag),
            GrantRootRegisters::encode(observed.incarnation, &value)?,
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
            Expected::at(&GrantRootRegisters::signer_key(self.pool)?, observed.as_ref())?,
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
        let cell = CellName::try_from(self.cell.as_str().to_owned())?;
        let pool = PoolName::try_from(self.pool.as_str().to_owned())?;
        let signer = signer.map(|held| held.value);
        Ok(match roots {
            None => PoolRoots::new(cell, pool, RootSet::genesis(), signer),
            Some(held) => {
                let stream = RootStream::new(GrantRootRegisters::stream(&self.cell)?, held.value.incarnation.into_bytes())?;
                PoolRoots::new(cell, pool, held.value.roots, signer).in_stream(stream)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_trust::{
        capability::{Chain, Coverage, LabelCoverage, Leaf, PoolSigner, RootCeiling, RootRef, RootRule, RootTransition, RootVersions},
        rights::{Right, RightSet},
    };
    use rtdb_crypto::signed::Signed;
    use rtdb_value::{key_range::KeyRange, timestamp::Timestamp};
    use rtdb_domain::{names::RootId};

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
        let grants = GrantRoots::in_memory().await;
        let pool = Pool::new("pool");
        let database_id = [8; 16];
        let custodian = RootId::try_from("custodian".to_owned()).unwrap();

        let slot = PoolSigner::new(1, &[1; 32]).slot();
        grants.activate_signer(&pool, 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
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
        assert_eq!(source(&grants, "pool").current().await.unwrap().versions(), RootVersions { cell: 3, signer: 1 });
    }

    #[tokio::test]
    async fn a_root_registered_once_for_the_cell_admits_its_chain_in_every_pool() {
        let grants = GrantRoots::in_memory().await;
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
        let grants = GrantRoots::in_memory().await;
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
        let grants = GrantRoots::in_memory().await;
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
        let grants = GrantRoots::in_memory().await;
        let register = |name: &str| RootTransition::Register {
            id: RootId::try_from(name.to_owned()).unwrap(),
            ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) },
            rule: RootRule::Single { key: PoolSigner::new(1, &[1; 32]).slot().key().clone() },
        };
        let (one, other) = tokio::join!(grants.apply(1, register("root")), grants.apply(1, register("root")));
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(source(&grants, "pool").current().await.unwrap().versions(), RootVersions { cell: 1, signer: 0 });
        assert_eq!(grants.current().await.unwrap().unwrap().version(), 1);
        assert!(grants.apply(3, register("other")).await.is_err());
        grants.apply(2, RootTransition::Remove { id: RootId::try_from("root".to_owned()).unwrap() }).await.unwrap();
        assert_eq!(source(&grants, "pool").current().await.unwrap().versions(), RootVersions { cell: 2, signer: 0 });
        assert!(grants.current().await.unwrap().unwrap().roots().is_empty());
    }

    #[tokio::test]
    async fn pool_signer_rotation_refuses_old_chains_in_its_pool_and_leaves_other_pools_alone() {
        let grants = GrantRoots::in_memory().await;
        let pool = Pool::new("pool");
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let pool_name = PoolName::try_from("pool".to_owned()).unwrap();
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let (db, subject_key, now) = ([1; 16], [2; 32], Timestamp(1));
        let old = first.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        grants.activate_signer(&pool, 1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
        let before = source(&grants, "pool").current().await.unwrap();
        assert_eq!(before.versions(), RootVersions { cell: 0, signer: 1 });
        assert!(old.verify(&before, subject_key, now).is_ok());
        assert!(old.verify(&source(&grants, "other").current().await.unwrap(), subject_key, now).is_err());

        grants.activate_signer(&pool, 2, &SeedCustody(2), std::future::ready(Ok(()))).await.unwrap();
        let after = source(&grants, "pool").current().await.unwrap();
        assert_eq!(after.versions(), RootVersions { cell: 0, signer: 2 });
        assert!(old.verify(&after, subject_key, now).is_err());
        let fresh = second.issue(&cell_name, &pool_name, db, vec![0], subject_key, now).unwrap();
        assert!(fresh.verify(&after, subject_key, now).is_ok());
    }

    #[tokio::test]
    async fn root_set_format_refuses_the_previous_snapshot() {
        #[derive(Serialize)]
        struct Previous {
            write_id: Uuid,
            incarnation: Uuid,
            roots: PreviousRoots,
        }
        #[derive(Serialize)]
        struct PreviousRoots {
            version: u64,
            roots: std::collections::BTreeMap<String, ()>,
        }
        let store = RegisterStore::in_memory();
        let cell = Cell::new("c");
        let legacy = Previous {
            write_id: Uuid::new_v4(), incarnation: Uuid::from_u128(7), roots: PreviousRoots { version: 0, roots: Default::default() },
        };
        store
            .create(&GrantRootRegisters::key(&cell).unwrap(), encode_envelope(7, &legacy).unwrap())
            .await
            .unwrap();
        let error = GrantRootRegisters { store: &store }.current(&cell).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn each_configured_policy_revision_is_an_ordered_stream_position() {
        let grants = GrantRoots::in_memory().await;
        let stream = RootStream::new(GrantRootRegisters::stream(&grants.cell).unwrap(), Uuid::from_u128(7).into_bytes()).unwrap();
        let observed = source(&grants, "pool").current().await.unwrap();
        assert_eq!(observed.configured_position(&[1; 32]).unwrap_err().code, rtdb_trust::errors::GRANT_ROOTS,
            "no revision is recorded before Control records one");

        grants.record_policy([1; 32]).await.unwrap();
        grants.record_policy([1; 32]).await.unwrap();
        let first = source(&grants, "pool").current().await.unwrap();
        assert_eq!(first.versions().cell, 1, "recording the current revision again records nothing");
        assert_eq!(first.configured_position(&[1; 32]).unwrap(), stream.position(1).unwrap());
        assert_eq!(first.configured_position(&[2; 32]).unwrap_err().code, rtdb_trust::errors::CONFIGURATION_DRIFT,
            "a drifted node records no position and is refused definitely");

        let root = AssignmentRoot::new(PoolSigner::new(1, &[5; 32]).slot().key().clone());
        assert_eq!(grants.genesis(&root).await.unwrap(), Genesis::Past);
        grants.record_policy([2; 32]).await.unwrap();
        let second = source(&grants, "pool").current().await.unwrap();
        assert_eq!(second.configured_position(&[2; 32]).unwrap(), stream.position(2).unwrap());
        assert_eq!(second.configured_position(&[1; 32]).unwrap_err().code, rtdb_trust::errors::CONFIGURATION_DRIFT,
            "a superseded revision admits nothing");
        assert!(grants.record_policy([0; 32]).await.is_err());
    }

    #[tokio::test]
    async fn data_hosts_observe_every_accepted_terminal_revocation_in_the_grant_root_snapshot() {
        use rtdb_domain::principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation};

        let grants = GrantRoots::in_memory().await;
        let cell = grants.cell.as_str().to_owned();
        let row = |principal: u8| TerminalPrincipalRevocation::new(cell.clone(), [principal; 32], Uuid::from_u128(principal.into())).unwrap();
        let mut accepted = PrincipalRevocations::empty(cell.clone());
        accepted.observe(row(1)).unwrap();
        assert!(source(&grants, "pool").current().await.unwrap().revocations().unwrap().is_empty());

        grants.record_revocations(&accepted).await.unwrap();
        grants.record_revocations(&accepted).await.unwrap();
        let first = source(&grants, "pool").current().await.unwrap();
        assert_eq!(first.versions().cell, 1, "carrying the same snapshot again records nothing");
        assert_eq!(first.revocations().unwrap(), accepted);

        accepted.observe(row(2)).unwrap();
        grants.record_revocations(&accepted).await.unwrap();
        let second = source(&grants, "pool").current().await.unwrap();
        assert_eq!(second.versions().cell, 2);
        assert_eq!(second.revocations().unwrap(), accepted);
        assert!(second.revocations().unwrap().covers(&first.revocations().unwrap()), "a carried row is never removed");

        let mut conflicting = PrincipalRevocations::empty(cell.clone());
        conflicting.observe(TerminalPrincipalRevocation::new(cell, [1; 32], Uuid::from_u128(9)).unwrap()).unwrap();
        assert!(grants.record_revocations(&conflicting).await.is_err(), "a carried row is never replaced");
    }

    #[test]
    fn only_a_named_valid_stream_can_carry_roots_and_zero_stays_empty() {
        assert!(!roots_step::admits_snapshot(0, true, 1, 1));
        assert!(!roots_step::admits_snapshot(1, false, 1, 1));
        assert!(!roots_step::admits_snapshot(1, true, 0, 1));
        assert!(roots_step::admits_snapshot(1, true, 0, 0));
        assert!(roots_step::admits_snapshot(1, true, 1, 0));
        assert!(roots_step::admits_snapshot(1, true, 1, 1));
        assert!(!roots_step::installed_epoch(None, 1));
        assert!(!roots_step::installed_epoch(Some(1), (1 << 64) | 1));
    }

    #[tokio::test]
    async fn the_stream_belongs_to_the_activated_incarnation_and_stays_closed_before_it() {
        let closed = GrantRoots { registers: Registers::in_memory(), cell: Cell::new("cell") };
        let root = AssignmentRoot::new(PoolSigner::new(1, &[5; 32]).slot().key().clone());
        assert!(closed.genesis(&root).await.is_err());
        let observed = source(&closed, "pool").current().await.unwrap();
        assert!(observed.stream().is_none() && observed.position().is_none());

        let grants = GrantRoots::in_memory().await;
        let registers = GrantRootRegisters::new(grants.registers.objects());
        registers.install_epoch(&grants.cell, Uuid::from_u128(7)).await.unwrap();
        assert!(registers.install_epoch(&grants.cell, Uuid::from_u128(8)).await.is_err());
        assert!(grants.current().await.unwrap().is_none());
        let stream = RootStream::new(GrantRootRegisters::stream(&grants.cell).unwrap(), Uuid::from_u128(7).into_bytes()).unwrap();
        let empty = source(&grants, "pool").current().await.unwrap();
        assert_eq!(empty.position().unwrap().unwrap(), stream.position(0).unwrap());

        assert_eq!(grants.genesis(&root).await.unwrap(), Genesis::Registered);
        let held = registers.current(&grants.cell).await.unwrap().unwrap().value;
        assert_eq!((held.incarnation, held.roots.version()), (Uuid::from_u128(7), 1));
        assert_eq!(source(&grants, "pool").current().await.unwrap().position().unwrap().unwrap(), stream.position(1).unwrap());
        assert!(GrantRootRegisters::encode(Uuid::nil(), &held.roots).is_err());
        assert!(GrantRootRegisters::encode(Uuid::from_u128(7), &RootSet::genesis()).is_ok());
    }
}
