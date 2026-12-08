use std::{sync::Arc, time::Duration};

use rtdb_crypto::{KeyDigest, signed::Signed};
use rtdb_effects::{Monotonic, Tick, WallTime};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    names::{CellName, PoolName},
    timestamp::Timestamp,
};
use tokio::sync::{Notify, watch};

use crate::{
    access::{Access, AccessVerb},
    capability::{
        AccessTarget, Attestable, Attestation, Chain, Coverage, Leaf, PoolSigner, PoolSignerSlot,
        RootRef, RootSet,
    },
    rights::{Right, RightSet},
};

pub mod follower;

pub const ROOT_SET_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(1);

enum Observation {
    Unobserved,
    Fresh { set: Arc<RootSet>, until: Tick, signer: Option<Arc<PoolSigner>> },
    Stale { last: Option<Arc<RootSet>>, required: u64 },
}

impl Observation {
    fn last(&self) -> Option<&Arc<RootSet>> {
        match self {
            Self::Fresh { set, .. } => Some(set),
            Self::Stale { last, .. } => last.as_ref(),
            Self::Unobserved => None,
        }
    }

    fn version(&self) -> u64 {
        self.last().map_or(0, |set| set.version())
    }

    fn required(&self) -> u64 {
        match self {
            Self::Stale { required, .. } => *required,
            _ => self.version(),
        }
    }
}

pub struct TrustRootFreshness {
    monotonic: Arc<dyn Monotonic>,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
}

impl TrustRootFreshness {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new() }
    }

    pub fn version(&self) -> u64 {
        self.observation.borrow().version()
    }

    pub fn roots_rotated(&self, version: u64) {
        self.observe_rotation(version);
        self.refresh_requested.notify_one();
    }

    fn observe_rotation(&self, version: u64) {
        self.observation.send_if_modified(|observation| {
            if version <= observation.required() {
                return false;
            }
            *observation = Observation::Stale { last: observation.last().cloned(), required: version };
            true
        });
    }

    pub fn mark_stale(&self) {
        self.observation.send_if_modified(|observation| {
            if matches!(observation, Observation::Stale { .. }) {
                return false;
            }
            *observation = Observation::Stale {
                last: observation.last().cloned(),
                required: observation.required(),
            };
            true
        });
    }

    pub fn install(&self, roots: RootSet, read_started: Tick) {
        let until = read_started.saturating_add(ROOT_SET_REFRESH);
        self.observation.send_if_modified(|observation| {
            if roots.version() < observation.required() {
                return false;
            }
            if observation.last().is_some_and(|last| roots.version() == last.version() && roots != **last) {
                *observation = Observation::Stale { last: observation.last().cloned(), required: roots.version() };
                return true;
            }
            let signer = match observation {
                Observation::Fresh { set, signer, .. } if set.pool_signer() == roots.pool_signer() => signer.clone(),
                _ => None,
            };
            *observation = Observation::Fresh { set: Arc::new(roots), until, signer };
            true
        });
    }

    pub async fn for_version(self: &Arc<Self>, version: u64) -> Result<Arc<Self>> {
        if self.snapshot().is_ok_and(|(set, _)| set.version() >= version) {
            return Ok(Arc::clone(self));
        }
        self.refresh_requested.notify_one();
        let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
        tokio::select! {
            biased;
            result = self.wait_for_version(version) => result?,
            _ = self.monotonic.sleep_until(deadline) => return Err(unavailable()),
        }
        Ok(Arc::clone(self))
    }

    pub async fn wait_for_version(&self, version: u64) -> Result<()> {
        self.observation
            .subscribe()
            .wait_for(|observation| {
                matches!(observation, Observation::Fresh { set, until, .. }
                    if set.version() >= version && self.monotonic.now() < *until)
            })
            .await
            .map(drop)
            .map_err(|_| invalid_grant())
    }

    pub fn install_signer(&self, opened: PoolSigner) -> Result<()> {
        let slot = opened.slot();
        let installed = self.observation.send_if_modified(|observation| {
            let Observation::Fresh { set, until, signer } = observation else {
                return false;
            };
            if self.monotonic.now() >= *until || set.pool_signer() != Some(&slot) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { until, signer, .. } if self.monotonic.now() < *until => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<(Arc<RootSet>, Tick)> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, until, .. } if self.monotonic.now() < *until => Ok((Arc::clone(set), *until)),
            _ => Err(invalid_grant()),
        }
    }

    pub fn issue_database_chain(
        &self,
        cell: &CellName,
        pool: &PoolName,
        database: [u8; 16],
        birth_key: Vec<u8>,
        subject_key: KeyDigest,
        now: WallTime,
    ) -> Result<Chain> {
        let signer = self.signer().ok_or_else(unavailable)?;
        signer.issue(cell, pool, database, birth_key, subject_key, Timestamp(now.as_micros()))
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: WallTime) -> Result<Signed<Attestation<S>>> {
        self.signer()
            .and_then(|signer| signer.attest(statement, Timestamp(now.as_micros())))
            .ok_or_else(unavailable)
    }

    pub fn pool_signer_slot(&self) -> Result<Option<PoolSignerSlot>> {
        Ok(self.snapshot()?.0.pool_signer().cloned())
    }

    pub fn admit(
        self: &Arc<Self>,
        chain: &Chain,
        proved_key: KeyDigest,
        now: WallTime,
    ) -> Result<AdmittedCapability> {
        let (roots, fresh_until) = self.snapshot()?;
        let leaf = chain.verify(&roots, proved_key, Timestamp(now.as_micros()))?;
        let admitted = AdmittedCapability {
            roots: Arc::clone(self),
            leaf,
            chain_digest: chain.digest(),
            fresh_until,
        };
        admitted.check(now)?;
        Ok(admitted)
    }
}

#[derive(Clone)]
pub struct AdmittedCapability {
    roots: Arc<TrustRootFreshness>,
    leaf: Leaf,
    chain_digest: [u8; 32],
    fresh_until: Tick,
}

impl AdmittedCapability {
    pub fn leaf(&self) -> &Leaf {
        &self.leaf
    }

    pub fn cell(&self) -> &CellName {
        &self.leaf.cell
    }

    pub fn pool(&self) -> &PoolName {
        &self.leaf.pool
    }

    pub fn root(&self) -> &RootRef {
        &self.leaf.root
    }

    pub fn root_version(&self) -> u64 {
        self.leaf.root_version
    }

    pub fn subject_key(&self) -> KeyDigest {
        self.leaf.subject_key
    }

    pub fn coverage(&self) -> &Coverage {
        &self.leaf.coverage
    }

    /// The leaf's rights on a database, narrowed by its access: an assigned chain's Read keeps the read rights and
    /// its Write the write rights; Shape and Recover keep none.
    pub fn rights(&self) -> RightSet {
        match self.leaf.access {
            None => self.leaf.rights,
            Some(access) => access.database_rights(self.leaf.rights),
        }
    }

    /// The access field of an assigned chain's leaf; absent under every other root.
    pub fn access(&self) -> Option<Access> {
        self.leaf.access
    }

    /// Whether this capability admits a lifecycle `verb` across its pool: only an assigned chain with pool coverage
    /// whose access admits it does.
    pub fn admits_lifecycle(&self, verb: AccessVerb, now: WallTime) -> Result<bool> {
        self.check(now)?;
        Ok(matches!(self.leaf.coverage, Coverage::Pool) && self.leaf.access.is_some_and(|access| access.admits(verb)))
    }

    pub fn chain_digest(&self) -> [u8; 32] {
        self.chain_digest
    }

    /// The pool signer of the roots this capability was admitted under, while they are fresh and it is open here.
    pub fn pool_signer(&self) -> Option<Arc<PoolSigner>> {
        self.roots.signer()
    }

    pub fn expires_at(&self) -> WallTime {
        WallTime::from_micros(self.leaf.expires_at.0)
    }

    pub fn fresh_until(&self) -> Tick {
        self.fresh_until
    }

    pub fn check(&self, now: WallTime) -> Result<()> {
        self.observed_roots(now).map(drop)
    }

    pub fn observed_roots(&self, now: WallTime) -> Result<Arc<RootSet>> {
        if now >= self.expires_at() {
            return Err(invalid_grant());
        }
        let (observed, _) = self.roots.snapshot()?;
        let matches = match &self.leaf.root {
            RootRef::PoolSigner => observed.pool_signer().is_some_and(|slot| slot.version() == self.leaf.root_version),
            RootRef::Operator(id) => observed.root(id).is_some_and(|root| root.version() == self.leaf.root_version),
        };
        if !matches {
            return Err(invalid_grant());
        }
        Ok(observed)
    }

    pub fn rights_on(&self, target: AccessTarget<'_>, now: WallTime) -> Result<RightSet> {
        self.check(now)?;
        if matches!(target, AccessTarget::PublicRoots) {
            return Ok(RightSet::only(Right::ReadPublicRoots));
        }
        if !self.leaf.coverage.admits(target) {
            return Ok(RightSet::NONE);
        }
        Ok(match (self.leaf.access, target) {
            (None, _) => self.leaf.rights,
            (Some(access), AccessTarget::Feed(_) | AccessTarget::FeedOf { .. }) => access.feed_rights(self.leaf.rights),
            (Some(access), _) => access.database_rights(self.leaf.rights),
        })
    }
}

impl std::fmt::Debug for AdmittedCapability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmittedCapability")
            .field("root", &self.leaf.root)
            .field("root_version", &self.leaf.root_version)
            .field("expires_at", &self.expires_at())
            .field("fresh_until", &self.fresh_until)
            .finish()
    }
}

pub fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/grant-roots", "Pool grant trust roots are unavailable")
}

fn invalid_grant() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.auth/workload-grant",
        "The capability cannot be admitted under the observed roots",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::{LabelCoverage, RootCeiling, RootRule, RootTransition, SignerActivation};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_value::names::RootId;

    fn cell() -> CellName {
        CellName::try_from("cell".to_owned()).unwrap()
    }

    fn pool() -> PoolName {
        PoolName::try_from("pool".to_owned()).unwrap()
    }

    fn root_id() -> RootId {
        RootId::try_from("root".to_owned()).unwrap()
    }

    fn set_with_operator(signer: &PoolSigner, version: u64) -> RootSet {
        let mut set = RootSet::genesis();
        for step in 1..=version {
            let s = PoolSigner::new(step, &[step as u8; 32]);
            let key = if step == version { signer.slot().key().clone() } else { s.slot().key().clone() };
            let ceiling = RootCeiling { coverage: Coverage::Pool, rights: RightSet::ALL };
            if step == 1 {
                set = set
                    .apply(RootTransition::Register {
                        id: root_id(),
                        ceiling,
                        rule: RootRule::Single { key },
                    })
                    .unwrap();
            } else {
                set = set.apply(RootTransition::Remove { id: root_id() }).unwrap();
                let next_key = signer.slot().key().clone();
                set = set
                    .apply(RootTransition::Register {
                        id: root_id(),
                        ceiling,
                        rule: RootRule::Single { key: next_key },
                    })
                    .unwrap();
                return set;
            }
        }
        set
    }

    fn cached(monotonic: Arc<dyn Monotonic>) -> (Arc<TrustRootFreshness>, AdmittedCapability) {
        let now = monotonic.now();
        let signer = PoolSigner::new(1, &[1; 32]);
        let set = RootSet::genesis()
            .apply(RootTransition::ActivateSigner(SignerActivation::new(signer.slot())))
            .unwrap();
        let cached = Arc::new(TrustRootFreshness::new(monotonic));
        cached.install(set, now);
        let chain = signer
            .issue(&cell(), &pool(), [1; 16], vec![0], [2; 32], Timestamp(1))
            .unwrap();
        let live = cached.admit(&chain, [2; 32], WallTime::from_micros(1)).unwrap();
        (cached, live)
    }

    #[test]
    fn observing_a_rotation_invalidates_already_admitted_grants_immediately() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, live) = cached(Arc::clone(&monotonic));
        assert!(live.check(WallTime::from_micros(1)).is_ok());
        cached.observe_rotation(2);
        assert!(live.check(WallTime::from_micros(1)).is_err());
        let next = set_with_operator(&PoolSigner::new(2, &[2; 32]), 2);
        cached.install(next, monotonic.now());
        assert!(live.check(WallTime::from_micros(1)).is_err());
        let old = RootSet::genesis()
            .apply(RootTransition::ActivateSigner(SignerActivation::new(PoolSigner::new(1, &[1; 32]).slot())))
            .unwrap();
        cached.install(old, monotonic.now());
        assert_eq!(cached.version(), 3);
    }

    #[test]
    fn missing_the_feed_never_extends_trust_past_the_backstop() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (cached, live) = cached(Arc::clone(&monotonic));
            monotonic.sleep(ROOT_SET_REFRESH - Duration::from_secs(1)).await;
            assert!(live.check(WallTime::from_micros(29_000_000)).is_ok());
            monotonic.sleep(Duration::from_secs(1)).await;
            assert!(live.check(WallTime::from_micros(30_000_000)).is_err());
            let next = set_with_operator(&PoolSigner::new(2, &[2; 32]), 2);
            cached.install(next, monotonic.now());
            assert!(live.check(WallTime::from_micros(30_000_000)).is_err());
        });
    }

    #[test]
    fn observing_a_pool_signer_rotation_invalidates_previously_admitted_chains() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        let installed = RootSet::genesis()
            .apply(RootTransition::ActivateSigner(SignerActivation::new(first.slot())))
            .unwrap();
        roots.install(installed.clone(), monotonic.now());
        let (db, subject_key, now) = ([1; 16], [2; 32], WallTime::from_micros(1));
        let birth_key = vec![0];
        let target = AccessTarget::Database { id: db, birth_key: &birth_key, labels: &LabelCoverage::All };
        let chain = first.issue(&cell(), &pool(), db, birth_key.clone(), subject_key, Timestamp(now.as_micros())).unwrap();
        let admitted = roots.admit(&chain, subject_key, now).unwrap();
        assert!(admitted.rights_on(target, now).unwrap().contains(Right::Read));
        assert!(admitted.rights_on(AccessTarget::PublicRoots, now).unwrap().contains(Right::ReadPublicRoots));
        roots.observe_rotation(2);
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&chain, subject_key, now).is_err());
        let rotated = installed
            .apply(RootTransition::ActivateSigner(SignerActivation::new(second.slot())))
            .unwrap();
        roots.install(rotated, monotonic.now());
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&chain, subject_key, now).is_err());
        let renewed = second.issue(&cell(), &pool(), db, birth_key, subject_key, Timestamp(now.as_micros())).unwrap();
        assert!(roots.admit(&renewed, subject_key, now).is_ok());
    }

    #[test]
    fn an_assigned_leaf_admits_only_the_verbs_and_rights_its_access_does() {
        use crate::access::{ASSIGNMENT_ROOT, Access, AccessVerb};
        use rtdb_crypto::signed::Signed;
        use rtdb_value::key_range::KeyRange;
        let det = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let key = PoolSigner::new(1, &[7; 32]);
        let assignment = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
        let set = RootSet::genesis()
            .apply(RootTransition::Register {
                id: assignment.clone(),
                ceiling: RootCeiling { coverage: Coverage::Pool, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(set, monotonic.now());
        let now = WallTime::from_micros(1);
        let admit = |coverage: Coverage, access: Access| {
            let leaf = Leaf {
                cell: cell(),
                pool: pool(),
                root: RootRef::Operator(assignment.clone()),
                root_version: 1,
                parent_digest: [0; 32],
                subject_key: [2; 32],
                coverage,
                rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter),
                expires_at: Timestamp(1_000),
                access: Some(access),
            };
            let chain = Chain::single_leaf(cell(), pool(), leaf.root.clone(), 1, Signed::sign(&leaf, &key).unwrap()).unwrap();
            roots.admit(&chain, [2; 32], now).unwrap()
        };

        let shell = admit(Coverage::Pool, Access::RECOVER);
        assert!(shell.admits_lifecycle(AccessVerb::Create, now).unwrap());
        assert!(shell.admits_lifecycle(AccessVerb::Restore, now).unwrap());
        assert!(shell.admits_lifecycle(AccessVerb::Drop, now).unwrap());
        assert!(!shell.admits_lifecycle(AccessVerb::Split, now).unwrap());
        assert!(shell.rights().is_empty());

        let interval = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![1], vec![5]).unwrap()] };
        let worker = admit(interval.clone(), Access::SHAPE);
        assert!(!worker.admits_lifecycle(AccessVerb::Fork, now).unwrap());
        let ranges = [KeyRange::bounded(vec![2], vec![3]).unwrap()];
        assert!(worker.rights_on(AccessTarget::Feed(&ranges), now).unwrap().contains(Right::Read));
        assert!(worker.rights_on(AccessTarget::FeedOf { id: [1; 16], birth_key: &[2] }, now).unwrap().contains(Right::Read));
        let database = AccessTarget::Database { id: [1; 16], birth_key: &[2], labels: &LabelCoverage::All };
        assert!(worker.rights_on(database, now).unwrap().is_empty());

        let reader = admit(interval, Access::READ);
        assert!(reader.rights_on(database, now).unwrap().contains(Right::Read));
        assert!(!reader.rights().contains(Right::Write));
        let outside = AccessTarget::Database { id: [1; 16], birth_key: &[6], labels: &LabelCoverage::All };
        assert!(reader.rights_on(outside, now).unwrap().is_empty());
    }

    #[test]
    fn a_provisioning_leaf_reads_and_writes_only_its_database_at_its_expiry() {
        use crate::access::{ASSIGNMENT_ROOT, Access, AccessVerb};
        use rtdb_crypto::signed::Signed;
        let det = DeterministicEffects::new(Seed(6), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let key = PoolSigner::new(1, &[8; 32]);
        let assignment = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
        let set = RootSet::genesis()
            .apply(RootTransition::Register {
                id: assignment.clone(),
                ceiling: RootCeiling { coverage: Coverage::Pool, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(set, monotonic.now());
        let now = WallTime::from_micros(1);
        let leaf = Leaf {
            cell: cell(),
            pool: pool(),
            root: RootRef::Operator(assignment),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: [3; 32],
            coverage: Coverage::Database { id: [1; 16], birth_key: vec![4], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read).with(Right::Write),
            expires_at: Timestamp(300),
            access: Some(Access::READ.union(Access::WRITE)),
        };
        let chain = Chain::single_leaf(cell(), pool(), leaf.root.clone(), 1, Signed::sign(&leaf, &key).unwrap()).unwrap();
        let provisioner = roots.admit(&chain, [3; 32], now).unwrap();

        let database = AccessTarget::Database { id: [1; 16], birth_key: &[4], labels: &LabelCoverage::All };
        assert_eq!(provisioner.rights_on(database, now).unwrap(), RightSet::only(Right::Read).with(Right::Write));
        let another = AccessTarget::Database { id: [9; 16], birth_key: &[4], labels: &LabelCoverage::All };
        assert!(provisioner.rights_on(another, now).unwrap().is_empty());
        assert!(!provisioner.admits_lifecycle(AccessVerb::Create, now).unwrap());
        assert!(provisioner.check(WallTime::from_micros(300)).is_err(), "the leaf's expiry is exclusive");
    }

    #[test]
    fn rotation_withdraws_the_signer_and_wakes_waiters_only_for_fresh_roots() {
        let det = DeterministicEffects::new(Seed(4), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let monitor = TrustRootFreshness::new(Arc::clone(&monotonic));
            let first = PoolSigner::new(1, &[1; 32]);
            let second = PoolSigner::new(2, &[2; 32]);
            let initial = RootSet::genesis()
                .apply(RootTransition::ActivateSigner(SignerActivation::new(first.slot())))
                .unwrap();
            let next = initial
                .apply(RootTransition::ActivateSigner(SignerActivation::new(second.slot())))
                .unwrap();
            monitor.install(initial.clone(), monotonic.now());
            assert!(monitor.install_signer(PoolSigner::new(1, &[9; 32])).is_err());
            assert_eq!(monitor.pool_signer_slot().unwrap(), Some(first.slot()));
            monitor.install_signer(first).unwrap();
            assert_eq!(monitor.signer().unwrap().version(), 1);
            monitor.observe_rotation(2);
            assert!(monitor.signer().is_none());
            monitor.install(initial, monotonic.now());
            assert!(monitor.pool_signer_slot().is_err());

            tokio::try_join!(
                monitor.wait_for_version(2),
                async {
                    monitor.install(next, monotonic.now());
                    Ok(())
                },
            )
            .unwrap();
            assert!(monitor.install_signer(PoolSigner::new(1, &[1; 32])).is_err());
            monitor.install_signer(second).unwrap();
            assert_eq!(monitor.signer().unwrap().version(), 2);
        });
    }
}
