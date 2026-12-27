use std::{sync::{Arc, Mutex}, time::Duration};

use rtdb_crypto::{KeyDigest, signed::Signed};
use logkeeper_effects::{Monotonic, Tick, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_domain::admission::{AuthorityPosition};
use rtdb_domain::{
    names::{CellName, PoolName},
};
use tokio::sync::{Notify, watch};

use crate::{
    access::{Access, AccessVerb, Asked, LeafRights},
    authorization::{self, Authorized, DatabaseTarget, FootprintTarget, FreshUntil, MemberPageTarget},
    capability::{
        AccessTarget, Attestable, Attestation, Chain, Coverage, Leaf, PoolRoots, PoolSigner, PoolSignerSlot,
        RootRef, RootVersions,
    },
    rights::RightSet,
    root_watch::{self, Offered, Sampled},
};

pub mod follower;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trust_roots_w38_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trust_roots_w41_step;

/// How long one read of the root registers admits, counted from its start through a host suspend: a removed root admits no
/// longer than this after its removal (Lean `RTDB.Trust.RootStaleness.thirty_seconds`).
pub const ROOT_SET_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(5);

enum Observation {
    Unobserved,
    Fresh { set: Arc<PoolRoots>, started: HeldSince, signer: Option<Arc<PoolSigner>> },
    Stale { last: Option<Arc<PoolRoots>>, required: RootVersions },
}

impl Observation {
    fn last(&self) -> Option<&Arc<PoolRoots>> {
        match self {
            Self::Fresh { set, .. } => Some(set),
            Self::Stale { last, .. } => last.as_ref(),
            Self::Unobserved => None,
        }
    }

    fn versions(&self) -> RootVersions {
        self.last().map_or_else(RootVersions::default, |set| set.versions())
    }

    fn required(&self) -> RootVersions {
        match self {
            Self::Stale { required, .. } => *required,
            _ => self.versions(),
        }
    }
}

/// What the keepers of this process's logs have vouched for.
pub trait WitnessedFloor: Send + Sync {
    /// An instant that has passed for certain, or `None` before the first round of the process.
    fn passed(&self) -> Option<Timestamp>;
}

/// A process without a log. Only its own clocks judge a proof there.
struct Unwitnessed;

impl WitnessedFloor for Unwitnessed {
    fn passed(&self) -> Option<Timestamp> { None }
}

/// The time at which a process judges a capability: the latest of its wall clock, of what an earlier reading has got to, and
/// of the keepers' witnessed time. So a host whose clock was set back admits no chain that ended by the keepers' time.
pub struct CapabilityProofClock {
    monotonic: Arc<dyn Monotonic>,
    witnessed: Arc<dyn WitnessedFloor>,
    wall_sample: Mutex<Option<(HeldSince, WallTime)>>,
}

impl CapabilityProofClock {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::witnessed(monotonic, Arc::new(Unwitnessed))
    }

    /// The clock of a process that asks keepers for the time.
    pub fn witnessed(monotonic: Arc<dyn Monotonic>, witnessed: Arc<dyn WitnessedFloor>) -> Self {
        Self { monotonic, witnessed, wall_sample: Mutex::new(None) }
    }

    /// The sample changes in one step, so its lock goes on after a panic.
    /// Bounds proof use after a rollback and makes verification of the same proof preserve its original cutoff.
    fn proof_sample(&self, wall: WallTime) -> (Tick, WallTime) {
        let mut clock = self.wall_sample.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = HeldSince::now(&self.monotonic);
        let wall = self.witnessed.passed().map_or(wall, |passed| wall.max(WallTime::from_micros(passed.0)));
        let before = (*clock).map(|(sampled_at, sampled_wall)| Sampled {
            wall: sampled_wall.as_micros(),
            since: u64::try_from(sampled_at.elapsed(&self.monotonic).as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX),
        });
        let judged = root_watch::judged(wall.as_micros(), before);
        if judged.renews {
            *clock = Some((now, wall));
        }
        (now.tick(), WallTime::from_micros(judged.at))
    }
}

pub struct TrustRootFreshness {
    monotonic: Arc<dyn Monotonic>,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
    proof_clock: Arc<CapabilityProofClock>,
}

impl TrustRootFreshness {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_proof_clock(Arc::new(CapabilityProofClock::new(monotonic)))
    }

    pub fn with_proof_clock(proof_clock: Arc<CapabilityProofClock>) -> Self {
        let monotonic = Arc::clone(&proof_clock.monotonic);
        Self { monotonic, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new(), proof_clock }
    }

    pub fn versions(&self) -> RootVersions {
        self.observation.borrow().versions()
    }

    /// The registers hold `versions`: what is observed below them is stale until a read reaches them.
    pub fn roots_rotated(&self, versions: RootVersions) {
        self.observe_rotation(versions);
        self.refresh_requested.notify_one();
    }

    fn observe_rotation(&self, versions: RootVersions) {
        self.observation.send_if_modified(|observation| {
            let Some(required) = root_watch::told_of(observation.required(), versions) else {
                return false;
            };
            *observation = Observation::Stale { last: observation.last().cloned(), required };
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

    pub fn install(&self, roots: PoolRoots, started: HeldSince) {
        self.observation.send_if_modified(|observation| {
            let last = observation.last().map(|last| root_watch::Last {
                versions: last.versions(),
                same_place: last.cell() == roots.cell() && last.pool() == roots.pool()
                    && last.stream().is_none_or(|stream| roots.stream() == Some(stream)),
                same_content: roots == **last,
            });
            match root_watch::offered(observation.required(), roots.versions(), last) {
                Offered::Ignored => return false,
                Offered::Contradicts => {
                    *observation = Observation::Stale { last: observation.last().cloned(), required: roots.versions() };
                    return true;
                }
                Offered::Taken => {}
            }
            let signer = carried_signer(observation, &roots);
            *observation = Observation::Fresh { set: Arc::new(roots), started, signer };
            true
        });
    }

    /// This monitor once its fresh observation reaches `versions`, refreshing it when it does not yet.
    pub async fn for_version(self: &Arc<Self>, versions: RootVersions) -> Result<Arc<Self>> {
        if self.snapshot().is_ok_and(|(set, _)| set.versions().reach(versions)) {
            return Ok(Arc::clone(self));
        }
        self.refresh_requested.notify_one();
        let deadline = self.monotonic.now().saturating_add(READ_TIMEOUT);
        tokio::select! {
            biased;
            result = self.wait_for_version(versions) => result?,
            _ = self.monotonic.sleep_until(deadline) => return Err(unavailable()),
        }
        Ok(Arc::clone(self))
    }

    pub async fn wait_for_version(&self, versions: RootVersions) -> Result<()> {
        self.observation
            .subscribe()
            .wait_for(|observation| {
                matches!(observation, Observation::Fresh { set, started, .. }
                    if set.versions().reach(versions) && started.until(ROOT_SET_REFRESH, &self.monotonic).is_some())
            })
            .await
            .map(drop)
            .map_err(|_| invalid_grant())
    }

    pub fn install_signer(&self, opened: PoolSigner) -> Result<()> {
        let slot = opened.slot();
        let installed = self.observation.send_if_modified(|observation| {
            let Observation::Fresh { set, started, signer } = observation else {
                return false;
            };
            let fresh = started.until(ROOT_SET_REFRESH, &self.monotonic).is_some();
            if !root_watch::signer_install_allowed(true, fresh, set.pool_signer() == Some(&slot)) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { started, signer, .. } if started.until(ROOT_SET_REFRESH, &self.monotonic).is_some() => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<(Arc<PoolRoots>, Tick)> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, started, .. } => started.until(ROOT_SET_REFRESH, &self.monotonic)
                .map(|until| (Arc::clone(set), until)).ok_or_else(invalid_grant),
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
        let signer = match &*self.observation.borrow() {
            Observation::Fresh { set, started, signer: Some(signer) }
                if set.cell() == cell && set.pool() == pool && started.until(ROOT_SET_REFRESH, &self.monotonic).is_some() => Arc::clone(signer),
            _ => return Err(unavailable()),
        };
        signer.issue(cell, pool, database, birth_key, subject_key, Timestamp(now.as_micros()))
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: WallTime) -> Result<Signed<Attestation<S>>> {
        self.signer()
            .and_then(|signer| signer.attest(statement, Timestamp(now.as_micros())))
            .ok_or_else(unavailable)
    }

    /// The root set this pool's nodes admit under while the observation is fresh: the cell's grant root set and the
    /// pool's signer slot, public verification material any client may read. A stale or unobserved set is unavailable,
    /// never answered from a superseded observation.
    pub fn observed(&self) -> Result<Arc<PoolRoots>> {
        Ok(self.snapshot()?.0)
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
        let (admitted_at, upper) = self.proof_clock.proof_sample(now);
        let (roots, fresh_until) = self.snapshot()
            .map_err(|error| chain.root().refused(error, chain.root_version(), None))?;
        let (leaf, tenant_member_key) = chain.verify_member(&roots, proved_key, Timestamp(upper.as_micros()))?;
        let birth_gated = chain.birth_gated(&roots, &leaf);
        let remaining = root_watch::left(leaf.expires_at.0, upper.as_micros()).ok_or_else(invalid_grant)?;
        let proof_until = admitted_at.checked_add(Duration::from_micros(remaining)).ok_or_else(invalid_grant)?;
        let admitted = AdmittedCapability {
            roots: Arc::clone(self),
            pool: roots.pool().clone(),
            leaf,
            tenant_member_key,
            birth_gated,
            signed_chain: Arc::from(chain.encode_cbor()),
            chain_digest: chain.digest(),
            fresh_until: fresh_until.min(proof_until),
            proof_until,
        };
        admitted.check(now)?;
        Ok(admitted)
    }
}

/// A chain admitted at one pool. Its leaf names no pool: [`AdmittedCapability::pool`] is the pool that admitted it.
#[derive(Clone)]
pub struct AdmittedCapability {
    roots: Arc<TrustRootFreshness>,
    pool: PoolName,
    leaf: Leaf,
    tenant_member_key: Option<KeyDigest>,
    /// The leaf's rights beyond its root's ceiling, which apply only at a birth extending them to the member key.
    birth_gated: RightSet,
    signed_chain: Arc<[u8]>,
    chain_digest: [u8; 32],
    fresh_until: Tick,
    proof_until: Tick,
}

/// A checked root generation and its register positions from one capability observation.
#[derive(Debug)]
pub struct CapabilityRootObservation<'a> {
    capability: &'a AdmittedCapability,
    versions: RootVersions,
    position: Option<AuthorityPosition>,
    root_version: u64,
    fresh_until: FreshUntil,
}

impl CapabilityRootObservation<'_> {
    pub(crate) fn rights_on(&self, target: AccessTarget<'_>) -> RightSet {
        // A birth-gated right applies only at an exact birth's authorization, never to a target named here.
        self.capability.leaf_rights().on(match target {
            _ if !self.capability.leaf.coverage.admits(target) => Asked::Beyond,
            AccessTarget::Feed(_) | AccessTarget::FeedOf { .. } => Asked::Feed,
            AccessTarget::Pool | AccessTarget::Cell | AccessTarget::Database { .. } => Asked::Other,
        })
    }

    pub fn capability(&self) -> &AdmittedCapability { self.capability }

    pub fn versions(&self) -> RootVersions { self.versions }

    /// The observed cell root set's position in the active epoch's grant-root stream, absent outside an epoch.
    pub fn position(&self) -> Option<AuthorityPosition> { self.position }

    pub fn root_version(&self) -> u64 { self.root_version }

    pub fn fresh_until(&self) -> FreshUntil { self.fresh_until }
}

impl AdmittedCapability {
    pub(crate) fn root_source(&self) -> &Arc<TrustRootFreshness> {
        &self.roots
    }

    pub fn leaf(&self) -> &Leaf {
        &self.leaf
    }

    pub fn cell(&self) -> &CellName {
        &self.leaf.cell
    }

    /// The pool whose nodes admitted this capability.
    pub fn pool(&self) -> &PoolName {
        &self.pool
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

    /// The stable key named by the issuing operator root, qualified by this capability's cell.
    /// Pool-signed due tickets carry no tenant member.
    pub fn tenant_member_key(&self) -> Option<KeyDigest> {
        self.tenant_member_key
    }

    pub fn coverage(&self) -> &Coverage {
        &self.leaf.coverage
    }

    /// The leaf's rights on a database, narrowed by its access. A birth-gated right is absent: it applies only at a
    /// birth that extends it ([`Self::rights_at_birth`]).
    pub fn rights(&self) -> RightSet {
        self.rights_at_birth(&rtdb_domain::tenant::ExplicitCeilings::NONE)
    }

    /// Every right the leaf holds at some birth, birth-gated ones included: an actor check before the exact target's
    /// authorization ([`Self::rights_at_birth`]), never a grant.
    pub fn held_rights(&self) -> RightSet {
        self.leaf_rights().at_some_birth()
    }

    fn leaf_rights(&self) -> LeafRights {
        self.leaf.held(self.birth_gated)
    }

    /// The leaf's rights at a database birth with explicit `ceilings`, narrowed by its access: a birth-gated right
    /// applies only where the birth names this chain's stable assigned key for it.
    pub fn rights_at_birth(&self, ceilings: &rtdb_domain::tenant::ExplicitCeilings) -> RightSet {
        let extended = self.tenant_member_key.map_or(rtdb_domain::tenant::ExtendedRights::NONE,
            |key| ceilings.rights_of(self.cell(), key));
        self.leaf_rights().at_birth(extended.erase, extended.export)
    }

    pub fn label_coverage(&self) -> &crate::capability::LabelCoverage {
        match self.coverage() {
            Coverage::Database { labels, .. } => labels,
            Coverage::Cell | Coverage::KeyRanges { .. } => &crate::capability::LabelCoverage::All,
        }
    }

    pub fn reader_scope(&self) -> rtdb_domain::scope::ScopeFilter {
        self.label_coverage().reader_scope(self.rights())
    }

    /// The access field of an assigned chain's leaf; absent under every other root.
    pub fn access(&self) -> Option<Access> {
        self.leaf.access
    }

    /// Whether this capability may order the lifecycle `verb` at all. Only an assigned chain does, over the cell or over one
    /// database, and with another right than the retirement of pools. This does not say which database: the caller compares it
    /// with [`Self::covers_database`].
    pub fn admits_lifecycle(&self, verb: AccessVerb, now: WallTime) -> Result<bool> {
        self.check(now)?;
        Ok(self.orders_lifecycle(verb))
    }

    /// Whether the leaf orders the lifecycle `verb` over what it covers. This tells a caller what it holds. An order is judged by
    /// [`Self::admits_lifecycle`], which also asks whether the chain still stands.
    pub fn orders_lifecycle(&self, verb: AccessVerb) -> bool {
        self.leaf.access.is_some_and(|access| access.admits_lifecycle(self.leaf.coverage.reach(), self.leaf.rights, verb))
    }

    /// A floor request needs its own signed act over this database, in addition to
    /// unrestricted row authority. The ordinary writer binding still authenticates
    /// its pool, audience and exact birth key against the serving attachment.
    pub fn admits_floor_request(&self, database: [u8; 16], now: WallTime) -> Result<bool> {
        use crate::rights::Right;
        let rights = self.rights();
        Ok(trust_roots_w38_step::raises_floor(
            self.admits_lifecycle(AccessVerb::RaiseFloor, now)?,
            self.may_cover_database(database),
            self.reader_scope() == rtdb_domain::scope::ScopeFilter::Unrestricted,
            rights.contains(Right::Read),
            rights.contains(Right::Write),
        ))
    }

    /// Whether this capability holds the access of the lifecycle `verb`, over whatever it covers. This admits nothing alone.
    pub fn holds_lifecycle(&self, verb: AccessVerb) -> bool {
        self.leaf.access.is_some_and(|access| access.holds_lifecycle(self.leaf.rights, verb))
    }

    /// Whether the leaf covers the whole database `id` that was born with `birth_key`. The name of a database is never
    /// compared, since a later database can take it.
    pub fn covers_database(&self, id: [u8; 16], birth_key: &[u8]) -> bool {
        self.leaf.coverage.admits(AccessTarget::Database { id, birth_key, labels: &crate::capability::LabelCoverage::All })
    }

    /// The pools that this capability covers. The leaf is the narrowest link of its chain.
    pub fn pool_ceiling(&self) -> &crate::capability::PoolCeiling { &self.leaf.pool_ceiling }

    /// Whether the leaf can cover the database `id` under some birth key. An id is never used again, so this is all that can
    /// be compared once disposal has deleted the birth record.
    pub fn may_cover_database(&self, id: [u8; 16]) -> bool {
        let covered = match &self.leaf.coverage {
            Coverage::Database { id: covered, .. } => Some(covered),
            Coverage::Cell | Coverage::KeyRanges { .. } => None,
        };
        root_watch::may_cover_database(covered, &id)
    }

    /// Whether an order under this leaf may bind the new name `name`. Names belong to the whole cell, so a leaf over one
    /// database binds only names that begin with that database's id, and takes none that another tenant could want.
    pub fn binds_name(&self, name: &str) -> bool {
        let under = match &self.leaf.coverage {
            Coverage::Database { id, .. } => {
                Some(crate::access_step::is_name_under(uuid::Uuid::from_bytes(*id).simple().to_string().as_bytes(), name.as_bytes()))
            }
            Coverage::Cell | Coverage::KeyRanges { .. } => None,
        };
        trust_roots_w41_step::binds(matches!(self.leaf.coverage, Coverage::Cell), under)
    }

    pub fn chain_digest(&self) -> [u8; 32] {
        self.chain_digest
    }

    /// Carries the signed evidence to a placement owner that must verify it independently.
    pub fn signed_chain(&self) -> &[u8] { &self.signed_chain }

    /// The pool signer of the roots this capability was admitted under, while they are fresh and it is open here.
    pub fn pool_signer(&self) -> Option<Arc<PoolSigner>> {
        self.roots.signer()
    }

    /// The signer to state an answer with. `None` while the pool has no signer at all, so that nobody could check a statement.
    /// Unavailable, to retry, while the pool has one that is not open here.
    pub fn stating_signer(&self) -> Result<Option<Arc<PoolSigner>>> {
        let has_signer = self.roots.pool_signer_slot()?.is_some();
        trust_roots_w38_step::stating(has_signer, self.pool_signer()).ok_or_else(unavailable)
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

    /// Samples both roots registers and validates the leaf under that same sample.
    pub fn observed_roots(&self, now: WallTime) -> Result<CapabilityRootObservation<'_>> {
        let root = &self.leaf.root;
        let version = self.leaf.root_version;
        let judged = HeldSince::now(&self.roots.monotonic);
        let (sample, upper) = self.roots.proof_clock.proof_sample(now);
        let (observed, fresh_until) = self.roots.snapshot().map_err(|error| root.refused(error, version, None))?;
        let current = observed.root_version(root);
        let Some(root_version) = current.filter(|&root_version| {
            authorization::decision::root_live(root_version, version, upper.as_micros(), self.leaf.expires_at.0)
        }) else {
            return Err(root.refused(invalid_grant(), version, current));
        };
        let fresh_until = fresh_until.min(self.proof_until);
        if sample >= fresh_until {
            return Err(root.refused(invalid_grant(), version, current));
        }
        let position = observed.position().transpose().map_err(|error| root.refused(error, version, current))?;
        Ok(CapabilityRootObservation { capability: self, versions: observed.versions(), position, root_version, fresh_until: FreshUntil::new(judged, fresh_until) })
    }

    pub fn rights_on(&self, target: AccessTarget<'_>, now: WallTime) -> Result<RightSet> {
        Ok(self.observed_roots(now)?.rights_on(target))
    }

    /// Admits export of a complete source birth under the same signed assignment as the inherited-history effects.
    pub fn authorize_copy_export(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::ExplicitCeilings,
        actor: rtdb_domain::tenant::TenantSelector, now: WallTime,
    ) -> Result<Authorized<authorization::CopyExportTarget>> {
        use crate::{capability::LabelCoverage, rights::Right};

        let current = self.observed_roots(now)?;
        if !self.access().is_some_and(Access::admits_copy_export) || self.label_coverage() != &LabelCoverage::All {
            return Err(invalid_grant());
        }
        let needed = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
        authorization::authorize(current, pool, id, birth_key, ceilings, needed)?
            .bind_copy_actor(actor, self.tenant_member_key().ok_or_else(invalid_grant)?)
    }

    /// Admits the exact database birth, with its explicit `ceilings`, in its current logical pool under the verified
    /// chain.
    pub fn authorize_database(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::ExplicitCeilings,
        needed: RightSet, now: WallTime,
    ) -> Result<Authorized<DatabaseTarget>> {
        authorization::authorize(self.observed_roots(now)?, pool, id, birth_key, ceilings, needed)
    }

    /// Admits one whole footprint of the exact birth in its current logical pool.
    pub fn authorize_footprint(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], now: WallTime,
    ) -> Result<Authorized<FootprintTarget>> {
        authorization::authorize_footprint(self.observed_roots(now)?, pool, id, birth_key)
    }

    /// Rechecks the entire selection of a directory answer at one current root observation.
    pub fn authorize_directory_page(
        &self, cell: &str, page: authorization::DirectoryRead<'_>, now: WallTime,
    ) -> Result<Authorized<authorization::DirectoryPageTarget>> {
        authorization::authorize_directory_page(self.observed_roots(now)?, cell, page)
    }

    /// Admits one page of family `member`'s answer under this chain, observed current at `now`, once its caller has
    /// admitted the member under it.
    pub fn authorize_member_page(&self, member: [u8; 16], now: WallTime) -> Result<Authorized<MemberPageTarget>> {
        authorization::authorize_member_page(self.observed_roots(now)?, member, now)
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
    Anomaly::from_code(crate::errors::GRANT_ROOTS, "The cell's grant roots or the pool's signer are unavailable")
}

fn carried_signer(observation: &Observation, roots: &PoolRoots) -> Option<Arc<PoolSigner>> {
    match observation {
        Observation::Fresh { set, signer, .. } if set.pool_signer() == roots.pool_signer() => signer.clone(),
        _ => None,
    }
}

pub(crate) fn invalid_grant() -> Anomaly {
    Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The capability cannot be admitted under the observed roots")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rights::Right;
    use crate::capability::{LabelCoverage, RootCeiling, RootRule, RootSet, RootTransition, SignerActivation};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_domain::names::RootId;

    fn cell() -> CellName {
        CellName::try_from("cell".to_owned()).unwrap()
    }

    fn pool() -> PoolName {
        PoolName::try_from("pool".to_owned()).unwrap()
    }

    fn root_id() -> RootId {
        RootId::try_from("root".to_owned()).unwrap()
    }

    fn slot(version: u64, seed: u8) -> PoolSignerSlot {
        PoolSigner::new(version, &[seed; 32]).slot()
    }

    fn signed_by(signer: &PoolSigner) -> PoolRoots {
        PoolRoots::new(cell(), pool(), RootSet::genesis(), Some(signer.slot()))
    }

    fn with_operator(signer: &PoolSigner, key: &PoolSigner) -> PoolRoots {
        let roots = RootSet::genesis()
            .apply(RootTransition::Register {
                id: root_id(),
                ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        PoolRoots::new(cell(), pool(), roots, Some(signer.slot()))
    }

    fn cached(monotonic: Arc<dyn Monotonic>) -> (Arc<TrustRootFreshness>, AdmittedCapability) {
        let started = HeldSince::now(&monotonic);
        let signer = PoolSigner::new(1, &[1; 32]);
        let cached = Arc::new(TrustRootFreshness::new(monotonic));
        cached.install(signed_by(&signer), started);
        let chain = signer
            .issue(&cell(), &pool(), [1; 16], vec![0], [2; 32], Timestamp(1))
            .unwrap();
        let live = cached.admit(&chain, [2; 32], WallTime::from_micros(1)).unwrap();
        (cached, live)
    }

    #[test]
    fn a_verified_database_chain_still_requires_exact_pool_birth_and_all_rights_at_use() {
        let det = DeterministicEffects::new(Seed(31), FaultPlan::empty()).unwrap();
        let (_, capability) = cached(Arc::clone(det.effects().monotonic()));
        let now = WallTime::from_micros(1);
        let right = RightSet::only(Right::Read);
        assert!(capability.authorize_database("pool", [1; 16], &[0], &rtdb_domain::tenant::ExplicitCeilings::NONE, right, now).is_ok());
        for (pool, id, birth_key) in [("other", [1; 16], 0), ("pool", [1; 16], 1), ("pool", [2; 16], 0)] {
            assert!(capability.authorize_database(pool, id, &[birth_key], &rtdb_domain::tenant::ExplicitCeilings::NONE, right, now).is_err());
        }
        assert!(capability.authorize_database("pool", [1; 16], &[0], &rtdb_domain::tenant::ExplicitCeilings::NONE, right.with(Right::RetirePool), now).is_err());
        assert!(capability.authorize_database("pool", [1; 16], &[0], &rtdb_domain::tenant::ExplicitCeilings::NONE, right, capability.expires_at()).is_err());
    }

    #[test]
    fn a_wall_that_was_set_back_admits_nothing_past_the_witnessed_time() {
        struct Passed(std::sync::atomic::AtomicI64);
        impl WitnessedFloor for Passed {
            fn passed(&self) -> Option<Timestamp> { Some(Timestamp(self.0.load(std::sync::atomic::Ordering::SeqCst))) }
        }
        let det = DeterministicEffects::new(Seed(43), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let signer = PoolSigner::new(1, &[1; 32]);
        let chain = signer.issue(&cell(), &pool(), [1; 16], vec![0], [2; 32], Timestamp(1)).unwrap();
        let ended = chain.unverified_leaf().unwrap().expires_at;
        let passed = Arc::new(Passed(0.into()));
        let clock = Arc::new(CapabilityProofClock::witnessed(Arc::clone(&monotonic), Arc::clone(&passed) as Arc<dyn WitnessedFloor>));
        let roots = Arc::new(TrustRootFreshness::with_proof_clock(clock));
        roots.install(with_operator(&signer, &PoolSigner::new(9, &[9; 32])), HeldSince::now(&monotonic));
        let wall = WallTime::from_micros(1);
        assert!(roots.admit(&chain, [2; 32], wall).is_ok());
        passed.0.store(ended.0, std::sync::atomic::Ordering::SeqCst);
        assert!(roots.admit(&chain, [2; 32], wall).is_err());
        passed.0.store(0, std::sync::atomic::Ordering::SeqCst);
        assert!(roots.admit(&chain, [2; 32], wall).is_err(), "a time that has passed stays passed");
    }

    #[test]
    fn a_write_permit_keeps_the_raw_write_labels_when_protected_reads_are_absent() {
        use rtdb_domain::{admission::PermitOrigin, tenant::TenantSelector};
        use rtdb_domain::scope::{RowWrites, ScopeGrant, ScopeFilter};

        let det = DeterministicEffects::new(Seed(39), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let now = WallTime::from_micros(1);
        let operator = PoolSigner::new(9, &[9; 32]);
        let stream = crate::capability::RootStream::new([3; 32], [4; 16]).unwrap();
        roots.install(with_operator(&PoolSigner::new(1, &[1; 32]), &operator).in_stream(stream), HeldSince::now(&monotonic));
        let leaf = Leaf {
            cell: cell(), pool_ceiling: crate::capability::PoolCeiling::CellWide,
            root: RootRef::Operator(root_id()), root_version: 1, parent_digest: [0; 32], subject_key: [2; 32],
            coverage: Coverage::Database { id: [4; 16], birth_key: vec![8], labels: LabelCoverage::Only(ScopeGrant {
                read: [b"readable".to_vec()].into(), write: [b"writable".to_vec()].into(),
            }) },
            rights: RightSet::only(Right::Read).with(Right::Write), expires_at: Timestamp(10_000_000), access: None,
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &operator).unwrap()).unwrap();
        let capability = roots.admit(&chain, leaf.subject_key, now).unwrap();
        let actor = TenantSelector::Local { realm: cell(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        let read = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Read), now).unwrap();
        assert!(read.into_write_admission(actor.clone()).is_err());
        let write = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Write), now).unwrap();
        let foreign = TenantSelector::Local { realm: CellName::try_from("other".to_owned()).unwrap(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        assert!(write.into_write_admission(foreign).is_err());
        let write = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Write), now).unwrap();
        let unassigned = TenantSelector::CapabilityKey { cell: cell(), key_digest: [5; 32] };
        assert!(write.into_write_admission(unassigned).is_err(), "a key-only actor must be the chain's assigned stable key");
        let write = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Write), now).unwrap();
        let (scope, provenance) = write.into_write_admission(actor.clone()).unwrap();
        assert_eq!(provenance.position(), stream.position(1).unwrap());
        assert_eq!(provenance.origin(), &PermitOrigin::Capability { actor: actor.actor_key(&cell()).unwrap(), member: capability.chain_digest() });
        assert_eq!(scope.read_scope(), &ScopeFilter::PublicOnly);
        assert_eq!(scope.row_writes(), RowWrites::Given);
        assert!(scope.admits_write_label(b"writable"));
        assert!(!scope.admits_write_label(b"readable"));
        let write = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Write), now).unwrap();
        assert!(write.into_answer_release(&capability, monotonic.now(), now).is_err());
    }

    #[test]
    fn only_a_current_whole_birth_footprint_permit_releases_a_footprint() {
        let det = DeterministicEffects::new(Seed(44), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let now = WallTime::from_micros(1);
        let operator = PoolSigner::new(9, &[9; 32]);
        let sampled = monotonic.now();
        roots.install(with_operator(&PoolSigner::new(1, &[1; 32]), &operator), HeldSince::now(&monotonic));
        let admit = |rights, labels| {
            let leaf = Leaf {
                cell: cell(), pool_ceiling: crate::capability::PoolCeiling::CellWide,
                root: RootRef::Operator(root_id()), root_version: 1, parent_digest: [0; 32], subject_key: [2; 32],
                coverage: Coverage::Database { id: [4; 16], birth_key: vec![8], labels },
                rights, expires_at: Timestamp(10_000_000), access: None,
            };
            let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &operator).unwrap()).unwrap();
            roots.admit(&chain, leaf.subject_key, now).unwrap()
        };
        let footprint = RightSet::only(Right::ReadFootprint);
        let capability = admit(footprint, LabelCoverage::All);
        for (pool, id, key) in [("other", [4; 16], 8), ("pool", [5; 16], 8), ("pool", [4; 16], 9)] {
            assert!(capability.authorize_footprint(pool, id, &[key], now).is_err());
        }
        let read = admit(RightSet::only(Right::Read), LabelCoverage::All);
        let partial = admit(footprint, LabelCoverage::Only(Default::default()));
        for denied in [read, partial] {
            assert!(denied.authorize_footprint("pool", [4; 16], &[8], now).is_err());
        }
        let permit = || capability.authorize_footprint("pool", [4; 16], &[8], now).unwrap();
        let release = permit().into_answer_release(sampled, now).unwrap();
        let [window, _] = release.windows() else { panic!("expected a footprint window and its root freshness") };
        assert_eq!(window.allowance, Duration::from_micros(9_999_999).min(capability.fresh_until().checked_duration_since(sampled).unwrap()));
        assert!(permit().into_answer_release(capability.fresh_until(), now).is_err());
        assert!(permit().into_answer_release(sampled, capability.expires_at()).is_err());
        roots.mark_stale();
        assert!(capability.authorize_footprint("pool", [4; 16], &[8], now).is_err());
    }

    #[test]
    fn an_answer_release_is_bounded_by_its_permit_freshness_and_chain_expiry() {
        let det = DeterministicEffects::new(Seed(43), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let now = WallTime::from_micros(1);
        let operator = PoolSigner::new(9, &[9; 32]);
        let stream = crate::capability::RootStream::new([3; 32], [4; 16]).unwrap();
        roots.install(with_operator(&PoolSigner::new(1, &[1; 32]), &operator).in_stream(stream), HeldSince::now(&monotonic));
        let leaf = Leaf {
            cell: cell(), pool_ceiling: crate::capability::PoolCeiling::CellWide,
            root: RootRef::Operator(root_id()), root_version: 1, parent_digest: [0; 32], subject_key: [2; 32],
            coverage: Coverage::Database { id: [4; 16], birth_key: vec![8], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read), expires_at: Timestamp(10_000_000), access: None,
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &operator).unwrap()).unwrap();
        let capability = roots.admit(&chain, leaf.subject_key, now).unwrap();
        let sampled = monotonic.now();

        let read = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Read), now).unwrap();
        let fresh_until = read.fresh_until().tick();
        let release = read.into_answer_release(&capability, sampled, now).unwrap();
        let [window, roots_window] = release.windows() else { panic!("a read permit releases under exactly its own window and its root freshness") };
        assert!(matches!(roots_window.clock, logkeeper_effects::SuspendSample::ThroughSuspend(_)));
        assert_eq!(roots_window.sampled.checked_add(roots_window.allowance), Some(fresh_until));
        assert_eq!((window.sampled, window.clock), (sampled, logkeeper_effects::SuspendSample::Wall(now)));
        assert!(window.allowance <= fresh_until.checked_duration_since(sampled).unwrap());
        assert!(window.allowance <= Duration::from_micros(9_999_999));

        use crate::authorization::DirectoryRead;
        let destination = pool();
        let route = || DirectoryRead::Route { pool: &destination, id: [4; 16], birth_key: &[8] };
        let page = capability.authorize_directory_page("cell", route(), now).unwrap();
        let release = page.into_answer_release(sampled, now).unwrap();
        let [page_window, _] = release.windows() else { panic!("expected a directory window and its root freshness") };
        assert_eq!((page_window.sampled, page_window.clock, page_window.allowance),
            (window.sampled, window.clock, window.allowance));
        assert!(capability.authorize_directory_page("other", route(), now).is_err());
        assert!(capability.authorize_directory_page("cell", DirectoryRead::Journal, now).is_err());
        assert!(capability.authorize_directory_page("cell", DirectoryRead::Route {
            pool: &destination, id: [4; 16], birth_key: &[9],
        }, now).is_err());
        assert!(capability.authorize_directory_page("cell", DirectoryRead::Deadlines { pool: "pool", births: &[] }, now).is_err());

        let page = capability.authorize_member_page([4; 16], now).unwrap();
        assert_eq!(page.member(), [4; 16]);
        let release = page.into_answer_release(sampled, now).unwrap();
        let [window, _] = release.windows() else { panic!("a member page releases under exactly its own window and its root freshness") };
        assert!(window.allowance <= Duration::from_micros(9_999_999));
        assert!(capability.authorize_member_page([0; 16], now).is_err());
        let expired = capability.expires_at();
        assert!(capability.authorize_directory_page("cell", route(), expired).is_err());
        assert!(capability.authorize_member_page([4; 16], expired).is_err());
    }

    #[test]
    fn a_write_permit_outside_the_active_authority_epoch_records_no_provenance() {
        let det = DeterministicEffects::new(Seed(41), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let now = WallTime::from_micros(1);
        let operator = PoolSigner::new(9, &[9; 32]);
        roots.install(with_operator(&PoolSigner::new(1, &[1; 32]), &operator), HeldSince::now(&monotonic));
        let leaf = Leaf {
            cell: cell(), pool_ceiling: crate::capability::PoolCeiling::CellWide,
            root: RootRef::Operator(root_id()), root_version: 1, parent_digest: [0; 32], subject_key: [2; 32],
            coverage: Coverage::Database { id: [4; 16], birth_key: vec![8], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Write), expires_at: Timestamp(10_000_000), access: None,
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &operator).unwrap()).unwrap();
        let capability = roots.admit(&chain, leaf.subject_key, now).unwrap();
        let write = capability.authorize_database("pool", [4; 16], &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Write), now).unwrap();
        let actor = rtdb_domain::tenant::TenantSelector::Local { realm: cell(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        assert!(write.into_write_admission(actor).is_err());
    }

    #[test]
    fn a_bound_database_decision_advances_only_for_the_original_live_use() {
        let det = DeterministicEffects::new(Seed(36), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (roots, capability) = cached(Arc::clone(&monotonic));
        let now = WallTime::from_micros(1);
        let right = RightSet::only(Right::Read);
        let permit = capability.authorize_database("pool", [1; 16], &[0], &rtdb_domain::tenant::ExplicitCeilings::NONE, right, now).unwrap();
        let renewed = permit.advance(&capability, "pool", [1; 16], &[0], now).unwrap();
        assert_eq!(renewed.reader_scope(), permit.reader_scope());
        assert_eq!(renewed.fresh_until().tick(), permit.fresh_until().tick());
        assert!(permit.advance(&capability, "pool", [1; 16], &[1], now).is_err());

        let issuer = PoolSigner::new(1, &[1; 32]);
        let foreign = issuer.issue(&cell(), &pool(), [1; 16], vec![0], [3; 32], Timestamp(1)).unwrap();
        let foreign = roots.admit(&foreign, [3; 32], now).unwrap();
        assert!(permit.advance(&foreign, "pool", [1; 16], &[0], now).is_err());
        let (_, other_source) = cached(Arc::clone(&monotonic));
        assert_eq!(other_source.chain_digest(), capability.chain_digest());
        assert!(permit.advance(&other_source, "pool", [1; 16], &[0], now).is_err());

        roots.observe_rotation(RootVersions { cell: 0, signer: 2 });
        assert!(permit.advance(&capability, "pool", [1; 16], &[0], now).is_err());
        roots.install(signed_by(&PoolSigner::new(2, &[2; 32])), HeldSince::now(&monotonic));
        assert!(permit.advance(&capability, "pool", [1; 16], &[0], now).is_err());

        let (_, expiring) = cached(Arc::clone(&monotonic));
        let permit = expiring.authorize_database("pool", [1; 16], &[0], &rtdb_domain::tenant::ExplicitCeilings::NONE, right, now).unwrap();
        assert!(permit.advance(&expiring, "pool", [1; 16], &[0], expiring.expires_at()).is_err());
    }

    #[test]
    fn capability_refusal_distinguishes_rotation_from_a_wrong_connection_key() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, live) = cached(Arc::clone(&monotonic));
        let signer = PoolSigner::new(1, &[1; 32]);
        let chain = signer.issue(&cell(), &pool(), [1; 16], vec![0], [2; 32], Timestamp(1)).unwrap();
        let now = WallTime::from_micros(1);
        let wrong_key = cached.admit(&chain, [3; 32], now).err().unwrap();
        let root = wrong_key.rejected_grant_root().unwrap();
        assert_eq!((root.id, root.pool, root.version, root.current_version), ("pool-signer", Some("pool"), 1, Some(1)));

        cached.observe_rotation(RootVersions { cell: 0, signer: 2 });
        assert_eq!(live.check(now).unwrap_err().rejected_grant_root().unwrap().current_version, None);
        cached.install(signed_by(&PoolSigner::new(2, &[2; 32])), HeldSince::now(&monotonic));
        let rejected = cached.admit(&chain, [2; 32], now).err().unwrap();
        assert_eq!(rejected.rejected_grant_root().unwrap().current_version, Some(2));
        assert_eq!(live.check(now).unwrap_err().rejected_grant_root().unwrap().current_version, Some(2));
    }

    #[test]
    fn observing_a_rotation_invalidates_already_admitted_grants_immediately() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, live) = cached(Arc::clone(&monotonic));
        assert!(live.check(WallTime::from_micros(1)).is_ok());
        cached.observe_rotation(RootVersions { cell: 1, signer: 1 });
        assert!(live.check(WallTime::from_micros(1)).is_err());
        cached.install(signed_by(&PoolSigner::new(1, &[1; 32])), HeldSince::now(&monotonic));
        assert!(live.check(WallTime::from_micros(1)).is_err(), "a read below the observed cell version is refused");
        cached.install(with_operator(&PoolSigner::new(1, &[1; 32]), &PoolSigner::new(9, &[9; 32])), HeldSince::now(&monotonic));
        assert!(live.check(WallTime::from_micros(1)).is_ok());
        assert_eq!(cached.versions(), RootVersions { cell: 1, signer: 1 });
    }

    #[test]
    fn a_capability_observation_keeps_the_root_and_log_versions_from_one_snapshot() {
        let det = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let signer = PoolSigner::new(1, &[1; 32]);
        let operator = PoolSigner::new(9, &[9; 32]);
        let first = with_operator(&signer, &operator);
        let second = first.roots().apply(RootTransition::Register {
            id: RootId::try_from("other".to_owned()).unwrap(),
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL },
            rule: RootRule::Single { key: signer.slot().key().clone() },
        }).unwrap();
        roots.install(first, HeldSince::now(&monotonic));

        let leaf = Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
            root: RootRef::Operator(root_id()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: [2; 32],
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(1_000),
            access: None,
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &operator).unwrap()).unwrap();
        let now = WallTime::from_micros(1);
        let admitted = roots.admit(&chain, leaf.subject_key, now).unwrap();
        let before = admitted.observed_roots(now).unwrap();
        assert_eq!(before.versions(), RootVersions { cell: 1, signer: 1 });
        assert_eq!(before.capability().chain_digest(), chain.digest());

        let second_read_started = HeldSince::now(&monotonic);
        roots.install(PoolRoots::new(cell(), pool(), second.clone(), Some(signer.slot())), second_read_started);
        let after = admitted.observed_roots(now).unwrap();
        assert_eq!(after.root_version(), 1);
        assert_eq!(after.versions(), RootVersions { cell: 2, signer: 1 });
        assert_eq!(after.fresh_until().tick(), before.fresh_until().tick());
        assert!(admitted.observed_roots(WallTime::from_micros(1_000)).is_err());

        roots.observe_rotation(RootVersions { cell: 3, signer: 1 });
        assert!(admitted.observed_roots(now).is_err());
        roots.install(PoolRoots::new(cell(), pool(), second.apply(RootTransition::Remove { id: root_id() }).unwrap(), Some(signer.slot())), HeldSince::now(&monotonic));
        assert!(admitted.observed_roots(now).is_err());
        assert_eq!(after.versions(), RootVersions { cell: 2, signer: 1 });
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
        });
    }

    /// A host suspended for longer than the refresh window wakes with ticks that hardly moved. A root may have been
    /// removed meanwhile, so nothing is admitted or signed until the next read, whose window starts at that read.
    #[test]
    fn a_suspend_ends_root_freshness_though_the_ticks_did_not_move() {
        use std::sync::atomic::{AtomicU64, Ordering};

        struct Suspended(Arc<dyn Monotonic>, AtomicU64);
        impl Monotonic for Suspended {
            fn now(&self) -> Tick { self.0.now() }
            fn sleep_until(&self, deadline: Tick) -> logkeeper_effects::Pause<'_> { self.0.sleep_until(deadline) }
            fn yield_now(&self) -> logkeeper_effects::Pause<'_> { self.0.yield_now() }
            fn cooperate(&self) -> logkeeper_effects::Pause<'_> { self.0.cooperate() }
            fn through_suspend(&self) -> Option<Duration> {
                self.0.through_suspend().map(|counted| counted + Duration::from_secs(self.1.load(Ordering::SeqCst)))
            }
        }

        let det = DeterministicEffects::new(Seed(45), FaultPlan::empty()).unwrap();
        let clock = Arc::new(Suspended(Arc::clone(det.effects().monotonic()), AtomicU64::new(0)));
        let monotonic: Arc<dyn Monotonic> = clock.clone();
        det.block_on(async move {
            let (roots, live) = cached(Arc::clone(&monotonic));
            let now = WallTime::from_micros(1);
            let permit = live.authorize_member_page([1; 16], now).unwrap();
            let before = live.observed_roots(now).unwrap().fresh_until().tick();
            clock.1.store(20, Ordering::SeqCst);
            // The permit was admitted before the suspend: its release counts it from there.
            let release = permit.into_answer_release(monotonic.now(), now).unwrap();
            let [_, roots_window] = release.windows() else { panic!("a release carries its root freshness") };
            let logkeeper_effects::SuspendSample::ThroughSuspend(judged) = roots_window.clock else {
                panic!("root freshness is counted through a suspend")
            };
            assert!(monotonic.through_suspend().unwrap() >= judged + Duration::from_secs(20));
            let after = live.observed_roots(now).unwrap().fresh_until().tick();
            assert!(after <= before.checked_sub(Duration::from_secs(20)).unwrap(), "the suspend is spent from the window");
            clock.1.store(30, Ordering::SeqCst);
            assert!(live.check(now).is_err() && roots.observed().is_err() && roots.signer().is_none());
            roots.install(signed_by(&PoolSigner::new(1, &[1; 32])), HeldSince::now(&monotonic));
            assert!(roots.observed().is_ok(), "the next read starts its own window");
        });
    }

    #[test]
    fn root_refresh_and_wall_rollback_cannot_extend_the_same_capability_proof() {
        let det = DeterministicEffects::new(Seed(41), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let (roots, initial) = cached(Arc::clone(&monotonic));
            let chain = Chain::decode_cbor(initial.signed_chain()).unwrap();
            let expiry = initial.expires_at().as_micros();
            let accepted = roots.admit(&chain, [2; 32], WallTime::from_micros(expiry - 2_000_000)).unwrap();
            let cutoff = accepted.fresh_until();
            monotonic.sleep(Duration::from_secs(1)).await;
            roots.install(signed_by(&PoolSigner::new(1, &[1; 32])), HeldSince::now(&monotonic));
            let rolled_back = WallTime::from_micros(1);
            let newer = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(&roots.proof_clock)));
            newer.install(signed_by(&PoolSigner::new(1, &[1; 32])), HeldSince::now(&monotonic));
            let reissued_handle = newer.admit(&chain, [2; 32], rolled_back).unwrap();
            assert_eq!(accepted.observed_roots(rolled_back).unwrap().fresh_until().tick(), cutoff);
            assert_eq!(reissued_handle.fresh_until(), cutoff);
            monotonic.sleep_until(cutoff).await;
            assert!(accepted.observed_roots(rolled_back).is_err());
            assert!(reissued_handle.observed_roots(rolled_back).is_err());
            assert!(newer.admit(&chain, [2; 32], rolled_back).is_err());
        });
    }

    #[test]
    fn a_monitor_holds_the_roots_of_one_pool_only() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, _) = cached(Arc::clone(&monotonic));
        let other = PoolRoots::new(cell(), PoolName::try_from("other".to_owned()).unwrap(), RootSet::genesis(), Some(slot(2, 2)));
        cached.install(other, HeldSince::now(&monotonic));
        assert_eq!(cached.pool_signer_slot().unwrap(), Some(slot(1, 1)));
    }

    #[test]
    fn a_newer_foreign_cell_cannot_replace_the_local_pool_observation() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let (cached, live) = cached(Arc::clone(&monotonic));
        let other_cell = CellName::try_from("elsewhere".to_owned()).unwrap();
        let other = PoolRoots::new(other_cell, pool(), RootSet::genesis(), Some(slot(2, 2)));
        cached.install(other, HeldSince::now(&monotonic));
        let current = cached.observed().unwrap();
        assert_eq!(current.cell(), &cell());
        assert_eq!(current.pool_signer(), Some(&slot(1, 1)));
        assert!(live.check(WallTime::from_micros(1)).is_ok());
    }

    #[test]
    fn observing_a_pool_signer_rotation_invalidates_previously_admitted_chains() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let first = PoolSigner::new(1, &[1; 32]);
        let second = PoolSigner::new(2, &[2; 32]);
        roots.install(signed_by(&first), HeldSince::now(&monotonic));
        let (db, subject_key, now) = ([1; 16], [2; 32], WallTime::from_micros(1));
        let birth_key = vec![0];
        let target = AccessTarget::Database { id: db, birth_key: &birth_key, labels: &LabelCoverage::All };
        let chain = first.issue(&cell(), &pool(), db, birth_key.clone(), subject_key, Timestamp(now.as_micros())).unwrap();
        let admitted = roots.admit(&chain, subject_key, now).unwrap();
        assert_eq!(admitted.pool(), &pool());
        assert!(admitted.rights_on(target, now).unwrap().contains(Right::Read));
        roots.observe_rotation(RootVersions { cell: 0, signer: 2 });
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&chain, subject_key, now).is_err());
        let activated = SignerActivation::new(second.slot()).after(Some(&first.slot())).unwrap();
        roots.install(PoolRoots::new(cell(), pool(), RootSet::genesis(), Some(activated)), HeldSince::now(&monotonic));
        assert!(admitted.check(now).is_err());
        assert!(roots.admit(&chain, subject_key, now).is_err());
        let renewed = second.issue(&cell(), &pool(), db, birth_key, subject_key, Timestamp(now.as_micros())).unwrap();
        assert!(roots.admit(&renewed, subject_key, now).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn export_admission_needs_the_whole_exact_source_and_explicit_assignment() {
        use crate::access::ASSIGNMENT_ROOT;
        let monotonic = rtdb_effects::system::monotonic();
        let signer = PoolSigner::new(1, &[19; 32]);
        let root = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
        let rights: RightSet = [Right::Read, Right::ReadProtected, Right::Export].into_iter().collect();
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: root.clone(), ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights },
            rule: RootRule::Single { key: signer.slot().key().clone() },
        }).unwrap();
        let stream = crate::capability::RootStream::new([1; 32], [2; 16]).unwrap();
        let fresh = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        fresh.install(PoolRoots::new(cell(), pool(), roots.clone(), None).in_stream(stream), HeldSince::now(&monotonic));
        let substituted = crate::capability::RootStream::new([1; 32], [3; 16]).unwrap();
        fresh.install(PoolRoots::new(cell(), pool(), roots.clone(), None).in_stream(substituted), HeldSince::now(&monotonic));
        assert_eq!(fresh.observed().unwrap().stream(), Some(stream));
        let closed = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        closed.install(PoolRoots::new(cell(), pool(), roots, None), HeldSince::now(&monotonic));
        let now = WallTime::from_micros(1);
        let source = [7; 16];
        let access = Access::READ.union(Access::SHAPE).union(Access::RECOVER).union(Access::EXPORT);
        let chain_of = |labels, rights, access| {
            let leaf = Leaf {
                pool_ceiling: crate::capability::PoolCeiling::CellWide,
                cell: cell(), root: RootRef::Operator(root.clone()), root_version: 1,
                parent_digest: [0; 32], subject_key: [8; 32], rights, access: Some(access),
                coverage: Coverage::Database { id: source, birth_key: vec![9], labels }, expires_at: Timestamp(10),
            };
            Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &signer).unwrap()).unwrap()
        };
        let admit = |labels, rights, access| fresh.admit(&chain_of(labels, rights, access), [8; 32], now).unwrap();
        let whole = admit(LabelCoverage::All, rights, access);
        use rtdb_domain::tenant::TenantSelector;
        let actor = TenantSelector::Local { realm: cell(), subject: "preparer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        let permit = whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), now).unwrap();
        let provenance = permit.record_copy_export().unwrap();
        assert_eq!(provenance.position(), stream.position(1).unwrap());
        assert_eq!(provenance.origin(), &rtdb_domain::admission::PermitOrigin::Capability { actor: actor.actor_key(&cell()).unwrap(), member: whole.chain_digest() });
        let outside_epoch = closed.admit(&chain_of(LabelCoverage::All, rights, access), [8; 32], now).unwrap();
        assert!(outside_epoch.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), now).unwrap().record_copy_export().is_err());
        assert!(whole.authorize_copy_export("other", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), now).is_err());
        assert!(whole.authorize_copy_export("pool", source, &[8], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), now).is_err());
        let key = |key_digest| TenantSelector::CapabilityKey { cell: cell(), key_digest };
        let proved = key(whole.tenant_member_key().unwrap());
        let provenance = whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, proved.clone(), now).unwrap()
            .record_copy_export().unwrap();
        assert_eq!(provenance.origin(), &rtdb_domain::admission::PermitOrigin::Capability { actor: proved.actor_key(&cell()).unwrap(), member: whole.chain_digest() });
        assert!(whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, key([99; 32]), now).is_err());
        let wrong_realm = TenantSelector::Local { realm: CellName::try_from("other".to_owned()).unwrap(), subject: "preparer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        assert!(whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, wrong_realm, now).is_err());
        let no_export = RightSet::only(Right::Read).with(Right::ReadProtected);
        let no_protected = RightSet::only(Right::Read).with(Right::Export);
        let scoped = LabelCoverage::Only(rtdb_domain::scope::ScopeGrant { read: [b"one".to_vec()].into(), write: Default::default() });
        for refused in [
            admit(LabelCoverage::All, no_export, access),
            admit(LabelCoverage::All, no_protected, access),
            admit(scoped, rights, access),
            admit(LabelCoverage::All, rights, Access::READ.union(Access::SHAPE)),
        ] {
            assert!(refused.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), now).is_err());
        }
        assert!(whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor.clone(), WallTime::from_micros(10)).is_err());
        assert!(whole.authorize_copy_export("pool", source, &[9], &rtdb_domain::tenant::ExplicitCeilings::NONE, actor, now).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn erase_and_export_under_the_assignment_root_apply_only_where_the_birth_names_the_stable_key() {
        use crate::access::{ASSIGNMENT_ROOT, AssignmentRoot};
        use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors};

        let monotonic = rtdb_effects::system::monotonic();
        let signer = PoolSigner::new(1, &[21; 32]);
        let root = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: root.clone(), ceiling: AssignmentRoot::ceiling(), rule: RootRule::Single { key: signer.slot().key().clone() },
        }).unwrap();
        let fresh = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let stream = crate::capability::RootStream::new([1; 32], [2; 16]).unwrap();
        fresh.install(PoolRoots::new(cell(), pool(), roots, None).in_stream(stream), HeldSince::now(&monotonic));
        let now = WallTime::from_micros(1);
        let database = [7; 16];
        let rights = RightSet::DATABASE_ALL.with(Right::Erase).with(Right::Export);
        let access = Access::READ.union(Access::WRITE).union(Access::SHAPE).union(Access::RECOVER)
            .union(Access::ERASE).union(Access::EXPORT).union(Access::SUSPEND).union(Access::DROP);
        let leaf = Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(), root: RootRef::Operator(root.clone()), root_version: 1,
            parent_digest: [0; 32], subject_key: [8; 32], rights, access: Some(access),
            coverage: Coverage::Database { id: database, birth_key: vec![9], labels: LabelCoverage::All }, expires_at: Timestamp(10),
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &signer).unwrap()).unwrap();
        let admitted = fresh.admit(&chain, [8; 32], now).expect("the assignment root admits birth-gated rights in a chain");
        let member = admitted.tenant_member_key().unwrap();
        assert!(!admitted.rights().contains(Right::Erase) && !admitted.rights().contains(Right::Export),
            "no birth means no gated right");
        let erase = RightSet::only(Right::Erase);
        let none = ExplicitCeilings::NONE;
        assert!(admitted.authorize_database("pool", database, &[9], &none, erase, now).is_err());

        let key = |key_digest| TenantSelector::CapabilityKey { cell: cell(), key_digest };
        let audience = TenantSelectors::try_from([key(member), key([99; 32])].into_iter().collect::<std::collections::BTreeSet<_>>()).unwrap();
        let declare = |identity, erase, export| ExplicitCeilings::declared(
            vec![ExplicitCeiling { identity, rights: ExtendedRights { erase, export } }], &audience,
        ).unwrap();
        let export_only = declare(key(member), false, true);
        let copy = |id, ceilings| admitted.authorize_copy_export("pool", id, &[9], ceilings, key(member), now);
        for verb in [AccessVerb::Create, AccessVerb::Fork, AccessVerb::Drop, AccessVerb::Suspend] {
            assert!(admitted.admits_lifecycle(verb, now).unwrap(), "{verb:?} of the covered database");
        }
        for verb in [AccessVerb::ReadSuspension, AccessVerb::Resume, AccessVerb::Restore,
            AccessVerb::Split, AccessVerb::RaiseFloor] {
            assert!(!admitted.admits_lifecycle(verb, now).unwrap(), "{verb:?} needs its own bit");
        }
        assert!(admitted.covers_database(database, &[9]) && admitted.may_cover_database(database));
        assert!(!admitted.covers_database(database, &[8]), "another birth");
        assert!(!admitted.covers_database([6; 16], &[9]) && !admitted.may_cover_database([6; 16]), "another database");
        assert!(copy(database, &export_only).unwrap().record_copy_export().is_ok());
        assert_eq!(copy([6; 16], &export_only).err().unwrap().code, crate::errors::WORKLOAD_GRANT);
        assert!(copy(database, &none).is_err());
        use crate::capability::PoolCeiling;
        for pool_ceiling in [PoolCeiling::CellWide, PoolCeiling::only(pool())] {
            let broad = Leaf { pool_ceiling, coverage: Coverage::Cell, ..leaf.clone() };
            let chain = Chain::single_leaf(cell(), broad.root.clone(), 1, Signed::sign(&broad, &signer).unwrap()).unwrap();
            let admitted = fresh.admit(&chain, broad.subject_key, now).unwrap();
            admitted.authorize_copy_export("pool", database, &[9], &export_only, key(member), now).unwrap()
                .record_copy_export().unwrap();
        }
        let erase_only = declare(key(member), true, false);
        let permit = admitted.authorize_database("pool", database, &[9], &erase_only, erase, now).unwrap();
        assert!(permit.advance(&admitted, "pool", database, &[9], now).is_ok());
        assert!(admitted.authorize_database("pool", database, &[9], &erase_only, RightSet::only(Right::Export), now).is_err());
        assert!(admitted.authorize_database("pool", database, &[9], &declare(key([99; 32]), true, true), erase, now).is_err(),
            "another key's extension grants nothing");
        assert!(admitted.rights_on(AccessTarget::Database { id: database, birth_key: &[9], labels: &LabelCoverage::All }, now)
            .unwrap().iter().all(|right| !matches!(right, Right::Erase | Right::Export)));
        assert!(ExplicitCeilings::declared(vec![ExplicitCeiling { identity: key([5; 32]), rights: ExtendedRights { erase: true, export: false } }], &audience).is_err(),
            "an extension names an audience member");
        assert!(ExplicitCeilings::declared(vec![ExplicitCeiling { identity: key(member), rights: ExtendedRights::NONE }], &audience).is_err(),
            "an extension names at least one right");
        let local = TenantSelector::Local { realm: cell(), subject: "alice".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        assert!(ExplicitCeilings::try_from(vec![ExplicitCeiling { identity: local, rights: ExtendedRights { erase: true, export: false } }]).is_err(),
            "accounts take Erase and Export from their configured grants");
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
                ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(PoolRoots::new(cell(), pool(), set, None), HeldSince::now(&monotonic));
        let now = WallTime::from_micros(1);
        let admit = |coverage: Coverage, access: Access| {
            let leaf = Leaf {
                pool_ceiling: crate::capability::PoolCeiling::CellWide,
                cell: cell(),
                root: RootRef::Operator(assignment.clone()),
                root_version: 1,
                parent_digest: [0; 32],
                subject_key: [2; 32],
                coverage,
                rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter),
                expires_at: Timestamp(1_000),
                access: Some(access),
            };
            let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &key).unwrap()).unwrap();
            roots.admit(&chain, [2; 32], now).unwrap()
        };

        let shell = admit(Coverage::Cell, Access::RECOVER);
        assert!(shell.admits_lifecycle(AccessVerb::Create, now).unwrap());
        assert!(shell.admits_lifecycle(AccessVerb::Fork, now).unwrap());
        assert!(shell.rights().is_empty());

        let interval = Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![1], vec![5]).unwrap()] };
        let worker = admit(interval.clone(), Access::SHAPE);
        assert!(!worker.admits_lifecycle(AccessVerb::Fork, now).unwrap());
        let all = Access::from_bits(0x57ff).unwrap();
        let db = Coverage::Database { id: [1; 16], birth_key: vec![2], labels: LabelCoverage::All };
        let writing = Access::READ.union(Access::WRITE);
        assert!(!admit(db.clone(), writing).admits_floor_request([1; 16], now).unwrap());
        assert!(!admit(db.clone(), Access::RAISE_FLOOR).admits_floor_request([1; 16], now).unwrap());
        let keeper = admit(db, writing.union(Access::RAISE_FLOOR));
        assert!(keeper.admits_floor_request([1; 16], now).unwrap());
        assert!(!keeper.admits_floor_request([2; 16], now).unwrap());
        assert!(!keeper.covers_database([1; 16], &[3]));
        assert!(keeper.admits_floor_request([1; 16], WallTime::from_micros(1_000)).is_err());
        for verb in [
            AccessVerb::Suspend, AccessVerb::ReadSuspension, AccessVerb::Resume, AccessVerb::Restore, AccessVerb::Drop,
            AccessVerb::Split, AccessVerb::RaiseFloor,
        ] {
            assert!(!shell.admits_lifecycle(verb, now).unwrap(), "Recover admits no act: {verb:?}");
            for coverage in [Coverage::Cell, interval.clone()] {
                assert!(!admit(coverage, all).admits_lifecycle(verb, now).unwrap(), "{verb:?} needs a grant over one database");
            }
        }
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
    fn a_footprint_only_assigned_leaf_reads_every_databases_footprint_and_is_refused_every_other_verb() {
        use crate::access::{ASSIGNMENT_ROOT, Access, AccessVerb};
        use rtdb_crypto::signed::Signed;
        use rtdb_value::key_range::KeyRange;
        let det = DeterministicEffects::new(Seed(8), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let key = PoolSigner::new(1, &[9; 32]);
        let assignment = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
        let set = RootSet::genesis()
            .apply(RootTransition::Register {
                id: assignment.clone(),
                ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        let now = WallTime::from_micros(1);
        let leaf = Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
            root: RootRef::Operator(assignment),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: [4; 32],
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::ReadFootprint),
            expires_at: Timestamp(300),
            access: Some(Access::READ),
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &key).unwrap()).unwrap();
        for pool in ["pool", "other"] {
            let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
            roots.install(PoolRoots::new(cell(), PoolName::try_from(pool.to_owned()).unwrap(), set.clone(), None), HeldSince::now(&monotonic));
            let census = roots.admit(&chain, [4; 32], now).unwrap();

            for (id, birth_key) in [([1; 16], vec![4]), ([9; 16], vec![0xff, 1])] {
                let database = AccessTarget::Database { id, birth_key: &birth_key, labels: &LabelCoverage::All };
                assert_eq!(census.rights_on(database, now).unwrap(), RightSet::only(Right::ReadFootprint));
            }
            let ranges = [KeyRange::bounded(vec![1], vec![5]).unwrap()];
            assert!(census.rights_on(AccessTarget::Feed(&ranges), now).unwrap().is_empty());
            assert!(census.rights_on(AccessTarget::FeedOf { id: [1; 16], birth_key: &[4] }, now).unwrap().is_empty());
            for verb in [AccessVerb::Create, AccessVerb::Fork, AccessVerb::Restore, AccessVerb::Drop, AccessVerb::Split,
                AccessVerb::Suspend, AccessVerb::ReadSuspension, AccessVerb::Resume] {
                assert!(!census.admits_lifecycle(verb, now).unwrap(), "{verb:?}");
            }
            for right in [Right::Read, Right::Write, Right::ReadProtected, Right::HandoffWriter] {
                assert!(!census.rights().contains(right), "{right:?}");
            }
        }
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
                ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
                rule: RootRule::Single { key: key.slot().key().clone() },
            })
            .unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(PoolRoots::new(cell(), pool(), set, None), HeldSince::now(&monotonic));
        let now = WallTime::from_micros(1);
        let leaf = Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
            root: RootRef::Operator(assignment),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: [3; 32],
            coverage: Coverage::Database { id: [1; 16], birth_key: vec![4], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read).with(Right::Write),
            expires_at: Timestamp(300),
            access: Some(Access::READ.union(Access::WRITE)),
        };
        let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, Signed::sign(&leaf, &key).unwrap()).unwrap();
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
            let initial = signed_by(&first);
            let next = signed_by(&second);
            monitor.install(initial.clone(), HeldSince::now(&monotonic));
            assert!(monitor.install_signer(PoolSigner::new(1, &[9; 32])).is_err());
            assert_eq!(monitor.pool_signer_slot().unwrap(), Some(first.slot()));
            monitor.install_signer(first).unwrap();
            assert_eq!(monitor.signer().unwrap().version(), 1);
            monitor.observe_rotation(RootVersions { cell: 0, signer: 2 });
            assert!(monitor.signer().is_none());
            monitor.install(initial, HeldSince::now(&monotonic));
            assert!(monitor.pool_signer_slot().is_err());

            tokio::try_join!(
                monitor.wait_for_version(RootVersions { cell: 0, signer: 2 }),
                async {
                    monitor.install(next, HeldSince::now(&monotonic));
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
