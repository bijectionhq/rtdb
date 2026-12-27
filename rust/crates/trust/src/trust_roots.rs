use std::{sync::{Arc, Mutex}, time::Duration};

use rtdb_crypto::{KeyDigest, signed::Signed};
use logkeeper_effects::{Monotonic, Tick, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_domain::{
    names::{CellName, PoolName},
};
use tokio::sync::{Notify, watch};

use crate::{
    access::{Access, AccessVerb, Asked, LeafRights},
    authorization::{self, Authorized, DatabaseTarget, FootprintTarget, FreshUntil, MemberPageTarget},
    capability::{
        AccessTarget, Attestable, Attestation, DatabaseToken, Coverage, DatabaseClaims, PoolRoots, PoolSigner, PoolSignerSlot,
        RootRef, RootVersions,
    },
    rights::RightSet,
    root_watch::{self, Offered, Sampled},
};

pub mod signer_watch;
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
pub struct CredentialClock {
    monotonic: Arc<dyn Monotonic>,
    witnessed: Arc<dyn WitnessedFloor>,
    wall_sample: Mutex<Option<(HeldSince, WallTime)>>,
}

impl CredentialClock {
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
    proof_clock: Arc<CredentialClock>,
}

impl TrustRootFreshness {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_proof_clock(Arc::new(CredentialClock::new(monotonic)))
    }

    pub fn with_proof_clock(proof_clock: Arc<CredentialClock>) -> Self {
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

    pub fn issue_database_token(
        &self,
        cell: &CellName,
        pool: &PoolName,
        database: [u8; 16],
        birth_key: Vec<u8>,
        subject_key: KeyDigest,
        now: WallTime,
    ) -> Result<DatabaseToken> {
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
        chain: &DatabaseToken,
        proved_key: KeyDigest,
        now: WallTime,
    ) -> Result<DatabaseSession> {
        let (admitted_at, upper) = self.proof_clock.proof_sample(now);
        let (roots, fresh_until) = self.snapshot()
            .map_err(|error| chain.root().refused(error, chain.root_version(), None))?;
        let leaf = chain.verify(&roots, proved_key, Timestamp(upper.as_micros()))?;
        let tenant_member_key = matches!(leaf.root, RootRef::Operator(_)).then_some(leaf.subject_key);
        let birth_gated = RightSet::only(crate::rights::Right::Erase).with(crate::rights::Right::Export);
        let remaining = root_watch::left(leaf.expires_at.0, upper.as_micros()).ok_or_else(invalid_grant)?;
        let proof_until = admitted_at.checked_add(Duration::from_micros(remaining)).ok_or_else(invalid_grant)?;
        let admitted = DatabaseSession {
            roots: Arc::clone(self),
            pool: roots.pool().clone(),
            leaf,
            tenant_member_key,
            birth_gated,
            signed_token: Arc::from(chain.encode_cbor()),
            token_digest: chain.digest(),
            fresh_until: fresh_until.min(proof_until),
            proof_until,
        };
        admitted.check(now)?;
        Ok(admitted)
    }
}

/// A verified credential and its freshness bound. [`DatabaseSession::pool`] is the pool that admitted it.
#[derive(Clone)]
pub struct DatabaseSession {
    roots: Arc<TrustRootFreshness>,
    pool: PoolName,
    leaf: DatabaseClaims,
    tenant_member_key: Option<KeyDigest>,
    /// The leaf's rights beyond its root's ceiling, which apply only at a birth extending them to the member key.
    birth_gated: RightSet,
    signed_token: Arc<[u8]>,
    token_digest: [u8; 32],
    fresh_until: Tick,
    proof_until: Tick,
}

/// A checked root generation and its register positions from one capability observation.
#[derive(Debug)]
pub struct IssuerObservation<'a> {
    capability: &'a DatabaseSession,
    versions: RootVersions,
    root_version: u64,
    fresh_until: FreshUntil,
}

impl IssuerObservation<'_> {
    pub(crate) fn rights_on(&self, target: AccessTarget<'_>) -> RightSet {
        // A birth-gated right applies only at an exact birth's authorization, never to a target named here.
        self.capability.leaf_rights().on(match target {
            _ if !self.capability.leaf.coverage.admits(target) => Asked::Beyond,
            AccessTarget::Feed(_) | AccessTarget::FeedOf { .. } => Asked::Feed,
            AccessTarget::Pool | AccessTarget::Cell | AccessTarget::Database { .. } => Asked::Other,
        })
    }

    pub fn capability(&self) -> &DatabaseSession { self.capability }

    pub fn versions(&self) -> RootVersions { self.versions }


    pub fn root_version(&self) -> u64 { self.root_version }

    pub fn fresh_until(&self) -> FreshUntil { self.fresh_until }
}

impl DatabaseSession {
    pub(crate) fn root_source(&self) -> &Arc<TrustRootFreshness> {
        &self.roots
    }

    pub fn leaf(&self) -> &DatabaseClaims {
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

    pub fn token_digest(&self) -> [u8; 32] {
        self.token_digest
    }

    /// Carries the signed evidence to a placement owner that must verify it independently.
    pub fn signed_token(&self) -> &[u8] { &self.signed_token }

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
    pub fn observed_roots(&self, now: WallTime) -> Result<IssuerObservation<'_>> {
        let root = &self.leaf.root;
        let version = self.leaf.root_version;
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
        Ok(IssuerObservation { capability: self, versions: observed.versions(), root_version, fresh_until: FreshUntil::new(fresh_until) })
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

impl std::fmt::Debug for DatabaseSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseSession")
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

