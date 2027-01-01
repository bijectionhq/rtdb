use std::{sync::{Arc, Mutex}, time::Duration};

use rtdb_crypto::{KeyDigest, signed::Signed};
use bijection_effects::{Monotonic, Tick, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::sync::{Notify, watch};
use rtdb_trust::{
    session::{RoleLease, DatabaseSession},
    policy::{PolicyVersions, PoolPolicy, unavailable},
};
use rtdb_crypto::evidence::{Attestable, Attestation, PoolSigner, PoolSignerSlot};
use crate::token::{DatabaseToken, token_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cache_step;
use cache_step::Installation;

pub mod signer_watch;

pub const POLICY_REFRESH: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(5);

enum Observation {
    Unobserved,
    Fresh { set: Arc<PoolPolicy>, started: HeldSince, signer: Option<Arc<PoolSigner>> },
    Stale { last: Option<Arc<PoolPolicy>>, required: PolicyVersions },
}

impl Observation {
    fn last(&self) -> Option<&Arc<PoolPolicy>> {
        match self {
            Self::Fresh { set, .. } => Some(set),
            Self::Stale { last, .. } => last.as_ref(),
            Self::Unobserved => None,
        }
    }

    fn versions(&self) -> PolicyVersions {
        self.last().map_or_else(PolicyVersions::default, |set| set.versions())
    }

    fn required(&self) -> PolicyVersions {
        let stale = match self {
            Self::Stale { required, .. } => Some(*required),
            Self::Fresh { .. } | Self::Unobserved => None,
        };
        cache_step::required(self.versions(), stale)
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

/// The time at which a process judges a bearer. It takes the latest of its wall clock, of what an earlier reading has got to, and
/// of the keepers' witnessed time. So a host whose clock was set back refuses any token that expired by the keepers' time.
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
        let wall = cache_step::wall_floor(wall.as_micros(), self.witnessed.passed().map(|passed| passed.0));
        let prior = (*clock).map(|(sample, then)| {
            let elapsed = cache_step::elapsed_micros(sample.elapsed(&self.monotonic).as_nanos());
            cache_step::project(then.as_micros(), elapsed)
        });
        let (upper, replace) = cache_step::sample(wall, prior);
        if replace {
            *clock = Some((now, WallTime::from_micros(wall)));
        }
        (now.tick(), WallTime::from_micros(upper))
    }
}

pub struct PolicyCache {
    monotonic: Arc<dyn Monotonic>,
    observation: watch::Sender<Observation>,
    refresh_requested: Notify,
    proof_clock: Arc<CredentialClock>,
}

impl PolicyCache {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self::with_proof_clock(Arc::new(CredentialClock::new(monotonic)))
    }

    pub fn with_proof_clock(proof_clock: Arc<CredentialClock>) -> Self {
        let monotonic = Arc::clone(&proof_clock.monotonic);
        Self { monotonic, observation: watch::Sender::new(Observation::Unobserved), refresh_requested: Notify::new(), proof_clock }
    }

    pub fn versions(&self) -> PolicyVersions {
        self.observation.borrow().versions()
    }

    /// The registers hold `versions`: what is observed below them is stale until a read reaches them.
    pub fn roots_rotated(&self, versions: PolicyVersions) {
        self.observe_rotation(versions);
        self.refresh_requested.notify_one();
    }

    fn observe_rotation(&self, versions: PolicyVersions) {
        self.observation.send_if_modified(|observation| {
            let held = observation.required();
            if held.reach(versions) { return false; }
            let required = held.join(versions);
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

    pub fn install(&self, roots: PoolPolicy, started: HeldSince) {
        self.observation.send_if_modified(|observation| {
            let reached = roots.versions().reach(observation.required());
            let prior = observation.last().map(|last| {
                let authority = cache_step::same_authority(
                    last.cell() == roots.cell(), last.pool() == roots.pool(),
                    last.stream().map(|stream| roots.stream() == Some(stream)),
                    last.roots().issuer().map(|issuer| roots.roots().issuer() == Some(issuer)),
                );
                let versions = cache_step::consistent(
                    last.versions().cell != roots.versions().cell, last.roots() == roots.roots(),
                    last.versions().signer != roots.versions().signer, last.pool_signer() == roots.pool_signer(),
                );
                (authority, versions)
            });
            *observation = match cache_step::installation(reached, prior) {
                Installation::Ignore => return false,
                Installation::Stale => Observation::Stale { last: observation.last().cloned(), required: roots.versions() },
                Installation::Fresh => {
                    let signer = carried_signer(observation, &roots);
                    Observation::Fresh { set: Arc::new(roots), started, signer }
                }
            };
            true
        });
    }

    /// This monitor once its fresh observation reaches `versions`, refreshing it when it does not yet.
    pub async fn for_version(self: &Arc<Self>, versions: PolicyVersions) -> Result<Arc<Self>> {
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

    pub async fn wait_for_version(&self, versions: PolicyVersions) -> Result<()> {
        self.observation
            .subscribe()
            .wait_for(|observation| {
                matches!(observation, Observation::Fresh { set, started, .. }
                    if set.versions().reach(versions) && started.until(POLICY_REFRESH, &self.monotonic).is_some())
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
            let fresh = started.until(POLICY_REFRESH, &self.monotonic).is_some();
            if !cache_step::signer_allowed(fresh, set.pool_signer() == Some(&slot)) {
                return false;
            }
            *signer = Some(Arc::new(opened));
            true
        });
        if installed { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn signer(&self) -> Option<Arc<PoolSigner>> {
        match &*self.observation.borrow() {
            Observation::Fresh { started, signer, .. } if started.until(POLICY_REFRESH, &self.monotonic).is_some() => signer.clone(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Result<(Arc<PoolPolicy>, Tick)> {
        match &*self.observation.borrow() {
            Observation::Fresh { set, started, .. } => started.until(POLICY_REFRESH, &self.monotonic)
                .map(|until| (Arc::clone(set), until)).ok_or_else(invalid_grant),
            _ => Err(invalid_grant()),
        }
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: WallTime) -> Result<Signed<Attestation<S>>> {
        self.signer()
            .and_then(|signer| signer.attest(statement, Timestamp(now.as_micros())))
            .ok_or_else(unavailable)
    }

    /// The root set this pool's nodes admit under while the observation is fresh: the cell's grant root set and the
    /// pool's signer slot, public verification material any client may read. A stale or unobserved set is unavailable,
    /// never answered from a superseded observation.
    pub fn observed(&self) -> Result<Arc<PoolPolicy>> {
        Ok(self.snapshot()?.0)
    }

    pub fn pool_signer_slot(&self) -> Result<Option<PoolSignerSlot>> {
        Ok(self.snapshot()?.0.pool_signer().cloned())
    }

    pub fn admit(
        self: &Arc<Self>, token: &DatabaseToken, proved_key: KeyDigest, now: WallTime,
    ) -> Result<DatabaseSession> {
        let (start, upper) = self.proof_clock.proof_sample(now);
        let (policy, until) = self.snapshot()?;
        let role = token.verify(&policy, proved_key, Timestamp(upper.as_micros()))?;
        let remaining = cache_step::remaining(role.expires_at.0, upper.as_micros()).ok_or_else(invalid_grant)?;
        let deadline = start.checked_add(Duration::from_micros(remaining)).ok_or_else(invalid_grant)?;
        let session = DatabaseSession::authenticated(
            self.clone(), policy.pool().clone(), role, Arc::from(token.as_cbor()), until.min(deadline), deadline,
        );
        session.check(now)?;
        Ok(session)
    }
}

impl RoleLease for PolicyCache {
    fn observe(&self, now: WallTime, expires: WallTime, deadline: Tick) -> Result<(PolicyVersions, Tick)> {
        let (sample, upper) = self.proof_clock.proof_sample(now);
        let (policy, until) = self.snapshot()?;
        let fresh = until.min(deadline);
        let issuer = policy.roots().issuer().ok_or_else(invalid_grant)?;
        let separate = token_step::issuer_separate(policy.pool_signer().map(|slot| slot.key() == issuer));
        if !cache_step::lease_live(upper.as_micros(), expires.as_micros(), sample < fresh, separate) {
            return Err(invalid_grant());
        }
        Ok((policy.versions(), fresh))
    }

    fn signer(&self) -> Option<Arc<PoolSigner>> { self.signer() }

    fn signer_installed(&self) -> Result<bool> { Ok(self.pool_signer_slot()?.is_some()) }
}

fn carried_signer(observation: &Observation, roots: &PoolPolicy) -> Option<Arc<PoolSigner>> {
    let prior = match observation {
        Observation::Fresh { set, signer, .. } => signer.as_ref().map(|key| (set.pool_signer() == roots.pool_signer(), key)),
        Observation::Unobserved | Observation::Stale { .. } => None,
    };
    cache_step::carried(prior).cloned()
}

fn invalid_grant() -> Anomaly {
    Anomaly::from_code(rtdb_trust::errors::WORKLOAD_GRANT, "Database role unavailable or expired")
}

#[cfg(test)]
mod tests {
    use super::cache_step::*;

    #[tokio::test(start_paused = true)]
    async fn birth_extensions_need_the_signed_right_access_and_subject_under_a_fresh_lease() {
        use super::{Arc, DatabaseToken, HeldSince, PolicyCache, PoolPolicy, PoolSigner, Timestamp, WallTime};
        use crate::token::DatabaseClaims;
        use rtdb_domain::{
            names::{CellName, PoolName},
            tenant::{ExtendedRights, KeyGrant, KeyGrants, PrincipalIdentity},
        };
        use rtdb_trust::{
            access::{Access, AssignmentRoot}, acl::{Coverage, PoolCeiling}, policy::CellPolicySnapshot,
            rights::{Right, RightSet},
        };

        let clock = Arc::new(rtdb_effects::deterministic::SuspendClock::default());
        let cache = Arc::new(PolicyCache::new(clock.clone()));
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let signer = PoolSigner::new(1, &[1; 32]);
        let root = AssignmentRoot::new(signer.slot().key().clone());
        let policy = CellPolicySnapshot::genesis().with_issuer(&root).unwrap();
        cache.install(PoolPolicy::new(cell.clone(), pool.clone(), policy, None), HeldSince::now(clock.as_ref()));
        let now = WallTime::from_micros(10);
        let id = [0xab; 16];
        let subject = [3; 32];
        let admit = |rights, access| {
            let token = DatabaseToken::sign(&DatabaseClaims {
                cell: cell.clone(), issued_at: Timestamp(10), expires_at: Timestamp(1_000_010), subject_key: subject,
                pool_ceiling: PoolCeiling::only(pool.clone()), rights, access: Some(access),
                coverage: Coverage::Database { id, birth_key: vec![1] },
            }, &signer).unwrap();
            let role = cache.admit(&token, subject, now).unwrap();
            assert_eq!(role.signed_token(), token.as_cbor());
            role
        };
        let grants = |key_digest| KeyGrants::try_from(vec![KeyGrant {
            identity: PrincipalIdentity::CapabilityKey { cell: cell.clone(), key_digest },
            rights: ExtendedRights { erase: true, export: true },
        }]).unwrap();
        let ordinary = RightSet::only(Right::Read).with(Right::Write);
        let access = Access::READ.union(Access::WRITE).union(Access::RAISE_FLOOR).union(Access::ERASE);
        let plain = admit(ordinary, access);
        assert_eq!(plain.rights_at_birth(&grants(subject)), ordinary);
        let role = admit(ordinary.with(Right::Erase).with(Right::Export), access);
        assert_eq!(role.rights(), ordinary);
        assert_eq!(role.rights_at_birth(&grants([4; 32])), ordinary);
        assert_eq!(role.rights_at_birth(&grants(subject)), ordinary.with(Right::Erase));
        let owner = "ab".repeat(16);
        assert!(role.binds_name(&format!("{owner}.child")));
        assert!(!role.binds_name(&format!("{owner}.")));
        assert!(!role.binds_name(&format!("{}.child", owner.to_uppercase())));
        assert!(role.admits_floor_request(id, now).unwrap());
        assert!(!role.admits_floor_request([1; 16], now).unwrap());
        assert!(!admit(ordinary, Access::RAISE_FLOOR).admits_floor_request(id, now).unwrap());
        cache.mark_stale();
        assert!(role.admits_floor_request(id, now).is_err());
    }

    #[test]
    fn projection_rounds_up_saturates_and_keeps_the_anchor_on_ties() {
        assert_eq!(elapsed_micros(0), 0);
        assert_eq!(elapsed_micros(1_000), 1);
        assert_eq!(elapsed_micros(1_001), 2);
        assert_eq!(project(i64::MIN, u64::MAX as u128), i64::MAX);
        assert_eq!(project(-1, u128::MAX), i64::MAX);
        assert_eq!(sample(wall_floor(3, Some(10)), Some(10)), (10, false));
        assert_eq!(sample(wall_floor(3, Some(12)), Some(10)), (12, true));
        assert_eq!(sample(3, Some(10)), (10, false));
        assert_eq!(remaining(i64::MAX, i64::MIN), Some(u64::MAX));
        assert!(!lease_live(10, 10, true, true));
        assert!(!lease_live(9, 10, false, true));
    }

    #[test]
    fn requested_reads_skip_the_backstop_and_failed_reads_delay_from_now() {
        assert!(matches!(backstop(RefreshEvent::Requested, 15, 5), Backstop::Immediate));
        assert!(matches!(backstop(RefreshEvent::ReadTimeout, 15, 5), Backstop::FromNow(5)));
        assert!(matches!(backstop(RefreshEvent::SignerTimeout, 15, 5), Backstop::FromStart(15)));
    }
}
