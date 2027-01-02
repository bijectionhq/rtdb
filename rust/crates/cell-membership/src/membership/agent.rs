//! One `MembershipAgent` Active Object per process (node, worker, control)
//! (Pass C §1.7, §2, §3.3, T23, T24a, T25, T25a, T26, T41a, I05-13, I05-14, I05-36, I05-37).
//!
//! - Sole writer of its own advertisement, keyed by node id with a sealed [`MemberRole`] taken
//!   from the process certificate. The control process renews its entry in one conditional roster.
//! - Writes conditionally on its own last observed [`MemberTag`] (never `put_over`), so a rank-id
//!   change is an in-place rewrite.
//! - A foreign tag ends advertisement terminally in [`PresenceState::Displaced`] with an incident,
//!   stops admitting acts/wakes, leaves placement, parks every held database within a required
//!   non-zero bounded deadline, and [`MembershipAgent::run`] refuses `rtdb.multi/member-displaced`, so its process ends.
//! - Persistent renewal failure enters [`PresenceState::Lapsed`] with an incident; renewal
//!   continues and nothing drains.
//! - Control settles its record as ended when an operator states that the process ended. That record counts as foreign
//!   here, so a process that returns after it stops instead of renewing.
//! - Withdraws its own advertisement by observed `MemberTag` when stopping or draining.
//! - Reads NO pool format floor (T41a).

#[path = "agent_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod agent_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod agent_w50_step;
use agent_step as step;

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use bijection_effects::{Monotonic, WallClock};
use rtdb_identity_records::issuer_records::StorageBinding;
use rtdb_store::register::{NodeId, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use rtdb_cell_registers::records::{
    ControlRecords, DatabaseLoadCounts, MemberPlacementLoad, MemberRecord, MemberRole, MemberTag,
    ReadPlacementLoad, WriterAppendCapacity,
};

pub type ObserveReadPlacement = dyn Fn() -> ReadPlacementLoad + Send + Sync;
pub use super::renew_step::{RenewState, RenewWriteOutcome, owns_record, plan_renew, renew_step};
use super::renew_step::{EntryStep, MediaAnswer, entry_step};

/// How long a process asks for the media of its pool before it ends with an error.
const ENTRY_WITHIN: Duration = Duration::from_secs(5 * 60);

/// Hook called on [`PresenceState::Displaced`] to stop admitting, leave placement, and park every
/// held database within a required bounded deadline (T25a).
#[async_trait]
pub trait DisplacedDrain: Send + Sync {
    async fn stop_admitting_and_park_all(&self, deadline: Duration);
}

/// No-op drain hook for stateless worker/control processes holding no databases.
pub struct StatelessDrain;

#[async_trait]
impl DisplacedDrain for StatelessDrain {
    async fn stop_admitting_and_park_all(&self, _deadline: Duration) {}
}

/// Current advertisement state of this process's [`MembershipAgent`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresenceState {
    Starting,
    Active { tag: MemberTag, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<MemberTag> },
    Displaced,
}

impl From<PresenceState> for RenewState<MemberTag> {
    fn from(state: PresenceState) -> Self {
        match state {
            PresenceState::Starting => Self::Starting,
            PresenceState::Active { tag, expires_at_millis } => {
                Self::Active { tag, expires_at_millis }
            }
            PresenceState::Lapsed { since_millis, last_tag } => {
                Self::Lapsed { since_millis, last_tag }
            }
            PresenceState::Displaced => Self::Displaced,
        }
    }
}

impl From<RenewState<MemberTag>> for PresenceState {
    fn from(state: RenewState<MemberTag>) -> Self {
        match state {
            RenewState::Starting => Self::Starting,
            RenewState::Active { tag, expires_at_millis } => {
                Self::Active { tag, expires_at_millis }
            }
            RenewState::Lapsed { since_millis, last_tag } => {
                Self::Lapsed { since_millis, last_tag }
            }
            RenewState::Displaced => Self::Displaced,
        }
    }
}

/// Configuration for [`MembershipAgent`]; enforces non-zero TTL and displaced park deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MembershipConfig {
    pub ttl: Duration,
    pub displaced_park_deadline: Duration,
}

impl MembershipConfig {
    pub fn new(ttl: Duration, displaced_park_deadline: Duration) -> Result<Self> {
        if ttl.is_zero() || displaced_park_deadline.is_zero() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MEMBERSHIP_CONFIG, "Membership TTL and displaced park deadline must be non-zero"));
        }
        Ok(Self { ttl, displaced_park_deadline })
    }

    pub fn heartbeat_interval(self) -> Duration {
        let early = rtdb_buggify::buggify!("cell_membership.agent.early_heartbeat_renew", 120_000);
        let (seconds, nanos) = step::duration_parts(step::heartbeat_ns(self.ttl.as_nanos(), early));
        Duration::new(seconds, nanos)
    }
}

/// What the writers of this process measured of their appends.
pub trait WriterLoad: Send + Sync {
    /// `None` until enough appends were measured. The answer expires on the clock that `now_millis` was read from.
    fn capacity(&self, now_millis: i64) -> Option<WriterAppendCapacity>;
    fn demand(&self) -> DatabaseLoadCounts;
}

/// One membership Active Object per process (node, worker or control).
pub struct MembershipAgent {
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    pool: Pool,
    node: NodeId,
    instance: uuid::Uuid,
    zone: String,
    role: Mutex<MemberRole>,
    utilization: Mutex<f64>,
    writer_load: Option<Arc<dyn WriterLoad>>,
    read_placement: Option<Arc<ObserveReadPlacement>>,
    config: MembershipConfig,
    records: ControlRecords,
    drain: Arc<dyn DisplacedDrain>,
    /// The storage domain and media this process opened, which its pool must still be bound to once it is advertised.
    opened: Option<StorageBinding>,
    /// Whether [`Self::enter`] found the pool still bound to them.
    entered: AtomicBool,
    state: tokio::sync::watch::Sender<PresenceState>,
    /// One advertisement write at a time, so none sends a record built before a later one landed. `true` once this
    /// process withdrew its record: it never advertises again.
    withdrawn: tokio::sync::Mutex<bool>,
}

impl MembershipAgent {
    pub fn new(
        entropy: &dyn bijection_effects::Entropy,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        pool: Pool,
        node: NodeId,
        zone: String,
        role: MemberRole,
        certified: rtdb_identity_records::PoolRole,
        config: MembershipConfig,
        records: ControlRecords,
        drain: Arc<dyn DisplacedDrain>,
    ) -> Result<Self> {
        role.require_certified(certified)?;
        validate_role(&role, &pool)?;
        Ok(Self {
            monotonic,
            wall,
            pool,
            node,
            instance: uuid::Uuid::from_bytes(rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?),
            zone,
            role: Mutex::new(role),
            utilization: Mutex::new(0.0),
            writer_load: None,
            read_placement: None,
            config,
            records,
            drain,
            opened: None,
            entered: AtomicBool::new(false),
            state: tokio::sync::watch::Sender::new(PresenceState::Starting),
            withdrawn: tokio::sync::Mutex::new(false),
        })
    }

    /// Has [`Self::enter`] confirm, after the first advertisement, that the pool is still bound to what this process opened.
    pub fn with_opened(mut self, opened: StorageBinding) -> Self {
        self.opened = Some(opened);
        self
    }

    pub fn with_writer_load(mut self, load: Option<Arc<dyn WriterLoad>>) -> Self {
        self.writer_load = load;
        self
    }

    pub fn with_read_placement(mut self, read_placement: Option<Arc<ObserveReadPlacement>>) -> Self {
        self.read_placement = read_placement;
        self
    }

    pub fn instance(&self) -> uuid::Uuid { self.instance }

    pub fn state(&self) -> PresenceState { self.state.borrow().clone() }

    /// The published state, including the current value for a late subscriber.
    pub fn presence(&self) -> tokio::sync::watch::Receiver<PresenceState> { self.state.subscribe() }

    /// Updates the serving state for the next conditional rewrite.
    pub fn set_draining(&self, value: bool) {
        mark_draining(&mut self.role.lock(), value);
    }

    /// Sets the admission load the next conditional rewrite advertises.
    pub fn update_utilization(&self, utilization: f64) {
        *self.utilization.lock() = utilization;
    }

    fn sample_load(&self, now_millis: i64) -> (Option<WriterAppendCapacity>, MemberPlacementLoad) {
        let writer_append_capacity = self.writer_load.as_ref().and_then(|load| load.capacity(now_millis));
        let placement_load = MemberPlacementLoad {
            sampled_at_millis: now_millis,
            appends: self.writer_load.as_ref().map(|load| load.demand()),
            reads: self.read_placement.as_ref().map(|read| read()),
        };
        (writer_append_capacity, placement_load)
    }

    fn advertised_load(&self, role: &MemberRole, now: i64) -> (Option<WriterAppendCapacity>, Option<MemberPlacementLoad>) {
        if !agent_w50_step::reports_load(load_state(role)) { return (None, None); }
        let (capacity, load) = self.sample_load(now);
        (capacity, Some(load))
    }

    fn build_record(&self, now_millis: i64) -> MemberRecord {
        let mut role = self.role.lock().clone();
        // Until it entered its pool the process takes no work, so no peer may rank it for any.
        if agent_w50_step::pending_entry(self.opened.is_some(), self.entered.load(Ordering::Acquire)) { mark_draining(&mut role, true); }
        let (writer_append_capacity, placement_load) = self.advertised_load(&role, now_millis);
        MemberRecord {
            node: self.node.clone(),
            instance: self.instance,
            revision: option_env!("RTDB_REVISION").filter(|revision| !revision.is_empty()).map(str::to_owned),
            zone: self.zone.clone(),
            role,
            expires_at_millis: now_millis.saturating_add(self.config.ttl.as_millis() as i64),
            utilization: *self.utilization.lock(),
            writer_append_capacity,
            placement_load,
            evidence: None,
        }
    }

    /// Whether `record` is this process's own advertisement. Its own record that an operator settled as ended is not:
    /// this process holds no tag of it, and never writes over it again.
    fn owns(&self, record: &MemberRecord) -> bool {
        owns_record(record.node == self.node, record.instance == self.instance, record.evidence.is_some())
    }

    /// Executes one conditional advertisement step against this member’s current standing.
    ///
    /// - Writes conditional on our own last observed [`MemberTag`] (or `Absent` on first write / rejoin).
    /// - On `CasOutcome::Conflict`, reads the key to distinguish a PRESENT foreign writer from an
    ///   ABSENT deleted/expired record:
    ///   - PRESENT foreign record, or our own that an operator settled as ended -> terminal
    ///     [`PresenceState::Displaced`].
    ///   - ABSENT record -> re-registers via
    ///     an Absent-CAS rejoin without draining (or stays [`PresenceState::Lapsed`] with
    ///     `last_tag: None` if the rejoin cannot complete yet).
    /// - A transport error leaves renewal retrying and enters [`PresenceState::Lapsed`] once
    ///   `expires_at_millis` passes.
    pub async fn renew_once(&self) -> PresenceState { self.renew().await.0 }

    /// [`Self::renew_once`], with the error that kept the registers from answering.
    async fn renew(&self) -> (PresenceState, Option<Anomaly>) {
        if rtdb_buggify::buggify!("cell_membership.agent.yield_before_renew", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let withdrawn = self.withdrawn.lock().await;
        if *withdrawn { return (self.state(), None); }
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let current = RenewState::from(self.state());
        let Some((last_tag, prior_expiry)) = plan_renew(&current) else {
            return (PresenceState::Displaced, None);
        };
        let mut failed = None;

        let record = self.build_record(now);
        let reg = self.records.member_standing(&self.pool, &self.node);
        let outcome = match reg.cas(last_tag.as_ref(), &record, now).await {
            Ok(CasOutcome::Applied(tag)) => {
                RenewWriteOutcome::Applied { tag, expires_at_millis: record.expires_at_millis }
            }
            Ok(CasOutcome::Conflict) => match reg.read(self.wall.as_ref()).await {
                Ok(Some(existing)) if self.owns(&existing.value) => {
                    match reg.cas(Some(&existing.tag), &record, now).await {
                        Ok(CasOutcome::Applied(tag)) => RenewWriteOutcome::Applied {
                            tag,
                            expires_at_millis: record.expires_at_millis,
                        },
                        Ok(CasOutcome::Conflict) => match reg.read(self.wall.as_ref()).await {
                            Ok(Some(latest)) if self.owns(&latest.value) => {
                                RenewWriteOutcome::ConflictOwnPresent {
                                    tag: latest.tag,
                                    expires_at_millis: latest.value.expires_at_millis,
                                }
                            }
                            Ok(Some(foreign)) => {
                                tracing::error!(
                                    target: "rtdb::incident",
                                    pool = %self.pool,
                                    node = %self.node,
                                    ended = foreign.value.evidence.is_some(),
                                    "Member key conflicted with a present foreign record after adopting own tag; entering terminal Displaced state"
                                );
                                RenewWriteOutcome::ConflictForeignPresent
                            }
                            Ok(None) => RenewWriteOutcome::ConflictAbsent,
                            Err(_) => RenewWriteOutcome::ConflictOwnPresent {
                                tag: existing.tag,
                                expires_at_millis: existing.value.expires_at_millis,
                            },
                        },
                        Err(_) => RenewWriteOutcome::ConflictOwnPresent {
                            tag: existing.tag,
                            expires_at_millis: existing.value.expires_at_millis,
                        },
                    }
                }
                Ok(Some(foreign)) => {
                    tracing::error!(
                        target: "rtdb::incident",
                        pool = %self.pool,
                        node = %self.node,
                        ended = foreign.value.evidence.is_some(),
                        "Member key conflicted with a present foreign record; entering terminal Displaced state"
                    );
                    RenewWriteOutcome::ConflictForeignPresent
                }
                Ok(None) => {
                    tracing::warn!(
                        target: "rtdb::incident",
                        pool = %self.pool,
                        node = %self.node,
                        "No member standing remains; attempting Absent-CAS rejoin"
                    );
                    let rejoin_now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
                    let record = self.build_record(rejoin_now);
                    match reg.cas(None, &record, rejoin_now).await {
                        Ok(CasOutcome::Applied(tag)) => RenewWriteOutcome::Applied {
                            tag,
                            expires_at_millis: record.expires_at_millis,
                        },
                        Ok(CasOutcome::Conflict) => match reg.read(self.wall.as_ref()).await {
                            Ok(Some(existing)) if self.owns(&existing.value) => {
                                RenewWriteOutcome::ConflictOwnPresent {
                                    tag: existing.tag,
                                    expires_at_millis: existing.value.expires_at_millis,
                                }
                            }
                            Ok(Some(foreign)) => {
                                tracing::error!(
                                    target: "rtdb::incident",
                                    pool = %self.pool,
                                    node = %self.node,
                                    ended = foreign.value.evidence.is_some(),
                                    "Absent-CAS rejoin conflicted with a present foreign record; entering terminal Displaced state"
                                );
                                RenewWriteOutcome::ConflictForeignPresent
                            }
                            Ok(None) => RenewWriteOutcome::ConflictAbsent,
                            Err(_) => RenewWriteOutcome::ConflictAbsent,
                        },
                        Err(_) => RenewWriteOutcome::ConflictAbsent,
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        target: "rtdb::incident",
                        pool = %self.pool,
                        node = %self.node,
                        code = error.code.name,
                        "Failed to read member key after conflict"
                    );
                    failed = Some(error);
                    RenewWriteOutcome::TransportError
                }
            },
            Err(error) => {
                tracing::warn!(
                    target: "rtdb::incident",
                    pool = %self.pool,
                    node = %self.node,
                    code = error.code.name,
                    "Failed to renew member advertisement"
                );
                failed = Some(error);
                RenewWriteOutcome::TransportError
            }
        };
        let next = PresenceState::from(renew_step(&current, now, prior_expiry, outcome));
        self.state.send_replace(next.clone());
        (next, failed)
    }

    /// Removes this process's record for good. A heartbeat that runs later writes nothing.
    pub async fn withdraw(&self) {
        let mut withdrawn = self.withdrawn.lock().await;
        *withdrawn = true;
        let (active, last) = super::renew_step::withdraw_sources(RenewState::from(self.state()));
        let tag = step::withdraw_tag(active, last);
        // It has no advertisement any more, so it does not enter its pool on the one it had.
        self.state.send_replace(PresenceState::Starting);
        if let Some(tag) = tag {
            let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
            if let Err(error) = self.records.member_standing(&self.pool, &self.node).withdraw(&tag, now).await {
                tracing::warn!(pool = %self.pool, node = %self.node, code = error.code.name,
                    "Could not withdraw the member advertisement");
            }
        }
    }

    async fn withdraw_on_cancel(&self) {
        // Peers forget the record after its TTL; bounding withdrawal on stop guarantees
        // the process exits within host STOP_WITHIN even when registers drop replies.
        let budget = self.config.ttl.min(Duration::from_secs(2));
        let _ = rtdb_net::timeout(self.monotonic.as_ref(), budget, self.withdraw()).await;
    }

    /// Advertises this process and waits until its pool is confirmed to have the media it opened. Answers `false` when it
    /// was cancelled first, which withdraws the record.
    ///
    /// The process does no work before: over media that were moved away it would find nothing owed and record that. So a
    /// register that does not answer is asked again for [`ENTRY_WITHIN`]. After that, and at once where the pool has other
    /// media or the process may not ask, the record is withdrawn and the process ends, which its platform shows.
    pub async fn enter(&self, cancellation: &CancellationToken) -> Result<bool> {
        let Some(opened) = &self.opened else { return Ok(true) };
        let interval = self.config.heartbeat_interval();
        let began = self.monotonic.now();
        while !self.entered.load(Ordering::Acquire) {
            let (state, mut failed) = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    self.withdraw_on_cancel().await;
                    return Ok(false);
                }
                result = self.renew() => result,
            };
            let advertised_until = match state {
                PresenceState::Displaced => return Err(displaced()),
                PresenceState::Active { expires_at_millis, .. } => Some(expires_at_millis),
                PresenceState::Starting | PresenceState::Lapsed { .. } => None,
            };
            // An operator who moves the media takes the binding away before he lists the members. So this read comes after
            // the advertisement: he saw this process, or it sees what he did.
            if advertised_until.is_some() {
                failed = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        self.withdraw_on_cancel().await;
                        return Ok(false);
                    }
                    result = self.records.confirm_pool_domain(&self.pool, opened) => result.err(),
                };
            }
            let answer = match &failed {
                None if advertised_until.is_some() => MediaAnswer::Confirmed,
                Some(error) if matches!(error.category(), AnomalyCategory::Incorrect | AnomalyCategory::Forbidden) => MediaAnswer::Refused,
                _ => MediaAnswer::Unknown,
            };
            let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
            match entry_step(answer, advertised_until, now, self.monotonic.now().saturating_duration_since(began).as_millis() as u64, ENTRY_WITHIN.as_millis() as u64) {
                EntryStep::Enter => {
                    self.entered.store(true, Ordering::Release);
                    break;
                }
                EntryStep::End => {
                    let error = failed.unwrap_or_else(|| Anomaly::from_code(
                        rtdb_cell_registers::errors::POOL_DOMAIN_UNKNOWN,
                        "This process could not advertise itself for long enough to confirm the storage domain of its pool",
                    ));
                    tracing::error!(target: "rtdb::incident", pool = %self.pool, node = %self.node, code = error.code.name,
                        "The process could not enter its pool; it ends");
                    // Peers forget the record after its time to live, so a withdrawal that takes longer does nothing more.
                    let _ = rtdb_net::timeout(self.monotonic.as_ref(), self.config.ttl, self.withdraw()).await;
                    return Err(error);
                }
                EntryStep::Wait => tracing::warn!(pool = %self.pool, node = %self.node, code = failed.as_ref().map(|error| error.code.name),
                    "The pool's storage domain is not confirmed yet; the process waits"),
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    self.withdraw_on_cancel().await;
                    return Ok(false);
                }
                _ = self.monotonic.sleep(interval) => {}
            }
        }
        Ok(true)
    }

    /// Runs the per-process membership Active Object until it is cancelled, which withdraws the record. It [enters](Self::enter)
    /// first where the process did not.
    /// It refuses `rtdb.multi/member-displaced` once the record is another's or states that this process ended, after
    /// the drain hook ran. A displaced process ends: it may serve nothing more under a name it no longer holds.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) -> Result<()> {
        let interval = self.config.heartbeat_interval();
        if !self.enter(&cancellation).await? { return Ok(()); }
        loop {
            let state = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    self.withdraw_on_cancel().await;
                    return Ok(());
                }
                state = self.renew_once() => state,
            };
            if matches!(state, PresenceState::Displaced) {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Ok(()),
                    _ = rtdb_net::timeout(
                        self.monotonic.as_ref(),
                        self.config.displaced_park_deadline,
                        self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline),
                    ) => {}
                }
                return Err(displaced());
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    self.withdraw_on_cancel().await;
                    return Ok(());
                }
                _ = self.monotonic.sleep(interval) => {}
            }
        }
    }
}

fn validate_role(role: &MemberRole, pool: &Pool) -> Result<()> {
    let control = match role {
        MemberRole::Control { addr } => Some(addr),
        MemberRole::Node { .. } | MemberRole::Worker { .. } | MemberRole::Follower { .. }
        | MemberRole::AnalyticalReader { .. } => None,
    };
    match step::advertisement(control, pool.as_str() == rtdb_identity_records::CONTROL_POOL) {
        step::Admission::Refuse => return Err(Anomaly::from_code(
            rtdb_cell_registers::errors::CONTROL_POOL, "The membership role does not match the pool",
        )),
        step::Admission::Endpoint(addr) => rtdb_domain::member_endpoint::check_member_endpoint(addr)?,
        step::Admission::Data => role.require_data_advertisement()?,
    }
    Ok(())
}

fn load_state(role: &MemberRole) -> Option<bool> {
    match role {
        MemberRole::Node { draining, .. } => Some(*draining),
        MemberRole::Control { .. } | MemberRole::Worker { .. }
        | MemberRole::Follower { .. } | MemberRole::AnalyticalReader { .. } => None,
    }
}

fn mark_draining(role: &mut MemberRole, value: bool) {
    match role {
        MemberRole::Node { draining, .. }
        | MemberRole::Worker { draining, .. }
        | MemberRole::Follower { draining, .. }
        | MemberRole::AnalyticalReader { draining, .. } => {
            if let Some(next) = step::drain_update(*draining, value) { *draining = next; }
        }
        MemberRole::Control { .. } => {}
    }
}

fn displaced() -> Anomaly {
    Anomaly::from_code(
        rtdb_cell_registers::errors::MEMBER_DISPLACED,
        "This process's member record is another's, or states that this process ended",
    )
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::EndEvidence;

    use super::*;
    use crate::membership::{MemberStatus, PoolView};

    struct RecordingDrain(AtomicBool);
    #[async_trait]
    impl DisplacedDrain for RecordingDrain {
        async fn stop_admitting_and_park_all(&self, _deadline: Duration) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn a_process_enters_only_where_the_media_it_opened_are_its_pools() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (pool, node, opened) = (Pool::new("p1"), NodeId::new("n1"), StorageBinding::in_memory("d1"));
        let agent = || Arc::new(MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), pool.clone(), node.clone(), "z1".into(),
            MemberRole::Follower { addr: "[fd00::1]:1".into(), cache: None, schemas: Default::default(), draining: false },
            rtdb_identity_records::PoolRole::Follower, MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(),
            records.clone(), Arc::new(StatelessDrain),
        ).unwrap().with_opened(opened.clone()));
        for refused in [agent().enter(&CancellationToken::new()).await.unwrap_err(), agent().run(CancellationToken::new()).await.unwrap_err()] {
            assert_eq!(refused.code, rtdb_cell_registers::errors::POOL_DOMAIN);
            assert!(records.read_member(&pool, &node).await.unwrap().is_none(), "it withdrew its advertisement");
        }
        records.bind_pool_domain(&pool, &opened).await.unwrap();
        let agent = agent();
        assert!(agent.enter(&CancellationToken::new()).await.unwrap());
        let advertised = || async { records.read_member(&pool, &node).await.unwrap().unwrap().value };
        assert!(advertised().await.draining(), "an operator who moves the media sees it, and no peer sends it work");
        agent.renew_once().await;
        assert!(!advertised().await.draining());
    }

    #[tokio::test]
    async fn foreign_tag_triggers_terminal_displaced_and_bounded_park_drain() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [7; 32],
            addr: "[fd00::1]:1".into(),
            client: None,
            serves_cache: false,
            cache: None,
            schemas: Default::default(),
            draining: false,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role.clone(),
            rtdb_identity_records::PoolRole::Member,
            cfg,
            records.clone(),
            drain.clone(),
        ).unwrap());

        let mut presence = agent.presence();
        assert_eq!(*presence.borrow(), PresenceState::Starting);
        let active = agent.renew_once().await;
        assert!(matches!(active, PresenceState::Active { .. }));
        assert_eq!(*presence.borrow_and_update(), active);
        assert_eq!(*agent.presence().borrow(), active);

        // Another writer (different process instance) overwrites our key with a different tag (foreign displacement).
        let key = records.member_key(&pool, &node).unwrap();
        let current = records.members().read(&key).await.unwrap().unwrap();
        let mut hijacked = current.value.clone();
        hijacked.instance = uuid::Uuid::from_u128(99);
        hijacked.zone = "z-other".into();
        records.members().cas(rtdb_store::register::Expected::held(&current.tag), &hijacked).await.unwrap();

        // Next run step sees foreign tag, triggers bounded drain, and exits Displaced.
        let displaced = agent.run(CancellationToken::new()).await.unwrap_err();
        assert_eq!(displaced.code, rtdb_cell_registers::errors::MEMBER_DISPLACED);
        presence.changed().await.unwrap();
        assert_eq!(*presence.borrow(), PresenceState::Displaced);
        assert!(drain.0.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_process_settled_as_ended_stops_when_it_returns_and_cannot_undo_it() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (pool, node) = (Pool::new("p1"), NodeId::new("n1"));
        let role = MemberRole::Follower {
            addr: "[fd00::1]:1".into(), cache: None, schemas: Default::default(), draining: false,
        };
        let paused = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let start = |at_millis: i64, drain: Arc<dyn DisplacedDrain>| Arc::new(MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::monotonic(), rtdb_effects::manual::FixedWall::at_micros(at_millis * 1_000),
            pool.clone(), node.clone(), "z1".into(), role.clone(), rtdb_identity_records::PoolRole::Follower,
            MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(), records.clone(), drain,
        ).unwrap());
        let agent = start(1_000, paused.clone());
        assert!(matches!(agent.renew_once().await, PresenceState::Active { expires_at_millis: 16_000, .. }));

        let wall = rtdb_effects::manual::FixedWall::at_micros(16_000_000);
        let evidence = EndEvidence::stated("its host was terminated".into(), "operator.c.ops".into(), 16_000).unwrap();
        let settled = records.member_standing(&pool, &node)
            .settle_ended(agent.instance(), evidence, wall.as_ref()).await.unwrap();

        // Its clock still shows a current lease and it holds the tag of its last renewal.
        let displaced = Arc::clone(&agent).run(CancellationToken::new()).await.unwrap_err();
        assert_eq!(displaced.code, rtdb_cell_registers::errors::MEMBER_DISPLACED);
        assert!(paused.0.load(Ordering::SeqCst));
        agent.withdraw().await;
        // The name is not free for another process either, so nothing can withdraw the record later.
        assert_eq!(start(20_000, Arc::new(StatelessDrain)).renew_once().await, PresenceState::Displaced);
        assert_eq!(records.read_member(&pool, &node).await.unwrap().unwrap().value, settled);
    }

    #[tokio::test]
    async fn a_clean_stop_after_the_statement_leaves_it() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (pool, node) = (Pool::new("p1"), NodeId::new("n1"));
        let role = MemberRole::Follower {
            addr: "[fd00::1]:1".into(), cache: None, schemas: Default::default(), draining: false,
        };
        let agent = MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::monotonic(), rtdb_effects::manual::FixedWall::at_micros(1_000_000),
            pool.clone(), node.clone(), "z1".into(), role.clone(), rtdb_identity_records::PoolRole::Follower,
            MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(), records.clone(),
            Arc::new(StatelessDrain),
        ).unwrap();
        agent.renew_once().await;
        let evidence = EndEvidence::stated("its host was terminated".into(), "operator.c.ops".into(), 16_000).unwrap();
        records.member_standing(&pool, &node)
            .settle_ended(agent.instance(), evidence, rtdb_effects::manual::FixedWall::at_micros(16_000_000).as_ref())
            .await.unwrap();
        agent.withdraw().await;
        assert!(records.read_member(&pool, &node).await.unwrap().unwrap().value.evidence.is_some());
    }

    #[test]
    fn membership_instance_replays_from_the_injected_port_outside_the_executor() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let instances = |seed| {
            let runtime = DeterministicEffects::new(Seed(seed), FaultPlan::empty()).unwrap();
            let ports = runtime.effects();
            [(); 2].map(|_| MembershipAgent::new(
                ports.entropy().as_ref(), ports.monotonic().clone(), ports.wall().clone(),
                Pool::new(rtdb_identity_records::CONTROL_POOL), NodeId::new("n"), "zone-a".into(),
                MemberRole::Control { addr: "[::1]:9000".into() }, rtdb_identity_records::PoolRole::Control,
                MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(),
                ControlRecords::on(rtdb_store::register::RegisterStore::in_memory()), Arc::new(StatelessDrain),
            ).unwrap().instance())
        };
        let pair = instances(31);
        assert_ne!(pair[0], pair[1]);
        assert_eq!(pair, instances(31));
        assert_ne!(pair, instances(32));
    }

    #[test]
    fn an_advertisement_must_match_the_certificate_role() {
        let reader = MemberRole::AnalyticalReader {
            addr: "[fd00::4]:1".into(), cache: None, schemas: Default::default(), draining: false,
        };
        let follower = MemberRole::Follower { addr: "[fd00::5]:1".into(), cache: None, schemas: Default::default(), draining: false };
        let advertise = |role: &MemberRole, certified| MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            Pool::new("p1"),
            NodeId::new("n"),
            "z1".into(),
            role.clone(),
            certified,
            MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(),
            ControlRecords::on(rtdb_store::register::RegisterStore::in_memory()),
            Arc::new(StatelessDrain),
        );
        for (role, certified) in [
            (&reader, rtdb_identity_records::PoolRole::Member),
            (&follower, rtdb_identity_records::PoolRole::AnalyticalReader),
            (&follower, rtdb_identity_records::PoolRole::Member),
        ] {
            let refused = advertise(role, certified).err().expect("a mismatched certificate cannot advertise");
            assert_eq!(refused.code, rtdb_cell_registers::errors::MEMBER_CERTIFICATE_ROLE);
        }
        advertise(&reader, rtdb_identity_records::PoolRole::AnalyticalReader).unwrap();
        advertise(&follower, rtdb_identity_records::PoolRole::Follower).unwrap();
    }

    #[tokio::test]
    async fn the_advertisement_owner_withdraws_and_the_pool_view_answers_three_states() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let stale_node = NodeId::new("dead-node");
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let agent = MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            pool.clone(),
            NodeId::new("live-node"),
            "z1".into(),
            MemberRole::Worker {
                addr: "[fd00::2]:1".into(), serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
            rtdb_identity_records::PoolRole::Member,
            cfg,
            records.clone(),
            Arc::new(StatelessDrain),
        ).unwrap();
        agent.renew_once().await;
        let owner = NodeId::new("live-node");
        let advertised = records.read_member(&pool, &owner).await.unwrap().unwrap().value;
        assert_eq!(advertised.revision.as_deref(), option_env!("RTDB_REVISION").filter(|revision| !revision.is_empty()));
        agent.withdraw().await;
        assert!(records.read_member(&pool, &owner).await.unwrap().is_none());

        let live = MemberRecord {
            node: NodeId::new("n1"),
            instance: uuid::Uuid::from_u128(2),
            revision: None,
            zone: "z1".into(),
            role: MemberRole::Node {
                writer_key: [3; 32],
                addr: "[fd00::3]:1".into(),
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: 500,
            utilization: 0.1,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let view = PoolView::published(&Pool::new("pool"), 1, 100, 5_100, vec![live.clone()]);
        assert_eq!(view.by_writer_key([3; 32], 200), MemberStatus::Live(live.clone()));
        assert_eq!(view.by_node(&NodeId::new("n1"), 200), MemberStatus::Live(live));
        assert_eq!(view.by_writer_key([4; 32], 200), MemberStatus::Absent);
        assert_eq!(view.by_node(&stale_node, 200), MemberStatus::Absent);
        assert_eq!(view.by_writer_key([3; 32], 10_000), MemberStatus::Unknown, "a view past its refresh deadline answers Unknown");
        assert_eq!(view.by_node(&stale_node, 10_000), MemberStatus::Unknown, "a view past its refresh deadline answers Unknown");
    }

    #[tokio::test]
    async fn expired_and_deleted_member_rejoins_via_absent_cas_without_draining() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [9; 32],
            addr: "[fd00::5]:1".into(),
            client: None,
            serves_cache: false,
            cache: None,
            schemas: Default::default(),
            draining: false,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role.clone(),
            rtdb_identity_records::PoolRole::Member,
            cfg,
            records.clone(),
            drain.clone(),
        ).unwrap());

        // Initial registration succeeds.
        assert!(matches!(agent.renew_once().await, PresenceState::Active { .. }));

        // Simulate the record expiring and being no longer present while the
        // agent still holds its old tag.
        let key = records.member_key(&pool, &node).unwrap();
        let current = records.members().read(&key).await.unwrap().unwrap();
        assert!(records.members().delete_tagged(&current.tag).await.unwrap().is_deleted());
        assert!(records.members().read(&key).await.unwrap().is_none());

        // Next renewal sees Conflict against an ABSENT record and rejoins via Absent-CAS without
        // displacing or parking held databases.
        let rejoined = agent.renew_once().await;
        assert!(matches!(rejoined, PresenceState::Active { .. }));
        assert!(!drain.0.load(Ordering::SeqCst));
        assert!(records.members().read(&key).await.unwrap().is_some());

        // This process's own withdrawal is final: a later heartbeat does not bring the record back.
        agent.withdraw().await;
        agent.renew_once().await;
        assert!(records.members().read(&key).await.unwrap().is_none());
    }

    #[test]
    fn pure_renew_step_distinguishes_absent_conflict_from_present_foreign_displacement() {
        let active = RenewState::Active { tag: "t1", expires_at_millis: 100 };
        assert_eq!(plan_renew(&active), Some((Some("t1"), Some(100))));
        assert_eq!(plan_renew(&RenewState::<&str>::Displaced), None);

        // Absent conflict lapses with last_tag = None (never Displaced).
        let lapsed = renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictAbsent);
        assert_eq!(lapsed, RenewState::Lapsed { since_millis: 100, last_tag: None });
        assert_eq!(plan_renew(&lapsed), Some((None, Some(100))));

        // Present foreign conflict displaces terminally.
        assert_eq!(
            renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );
        assert_eq!(
            renew_step(&lapsed, 125, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );

        // Transport error lapses only when expired, keeping tag.
        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::TransportError),
            active,
        );
        assert_eq!(
            renew_step(&active, 100, Some(100), RenewWriteOutcome::TransportError),
            RenewState::Lapsed { since_millis: 100, last_tag: Some("t1") },
        );

        // Own record present after lost reply adopts its tag and never displaces.
        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Active { tag: "t2", expires_at_millis: 150 },
        );
        assert_eq!(
            renew_step(&active, 200, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Lapsed { since_millis: 150, last_tag: Some("t2") },
        );
    }

    #[tokio::test]
    async fn lost_cas_reply_adopts_own_tag_and_stays_live_on_next_renewal() {
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
            StagePayload, Tag, UploadToken, memory::MemoryBlobStore,
        };
        use rtdb_unit_contract::{StorageRoot, error::{Error, Result as BlobResult}, key::ObjectKey};

        /// A provider leaf that, once armed, applies the next write and loses its reply.
        struct LostReplyStore {
            inner: Arc<dyn BlobStore>,
            drop_next_put_reply: Arc<AtomicBool>,
        }

        impl LostReplyStore {
            fn lose(&self, key: &ObjectKey) -> BlobResult<()> {
                if self.drop_next_put_reply.swap(false, Ordering::SeqCst) {
                    return Err(Error::Remote { key: key.as_str().to_owned(), message: "lost CAS reply".into() });
                }
                Ok(())
            }
        }

        #[async_trait]
        impl BlobStore for LostReplyStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> {
                let outcome = self.inner.create(key, bytes).await?;
                if matches!(outcome, CreateOutcome::Created(_)) { self.lose(key)?; }
                Ok(outcome)
            }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> {
                let outcome = self.inner.replace(key, tag, bytes).await?;
                if matches!(outcome, ReplaceOutcome::Replaced(_)) { self.lose(key)?; }
                Ok(outcome)
            }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        let drop_next_put_reply = Arc::new(AtomicBool::new(false));
        let (opened, _) = MemoryBlobStore::new("ns-membership")
            .open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |inner| Arc::new(LostReplyStore { inner, drop_next_put_reply: Arc::clone(&drop_next_put_reply) }))
            .unwrap();
        let records = ControlRecords::new(opened.registers);
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [11; 32],
            addr: "[fd00::8]:1".into(),
            client: None,
            serves_cache: false,
            cache: None,
            schemas: Default::default(),
            draining: false,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role.clone(),
            rtdb_identity_records::PoolRole::Member,
            cfg,
            records.clone(),
            drain.clone(),
        ).unwrap());

        let PresenceState::Active { tag: first_tag, .. } = agent.renew_once().await else {
            panic!("initial renewal must activate");
        };

        // Second renewal updates the record so its tag changes, succeeds in the store,
        // and loses the reply as a transport error so the agent keeps `first_tag`.
        agent.update_utilization(0.25);
        drop_next_put_reply.store(true, Ordering::SeqCst);
        let after_lost_reply = agent.renew_once().await;
        assert!(matches!(after_lost_reply, PresenceState::Active { ref tag, .. } if *tag == first_tag));

        // Third renewal conflicts with our own newer record, reads it back, adopts its tag,
        // and stays Active without triggering Displaced or drain.
        agent.update_utilization(0.5);
        let recovered = agent.renew_once().await;
        assert!(matches!(recovered, PresenceState::Active { ref tag, .. } if *tag != first_tag));
        assert!(!drain.0.load(Ordering::SeqCst));
        let key = records.member_key(&pool, &node).unwrap();
        let stored = records.members().read(&key).await.unwrap().unwrap();
        assert_eq!(stored.value.instance, agent.instance());
        assert_eq!(stored.value.utilization(), 0.5);
    }
}
