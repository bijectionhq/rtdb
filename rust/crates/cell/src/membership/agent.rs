//! One `MembershipAgent` Active Object per process (node, worker, control)
//! (Pass C §1.7, §2, §3.3, T23, T24a, T25, T25a, T26, T41a, I05-13, I05-14, I05-36, I05-37).
//!
//! - Sole writer of `member/<pool>/<node>`, keyed by node id with a sealed [`MemberRole`] taken
//!   from the process's certificate.
//! - Writes conditionally on its own last observed [`Tag`] (never `put_over`), so a rank-id
//!   change is an in-place rewrite.
//! - A foreign tag ends advertisement terminally in [`PresenceState::Displaced`] with an incident,
//!   stops admitting acts/wakes, leaves placement, parks every held database within a required
//!   non-zero bounded deadline, and returns [`MembershipExit::Displaced`] so the process exits fatally.
//! - Persistent renewal failure enters [`PresenceState::Lapsed`] with an incident; renewal
//!   continues and nothing drains.
//! - While holding the snapshot-refresher slot, deletes expired records it read by observed `Tag`,
//!   removing the control process's separate `expire_control` loop.
//! - Reads NO pool format floor (T41a).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_effects::WallClock;
use rtdb_store::directory::{NodeId, Pool};
use rtdb_store::{PutOutcome, Tag};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use crate::records::{ControlFamily, ControlRecords, MemberRecord, MemberRole};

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

/// Terminal exit reason of [`MembershipAgent::run`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MembershipExit {
    /// Clean shutdown via cancellation (member record withdrawn by own tag).
    Stopped,
    /// Foreign tag observed on our own member key: process parked all held databases and must exit fatally.
    Displaced,
}

/// Store-free mirror of [`PresenceState`] for Verus-verifiable pure transition steps (Pass C4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewState<T> {
    Starting,
    Active { tag: T, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<T> },
    Displaced,
}

/// Disambiguated outcome of one conditional member write attempt (no async, no store types).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewWriteOutcome<T> {
    /// Conditional write applied, yielding the new observed tag and expiry.
    Applied { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT record belonging to this same node and process
    /// instance (e.g. a prior renewal's CAS applied while its reply was lost) -> adopt its tag
    /// without displacing.
    ConflictOwnPresent { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT foreign record -> terminal displacement.
    ConflictForeignPresent,
    /// Conflict readback observed an ABSENT record (our expired record was deleted) -> lapsed,
    /// clearing `last_tag` so the next attempt rejoins via Absent-CAS without draining.
    ConflictAbsent,
    /// Transient transport/store failure during write or readback -> never displaces.
    TransportError,
}

/// Pure planning step for [`MembershipAgent::renew_once`] (no async, no store types; Pass C4).
///
/// Returns `None` when already terminally [`RenewState::Displaced`]; otherwise returns the
/// expected conditional tag (`None` for Absent-CAS) and any prior advertisement expiry.
pub fn plan_renew<T: Clone>(state: &RenewState<T>) -> Option<(Option<T>, Option<i64>)> {
    match state {
        RenewState::Displaced => None,
        RenewState::Starting => Some((None, None)),
        RenewState::Active { tag, expires_at_millis } => {
            Some((Some(tag.clone()), Some(*expires_at_millis)))
        }
        RenewState::Lapsed { last_tag, since_millis } => Some((last_tag.clone(), Some(*since_millis))),
    }
}

/// Pure transition step for [`MembershipAgent::renew_once`] (no async, no store types; Pass C4).
pub fn renew_step<T: Clone>(
    current: &RenewState<T>,
    now_millis: i64,
    prior_expiry: Option<i64>,
    outcome: RenewWriteOutcome<T>,
) -> RenewState<T> {
    if matches!(current, RenewState::Displaced) {
        return RenewState::Displaced;
    }
    match outcome {
        RenewWriteOutcome::Applied { tag, expires_at_millis } => {
            RenewState::Active { tag, expires_at_millis }
        }
        RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis } => {
            if now_millis >= expires_at_millis {
                let since_millis = match current {
                    RenewState::Lapsed { since_millis, .. } => *since_millis,
                    _ => expires_at_millis,
                };
                RenewState::Lapsed { since_millis, last_tag: Some(tag) }
            } else {
                RenewState::Active { tag, expires_at_millis }
            }
        }
        RenewWriteOutcome::ConflictForeignPresent => RenewState::Displaced,
        RenewWriteOutcome::ConflictAbsent => {
            let since_millis = match current {
                RenewState::Lapsed { since_millis, .. } => *since_millis,
                _ => prior_expiry.unwrap_or(now_millis),
            };
            RenewState::Lapsed { since_millis, last_tag: None }
        }
        RenewWriteOutcome::TransportError => match current {
            RenewState::Lapsed { since_millis, last_tag } => {
                RenewState::Lapsed { since_millis: *since_millis, last_tag: last_tag.clone() }
            }
            _ if prior_expiry.is_some_and(|exp| now_millis >= exp) => {
                let last_tag = match current {
                    RenewState::Active { tag, .. } => Some(tag.clone()),
                    _ => None,
                };
                RenewState::Lapsed { since_millis: prior_expiry.unwrap_or(now_millis), last_tag }
            }
            other => other.clone(),
        },
    }
}

/// Current advertisement state of this process's [`MembershipAgent`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresenceState {
    Starting,
    Active { tag: Tag, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<Tag> },
    Displaced,
}

impl From<PresenceState> for RenewState<Tag> {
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

impl From<RenewState<Tag>> for PresenceState {
    fn from(state: RenewState<Tag>) -> Self {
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
            return Err(Anomaly::incorrect(
                "rtdb.multi/membership-config",
                "Membership TTL and displaced park deadline must be non-zero",
            ));
        }
        Ok(Self { ttl, displaced_park_deadline })
    }

    pub fn heartbeat_interval(self) -> Duration {
        (self.ttl / 3).max(Duration::from_millis(100))
    }
}

/// One membership Active Object per process (node, worker or control).
pub struct MembershipAgent {
    wall: Arc<dyn WallClock>,
    pool: Pool,
    node: NodeId,
    instance: uuid::Uuid,
    zone: String,
    role: Mutex<MemberRole>,
    config: MembershipConfig,
    records: ControlRecords,
    drain: Arc<dyn DisplacedDrain>,
    state: Mutex<PresenceState>,
}

impl MembershipAgent {
    pub fn new(
        wall: Arc<dyn WallClock>,
        pool: Pool,
        node: NodeId,
        zone: String,
        role: MemberRole,
        config: MembershipConfig,
        records: ControlRecords,
        drain: Arc<dyn DisplacedDrain>,
    ) -> Self {
        Self {
            wall,
            pool,
            node,
            instance: uuid::Uuid::new_v4(),
            zone,
            role: Mutex::new(role),
            config,
            records,
            drain,
            state: Mutex::new(PresenceState::Starting),
        }
    }

    pub fn instance(&self) -> uuid::Uuid { self.instance }

    pub fn state(&self) -> PresenceState { self.state.lock().clone() }

    /// Updates mutable role fields (e.g. utilization or draining) for the next conditional rewrite.
    pub fn update_role(&self, f: impl FnOnce(&mut MemberRole)) {
        f(&mut self.role.lock());
    }

    fn build_record(&self, now_millis: i64) -> MemberRecord {
        MemberRecord {
            node: self.node.clone(),
            instance: self.instance,
            zone: self.zone.clone(),
            role: self.role.lock().clone(),
            expires_at_millis: now_millis.saturating_add(self.config.ttl.as_millis() as i64),
        }
    }

    /// Executes one conditional advertisement step against `member/<pool>/<node>`.
    ///
    /// - Writes conditional on our own last observed [`Tag`] (or `Absent` on first write / rejoin).
    /// - On `PutOutcome::Conflict`, reads the key to distinguish a PRESENT foreign writer from an
    ///   ABSENT deleted/expired record:
    ///   - PRESENT foreign record -> terminal [`PresenceState::Displaced`].
    ///   - ABSENT record (e.g. deleted after expiry by `expire_stale_members`) -> re-registers via
    ///     an Absent-CAS rejoin without draining (or stays [`PresenceState::Lapsed`] with
    ///     `last_tag: None` if the rejoin cannot complete yet).
    /// - A transport error leaves renewal retrying and enters [`PresenceState::Lapsed`] once
    ///   `expires_at_millis` passes.
    pub async fn renew_once(&self) -> PresenceState {
        let now = crate::wall_millis(self.wall.as_ref());
        let current = RenewState::from(self.state());
        let Some((last_tag, prior_expiry)) = plan_renew(&current) else {
            return PresenceState::Displaced;
        };

        let key = match self.records.member_key(&self.pool, &self.node) {
            Ok(key) => key,
            Err(_) => return self.state(),
        };
        let record = self.build_record(now);
        let reg = self.records.members();
        let outcome = match reg.cas(&key, last_tag.as_ref(), &record).await {
            Ok(PutOutcome::Applied(tag)) => {
                RenewWriteOutcome::Applied { tag, expires_at_millis: record.expires_at_millis }
            }
            Ok(PutOutcome::Conflict) => match reg.read(&key).await {
                Ok(Some(existing)) if existing.value.node == self.node && existing.value.instance == self.instance => {
                    match reg.cas(&key, Some(&existing.tag), &record).await {
                        Ok(PutOutcome::Applied(tag)) => RenewWriteOutcome::Applied {
                            tag,
                            expires_at_millis: record.expires_at_millis,
                        },
                        Ok(PutOutcome::Conflict) => match reg.read(&key).await {
                            Ok(Some(latest)) if latest.value.node == self.node && latest.value.instance == self.instance => {
                                RenewWriteOutcome::ConflictOwnPresent {
                                    tag: latest.tag,
                                    expires_at_millis: latest.value.expires_at_millis,
                                }
                            }
                            Ok(Some(_foreign)) => {
                                tracing::error!(
                                    target: "rtdb::incident",
                                    pool = %self.pool,
                                    node = %self.node,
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
                Ok(Some(_foreign)) => {
                    tracing::error!(
                        target: "rtdb::incident",
                        pool = %self.pool,
                        node = %self.node,
                        "Member key conflicted with a present foreign record; entering terminal Displaced state"
                    );
                    RenewWriteOutcome::ConflictForeignPresent
                }
                Ok(None) => {
                    tracing::warn!(
                        target: "rtdb::incident",
                        pool = %self.pool,
                        node = %self.node,
                        "Expired member record was deleted; attempting Absent-CAS rejoin"
                    );
                    match reg.cas(&key, None, &record).await {
                        Ok(PutOutcome::Applied(tag)) => RenewWriteOutcome::Applied {
                            tag,
                            expires_at_millis: record.expires_at_millis,
                        },
                        Ok(PutOutcome::Conflict) => match reg.read(&key).await {
                            Ok(Some(existing)) if existing.value.node == self.node && existing.value.instance == self.instance => {
                                RenewWriteOutcome::ConflictOwnPresent {
                                    tag: existing.tag,
                                    expires_at_millis: existing.value.expires_at_millis,
                                }
                            }
                            Ok(Some(_foreign)) => {
                                tracing::error!(
                                    target: "rtdb::incident",
                                    pool = %self.pool,
                                    node = %self.node,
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
                        code = %error.code,
                        "Failed to read member key after conflict"
                    );
                    RenewWriteOutcome::TransportError
                }
            },
            Err(error) => {
                tracing::warn!(
                    target: "rtdb::incident",
                    pool = %self.pool,
                    node = %self.node,
                    code = %error.code,
                    "Failed to renew member advertisement"
                );
                RenewWriteOutcome::TransportError
            }
        };
        let next = PresenceState::from(renew_step(&current, now, prior_expiry, outcome));
        *self.state.lock() = next.clone();
        next
    }

    /// While holding the snapshot-refresher slot, scans pool members and deletes expired records
    /// by their observed [`Tag`] (T23; replaces `expire_control`).
    pub async fn expire_stale_members(&self) -> Result<usize> {
        let now = crate::wall_millis(self.wall.as_ref());
        let prefix = ControlFamily::Member.prefix(self.pool.as_str(), &[])?;
        let keys = self.records.store().list_all(prefix.as_str()).await?;
        let reg = self.records.members();
        let mut deleted = 0;
        for raw in keys {
            let Some(node_part) = raw.rsplit('/').next() else { continue };
            let key = self.records.member_key(&self.pool, &NodeId::new(node_part))?;
            if let Some(tagged) = reg.read(&key).await?
                && tagged.value.expires_at_millis <= now
                && reg.delete_tagged(&key, &tagged.tag).await?
            {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Runs the per-process membership Active Object until cancelled or [`MembershipExit::Displaced`].
    pub async fn run(
        self: Arc<Self>,
        is_snapshot_refresher: impl Fn() -> bool + Send + Sync,
        cancellation: CancellationToken,
    ) -> MembershipExit {
        let interval = self.config.heartbeat_interval();
        loop {
            if matches!(self.renew_once().await, PresenceState::Displaced) {
                let _ = tokio::time::timeout(
                    self.config.displaced_park_deadline,
                    self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline),
                )
                .await;
                return MembershipExit::Displaced;
            }
            if is_snapshot_refresher() {
                let _ = self.expire_stale_members().await;
            }
            tokio::select! {
                _ = cancellation.cancelled() => {
                    if let PresenceState::Active { tag, .. } = self.state()
                        && let Ok(key) = self.records.member_key(&self.pool, &self.node)
                    {
                        let _ = self.records.members().delete_tagged(&key, &tag).await;
                    }
                    return MembershipExit::Stopped;
                }
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::membership::pool::{MemberStatus, PoolMembership};
    use crate::records::PoolSnapshotRecord;
    use rtdb_testkit::memory_store::MemoryStore;

    struct RecordingDrain(AtomicBool);
    #[async_trait]
    impl DisplacedDrain for RecordingDrain {
        async fn stop_admitting_and_park_all(&self, _deadline: Duration) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn foreign_tag_triggers_terminal_displaced_and_bounded_park_drain() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [7; 32],
            addr: "10.0.0.1:1".into(),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
            utilization: 0.0,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_testkit::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role.clone(),
            cfg,
            records.clone(),
            drain.clone(),
        ));

        // Initial conditional claim succeeds.
        assert!(matches!(agent.renew_once().await, PresenceState::Active { .. }));

        // Another writer (different process instance) overwrites our key with a different tag (foreign displacement).
        let key = records.member_key(&pool, &node).unwrap();
        let current = records.members().read(&key).await.unwrap().unwrap();
        let mut hijacked = current.value.clone();
        hijacked.instance = uuid::Uuid::new_v4();
        hijacked.zone = "z-other".into();
        records.members().cas(&key, Some(&current.tag), &hijacked).await.unwrap();

        // Next run step sees foreign tag, triggers bounded drain, and exits Displaced.
        let exit = agent.run(|| false, CancellationToken::new()).await;
        assert_eq!(exit, MembershipExit::Displaced);
        assert!(drain.0.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn snapshot_refresher_expires_stale_members_and_pool_membership_answers_three_states() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p1");
        let stale_node = NodeId::new("dead-node");
        let stale_key = records.member_key(&pool, &stale_node).unwrap();
        let stale = MemberRecord {
            node: stale_node.clone(),
            instance: uuid::Uuid::from_u128(1),
            zone: "z1".into(),
            role: MemberRole::Control { addr: "10.0.0.9:1".into() },
            expires_at_millis: 1,
        };
        records.members().create(&stale_key, &stale).await.unwrap();

        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let agent = MembershipAgent::new(
            rtdb_testkit::wall(),
            pool.clone(),
            NodeId::new("live-node"),
            "z1".into(),
            MemberRole::Control { addr: "10.0.0.2:1".into() },
            cfg,
            records.clone(),
            Arc::new(StatelessDrain),
        );
        agent.renew_once().await;
        assert_eq!(agent.expire_stale_members().await.unwrap(), 1);
        assert!(records.members().read(&stale_key).await.unwrap().is_none());

        let monitor = PoolMembership::new(5_000);
        assert_eq!(monitor.by_node(&stale_node, 100), MemberStatus::Unknown);
        let live = MemberRecord {
            node: NodeId::new("n1"),
            instance: uuid::Uuid::from_u128(2),
            zone: "z1".into(),
            role: MemberRole::Node {
                writer_key: [3; 32],
                addr: "10.0.0.3:1".into(),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
                utilization: 0.1,
            },
            expires_at_millis: 500,
        };
        monitor.install(PoolSnapshotRecord { version: 1, updated_at_millis: 100, refresh_by_millis: 500, members: vec![live.clone()] });
        assert_eq!(monitor.by_writer_key([3; 32], 200), MemberStatus::Live(live));
        assert_eq!(monitor.by_writer_key([4; 32], 200), MemberStatus::Absent);
        assert_eq!(monitor.by_writer_key([3; 32], 10_000), MemberStatus::Unknown, "stale snapshot answers Unknown");
    }

    #[tokio::test]
    async fn expired_and_deleted_member_rejoins_via_absent_cas_without_draining() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [9; 32],
            addr: "10.0.0.5:1".into(),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
            utilization: 0.0,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_testkit::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role,
            cfg,
            records.clone(),
            drain.clone(),
        ));

        // Initial registration succeeds.
        assert!(matches!(agent.renew_once().await, PresenceState::Active { .. }));

        // Simulate the record expiring and being deleted by `expire_stale_members` while the
        // agent still holds its old tag.
        let key = records.member_key(&pool, &node).unwrap();
        let current = records.members().read(&key).await.unwrap().unwrap();
        assert!(records.members().delete_tagged(&key, &current.tag).await.unwrap());
        assert!(records.members().read(&key).await.unwrap().is_none());

        // Next renewal sees Conflict against an ABSENT record and rejoins via Absent-CAS without
        // displacing or parking held databases.
        let rejoined = agent.renew_once().await;
        assert!(matches!(rejoined, PresenceState::Active { .. }));
        assert!(!drain.0.load(Ordering::SeqCst));
        assert!(records.members().read(&key).await.unwrap().is_some());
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
        use rtdb_blob::key::ObjectKey;
        use rtdb_store::{Condition, ObjectRead, ObjectStore, StoredObject, UploadStaging};
        use std::path::Path;

        struct LostReplyStore {
            inner: Arc<MemoryStore>,
            drop_next_put_reply: AtomicBool,
        }

        #[async_trait]
        impl ObjectStore for LostReplyStore {
            async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<StoredObject> {
                self.inner.head(key).await
            }
            async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
                self.inner.read_object(key, read).await
            }
            async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(Bytes, Tag)>> {
                self.inner.get_tagged(key).await
            }
            async fn put_if(
                &self,
                key: &ObjectKey,
                bytes: Bytes,
                condition: Condition,
                staging: UploadStaging<'_>,
            ) -> rtdb_blob::error::Result<PutOutcome> {
                let outcome = self.inner.put_if(key, bytes, condition, staging).await?;
                if matches!(outcome, PutOutcome::Applied(_)) && self.drop_next_put_reply.swap(false, Ordering::SeqCst) {
                    return Err(rtdb_blob::error::Error::Remote {
                        key: key.as_str().to_owned(),
                        message: "lost CAS reply".into(),
                    });
                }
                Ok(outcome)
            }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> rtdb_blob::error::Result<bool> {
                self.inner.delete_tagged(key, tag).await
            }
            async fn put_file(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> rtdb_blob::error::Result<()> {
                self.inner.put_file(key, source, staging).await
            }
            async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<StoredObject>> {
                self.inner.list(directory).await
            }
            async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> {
                self.inner.delete(key).await
            }
        }

        let inner = Arc::new(MemoryStore::default());
        let store = Arc::new(LostReplyStore {
            inner: inner.clone(),
            drop_next_put_reply: AtomicBool::new(false),
        });
        let records = ControlRecords::new(store.clone());
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let drain = Arc::new(RecordingDrain(AtomicBool::new(false)));
        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let role = MemberRole::Node {
            writer_key: [11; 32],
            addr: "10.0.0.8:1".into(),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
            utilization: 0.0,
        };
        let agent = Arc::new(MembershipAgent::new(
            rtdb_testkit::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            role,
            cfg,
            records.clone(),
            drain.clone(),
        ));

        let PresenceState::Active { tag: first_tag, .. } = agent.renew_once().await else {
            panic!("initial renewal must activate");
        };

        // Second renewal updates the record so its tag changes, succeeds in the store,
        // and loses the reply as a transport error so the agent keeps `first_tag`.
        agent.update_role(|role| {
            if let MemberRole::Node { utilization, .. } = role {
                *utilization = 0.25;
            }
        });
        store.drop_next_put_reply.store(true, Ordering::SeqCst);
        let after_lost_reply = agent.renew_once().await;
        assert!(matches!(after_lost_reply, PresenceState::Active { ref tag, .. } if *tag == first_tag));

        // Third renewal conflicts with our own newer record, reads it back, adopts its tag,
        // and stays Active without triggering Displaced or drain.
        agent.update_role(|role| {
            if let MemberRole::Node { utilization, .. } = role {
                *utilization = 0.5;
            }
        });
        let recovered = agent.renew_once().await;
        assert!(matches!(recovered, PresenceState::Active { ref tag, .. } if *tag != first_tag));
        assert!(!drain.0.load(Ordering::SeqCst));
        let key = records.member_key(&pool, &node).unwrap();
        let stored = records.members().read(&key).await.unwrap().unwrap();
        assert_eq!(stored.value.instance, agent.instance());
        assert_eq!(stored.value.utilization(), 0.5);
    }
}
