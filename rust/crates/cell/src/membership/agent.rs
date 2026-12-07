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
use rtdb_budget::runtime::HostClock;
use rtdb_identity::Clock as _;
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

/// Current advertisement state of this process's [`MembershipAgent`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresenceState {
    Starting,
    Active { tag: Tag, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<Tag> },
    Displaced,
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
    clock: &'static dyn HostClock,
    pool: Pool,
    node: NodeId,
    zone: String,
    role: Mutex<MemberRole>,
    config: MembershipConfig,
    records: ControlRecords,
    drain: Arc<dyn DisplacedDrain>,
    state: Mutex<PresenceState>,
}

impl MembershipAgent {
    pub fn new(
        clock: &'static dyn HostClock,
        pool: Pool,
        node: NodeId,
        zone: String,
        role: MemberRole,
        config: MembershipConfig,
        records: ControlRecords,
        drain: Arc<dyn DisplacedDrain>,
    ) -> Self {
        Self {
            clock,
            pool,
            node,
            zone,
            role: Mutex::new(role),
            config,
            records,
            drain,
            state: Mutex::new(PresenceState::Starting),
        }
    }

    pub fn state(&self) -> PresenceState { self.state.lock().clone() }

    /// Updates mutable role fields (e.g. utilization or draining) for the next conditional rewrite.
    pub fn update_role(&self, f: impl FnOnce(&mut MemberRole)) {
        f(&mut self.role.lock());
    }

    fn build_record(&self, now_millis: i64) -> MemberRecord {
        MemberRecord {
            node: self.node.clone(),
            zone: self.zone.clone(),
            role: self.role.lock().clone(),
            expires_at_millis: now_millis.saturating_add(self.config.ttl.as_millis() as i64),
        }
    }

    /// Executes one conditional advertisement step against `member/<pool>/<node>`.
    ///
    /// - Writes conditional on our own last observed [`Tag`] (or `Absent` on first write).
    /// - A `PutOutcome::Conflict` means another writer holds our key (foreign tag): enters
    ///   [`PresenceState::Displaced`] terminally!
    /// - A transport error leaves renewal retrying and enters [`PresenceState::Lapsed`] once
    ///   `expires_at_millis` passes.
    pub async fn renew_once(&self) -> PresenceState {
        let now = self.clock.unix_millis();
        let (last_tag, prior_expiry) = match self.state() {
            PresenceState::Displaced => return PresenceState::Displaced,
            PresenceState::Starting => (None, None),
            PresenceState::Active { tag, expires_at_millis } => (Some(tag), Some(expires_at_millis)),
            PresenceState::Lapsed { last_tag, since_millis } => (last_tag, Some(since_millis)),
        };

        let key = match self.records.member_key(&self.pool, &self.node) {
            Ok(key) => key,
            Err(_) => return self.state(),
        };
        let record = self.build_record(now);
        let reg = self.records.members();
        match reg.cas(&key, last_tag.as_ref(), &record).await {
            Ok(PutOutcome::Applied(tag)) => {
                let next = PresenceState::Active { tag, expires_at_millis: record.expires_at_millis };
                *self.state.lock() = next.clone();
                next
            }
            Ok(PutOutcome::Conflict) => {
                tracing::error!(
                    target: "rtdb::incident",
                    pool = %self.pool,
                    node = %self.node,
                    "Member key conflicted with a foreign tag; entering terminal Displaced state"
                );
                *self.state.lock() = PresenceState::Displaced;
                PresenceState::Displaced
            }
            Err(error) => {
                tracing::warn!(
                    target: "rtdb::incident",
                    pool = %self.pool,
                    node = %self.node,
                    code = %error.code,
                    "Failed to renew member advertisement"
                );
                let next = match self.state() {
                    PresenceState::Lapsed { since_millis, last_tag } => {
                        PresenceState::Lapsed { since_millis, last_tag }
                    }
                    _ if prior_expiry.is_some_and(|exp| now >= exp) => {
                        PresenceState::Lapsed { since_millis: prior_expiry.unwrap_or(now), last_tag }
                    }
                    other => other,
                };
                *self.state.lock() = next.clone();
                next
            }
        }
    }

    /// While holding the snapshot-refresher slot, scans pool members and deletes expired records
    /// by their observed [`Tag`] (T23; replaces `expire_control`).
    pub async fn expire_stale_members(&self) -> Result<usize> {
        let now = self.clock.unix_millis();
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
    use rtdb_identity::SystemClock;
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
            reads_up_to: 228,
            draining: false,
            utilization: 0.0,
        };
        let agent = Arc::new(MembershipAgent::new(
            &SystemClock,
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

        // Another writer overwrites our key with a different tag (foreign displacement).
        let key = records.member_key(&pool, &node).unwrap();
        let current = records.members().read(&key).await.unwrap().unwrap();
        let mut hijacked = current.value.clone();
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
            zone: "z1".into(),
            role: MemberRole::Control { addr: "10.0.0.9:1".into() },
            expires_at_millis: 1,
        };
        records.members().create(&stale_key, &stale).await.unwrap();

        let cfg = MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap();
        let agent = MembershipAgent::new(
            &SystemClock,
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
            zone: "z1".into(),
            role: MemberRole::Node {
                writer_key: [3; 32],
                addr: "10.0.0.3:1".into(),
                peer_cache: None,
                cache: None,
                reads_up_to: 228,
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
}
