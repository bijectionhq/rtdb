//! A member's registration and lease (`RenewLease`, `ExpireLease`).
//!
//! Liveness is per member: one renewal every `heartbeat`, whatever the member holds.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_directory::{AssignedWriter, Cas, Directory, MemberId, MemberRecord, MemberRole, MemberState, WriterAdmission, WriterAssignment, now_ms};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct LeaseOptions { pub lease: Duration, pub heartbeat: Duration }

impl Default for LeaseOptions {
    fn default() -> Self { Self { lease: Duration::from_secs(2), heartbeat: Duration::from_millis(500) } }
}

#[derive(Clone)]
pub struct PlacementClock(Arc<dyn Fn() -> i64 + Send + Sync>);

impl PlacementClock {
    pub fn from_millis(now: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        Self(Arc::new(now))
    }

    pub fn now_ms(&self) -> i64 { (self.0)() }
}

impl Default for PlacementClock {
    fn default() -> Self { Self::from_millis(now_ms) }
}

#[cfg(feature = "dst")]
pub type HeartbeatHook = Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

enum Heartbeat {
    Runtime(tokio::time::Interval),
    #[cfg(feature = "dst")]
    Controlled(HeartbeatHook),
}

impl Heartbeat {
    async fn tick(&mut self) {
        match self {
            Self::Runtime(ticker) => { ticker.tick().await; }
            #[cfg(feature = "dst")]
            Self::Controlled(tick) => tick().await,
        }
    }
}

pub struct MemberLease {
    directory: Arc<dyn Directory>,
    record: Mutex<MemberRecord>,
    options: LeaseOptions,
    clock: PlacementClock,
    lost: CancellationToken,
}

pub struct Registration {
    pub writer_assignment: Option<WriterAssignment>,
    pub role: MemberRole,
    pub address: String,
    pub control_address: Option<String>,
    pub availability_zone: String,
    pub engine_version: String,
    pub pool: rtdb_directory::MemberPool,
    pub storage_namespaces: Option<rtdb_directory::StorageNamespaces>,
}

impl Registration {
    fn record(self) -> MemberRecord {
        let assigned_writer = self.writer_assignment.map(|assignment| AssignedWriter { assignment, admission: WriterAdmission::Unused });
        let id = assigned_writer.as_ref().map_or_else(MemberId::fresh, |writer| writer.assignment.member());
        MemberRecord {
            id, assigned_writer, role: self.role, address: self.address, control_address: self.control_address,
            availability_zone: self.availability_zone, engine_version: self.engine_version,
            lease_expires_at_ms: 0, state: MemberState::Eligible, drain_target_engine: None, pool: self.pool, storage_namespaces: self.storage_namespaces, version: 0,
        }
    }
}

impl MemberLease {
    pub async fn register(directory: Arc<dyn Directory>, registration: Registration, options: LeaseOptions) -> Result<Arc<Self>> {
        Self::register_with_clock(directory, registration, options, PlacementClock::default()).await
    }

    pub(crate) async fn register_with_clock(
        directory: Arc<dyn Directory>, registration: Registration, options: LeaseOptions, clock: PlacementClock,
    ) -> Result<Arc<Self>> {
        let mut candidate = registration.record();
        candidate.lease_expires_at_ms = clock.now_ms() + options.lease.as_millis() as i64;
        let record = directory.register_member(candidate).await?;
        Ok(Arc::new(Self { directory, record: Mutex::new(record), options, clock, lost: CancellationToken::new() }))
    }

    pub(crate) fn now_ms(&self) -> i64 { self.clock.now_ms() }

    pub fn id(&self) -> MemberId { self.record.lock().id.clone() }
    pub fn record(&self) -> MemberRecord { self.record.lock().clone() }

    pub(crate) async fn admit_writer_claim(&self) -> Result<()> {
        let local = self.record();
        let Some(expected) = &local.assigned_writer else { return Ok(()); };
        if expected.admission == WriterAdmission::Used { return Ok(()); }
        for _ in 0..8 {
            let mut observed = self.directory.member(&local.id).await?.ok_or_else(assignment_closed)?;
            let writer = observed.assigned_writer.as_mut().filter(|writer| writer.assignment == expected.assignment)
                .ok_or_else(assignment_closed)?;
            match writer.admission {
                WriterAdmission::Used => return Ok(()),
                WriterAdmission::Unused if observed.state == MemberState::Eligible && observed.lease_expires_at_ms > self.now_ms() => {
                    writer.admission = WriterAdmission::Used;
                }
                _ => return Err(assignment_closed()),
            }
            let version = observed.version;
            if let Cas::Applied(stored) = self.directory.replace_member(observed, version).await? {
                let mut local = self.record.lock();
                if local.version < stored.version { *local = stored; }
                return Ok(());
            }
        }
        Err(assignment_closed())
    }

    /// Cancelled once this member can no longer be sure its lease holds: it could not renew before expiry, or the cell declared it dead.
    /// Whatever it holds is then someone else's to claim, so it stops serving it.
    pub fn lost(&self) -> CancellationToken { self.lost.clone() }

    /// Renews until `cancellation` or loss.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        let mut ticker = tokio::time::interval(self.options.heartbeat);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        self.run_on(cancellation, Heartbeat::Runtime(ticker)).await;
    }

    #[cfg(feature = "dst")]
    pub(crate) async fn run_controlled(self: Arc<Self>, cancellation: CancellationToken, tick: HeartbeatHook) {
        self.run_on(cancellation, Heartbeat::Controlled(tick)).await;
    }

    async fn run_on(self: Arc<Self>, cancellation: CancellationToken, mut heartbeat: Heartbeat) {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = heartbeat.tick() => {}
            }
            match self.renew().await {
                Ok(true) => {}
                Ok(false) => { self.lost.cancel(); return; }
                Err(_) if self.record.lock().lease_expires_at_ms <= self.now_ms() => { self.lost.cancel(); return; }
                Err(_) => {}
            }
        }
    }

    /// Ok(false) when the member has been declared dead.
    async fn renew(&self) -> Result<bool> {
        let current = self.record();
        let mut next = current.clone();
        next.lease_expires_at_ms = self.now_ms() + self.options.lease.as_millis() as i64;
        match self.directory.replace_member(next, current.version).await? {
            Cas::Applied(stored) => { *self.record.lock() = stored; Ok(true) }
            Cas::Conflict(Some(stored)) if stored.state == MemberState::Dead || stored.state == MemberState::Retired => Ok(false),
            Cas::Conflict(Some(stored)) => {
                // The controller moved this member's state (draining, say); keep its state and renew on top of it.
                let mut next = stored.clone();
                next.lease_expires_at_ms = self.now_ms() + self.options.lease.as_millis() as i64;
                match self.directory.replace_member(next, stored.version).await? {
                    Cas::Applied(stored) => { *self.record.lock() = stored; Ok(true) }
                    _ => Ok(true),
                }
            }
            Cas::Conflict(None) => Ok(false),
        }
    }

    /// Withdraws this node from new placements while it keeps serving what it holds.
    pub(crate) async fn begin_drain(&self) -> Result<()> {
        crate::admin::drain_for_shutdown(self.directory.as_ref(), &self.id()).await
    }

    /// Leaves the cell: a retired member holds nothing and is never live again.
    pub async fn retire(&self) -> Result<()> {
        let mut current = self.record();
        for _ in 0..8 {
            let mut next = current.clone();
            next.state = MemberState::Retired;
            match self.directory.replace_member(next, current.version).await? {
                Cas::Applied(stored) => { *self.record.lock() = stored; return Ok(()); }
                // A drain moved a node's record after this lease last read it.
                Cas::Conflict(Some(stored)) if !matches!(stored.state, MemberState::Dead | MemberState::Retired) => current = stored,
                Cas::Conflict(_) => return Ok(()),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/retire-contended", "The member's lease could not be retired"))
    }
}

fn assignment_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/writer-admission-closed", "The exact writer assignment is closed to new placements")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_directory::{MemberPool, MemoryDirectory};

    #[tokio::test(start_paused = true)]
    async fn lease_heartbeat_and_placement_share_virtual_time() {
        let directory = MemoryDirectory::new();
        let start = tokio::time::Instant::now();
        let clock = PlacementClock::from_millis(move || 1_000 + start.elapsed().as_millis() as i64);
        let lease = MemberLease::register_with_clock(directory.clone(), Registration {
            writer_assignment: None,
            role: MemberRole::Node,
            address: "holder".into(),
            control_address: None,
            availability_zone: "simulated".into(),
            engine_version: "test".into(),
            pool: MemberPool::General,
            storage_namespaces: None,
        }, LeaseOptions { lease: Duration::from_millis(100), heartbeat: Duration::from_millis(20) }, clock.clone()).await.unwrap();
        assert_eq!(lease.record().lease_expires_at_ms, 1_100);

        let cancellation = CancellationToken::new();
        let heartbeat = tokio::spawn(lease.clone().run(cancellation.clone()));
        for expected_version in 2..=3 {
            for _ in 0..32 {
                if lease.record().version == expected_version { break; }
                tokio::task::yield_now().await;
            }
            assert_eq!(lease.record().version, expected_version);
            if expected_version == 2 { tokio::time::advance(Duration::from_millis(20)).await; }
        }
        let renewed = directory.member(&lease.id()).await.unwrap().unwrap();
        assert_eq!(renewed.lease_expires_at_ms, 1_120);

        cancellation.cancel();
        heartbeat.await.unwrap();
        tokio::time::advance(Duration::from_millis(99)).await;
        assert!(renewed.may_hold(clock.now_ms()));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!renewed.may_hold(clock.now_ms()));
    }
}
