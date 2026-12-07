//! `SourceStatus` **Monitor Object** (Pass F §1.2, §2, §3.1, M7, M16, I10-25, I10-34).
//!
//! Written ONLY by `SourceSupervisor` (and by `SourceRuntime` for `Unrunnable(KindNotInstalled)`).
//! Read by metrics, idle-park (`quiet_for`), and lifecycle status.
//! Lag is computed strictly on the injected [`WallClock`] from upstream time (never `Utc::now()`).

use std::{sync::Arc, time::Duration};

use parking_lot::RwLock;
use rtdb_effects::{Monotonic, Tick, WallClock};
use rtdb_source_state::{Cursor, Evidence, HaltedReason, SourcePhase};
use rtdb_tx::ingest::{
    SourceHealthState, SourceStatusSnapshot, SourceStatusView, UnrunnableReason,
};
use rtdb_value::timestamp::Timestamp;

struct Inner {
    phase: Option<SourcePhase>,
    committed_cursor: Option<Cursor>,
    last_committed_tick: Option<Tick>,
    lag_micros: Option<i64>,
    health: SourceHealthState,
    quarantine_count: u64,
}

/// **Monitor Object**: single source status per running binding.
pub struct SourceStatus {
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    inner: RwLock<Inner>,
}

impl SourceStatus {
    pub fn new(monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Self {
        Self {
            monotonic,
            wall,
            inner: RwLock::new(Inner {
                phase: None,
                committed_cursor: None,
                last_committed_tick: None,
                lag_micros: None,
                health: SourceHealthState::Healthy,
                quarantine_count: 0,
            }),
        }
    }

    pub(crate) fn record_committed(
        &self,
        cursor: Cursor,
        phase: Option<SourcePhase>,
        upstream_time: Option<Timestamp>,
        quarantined: u64,
    ) {
        let tick = self.monotonic.now();
        let wall_now = self.wall.now().as_micros();
        let mut inner = self.inner.write();
        inner.committed_cursor = Some(cursor);
        inner.last_committed_tick = Some(tick);
        if let Some(p) = phase {
            inner.phase = Some(p);
        }
        if let Some(up) = upstream_time {
            inner.lag_micros = Some(wall_now.saturating_sub(up.0));
        }
        inner.quarantine_count = inner.quarantine_count.saturating_add(quarantined);
        inner.health = SourceHealthState::Healthy;
    }

    pub(crate) fn record_keepalive(&self, upstream_time: Option<Timestamp>) {
        if let Some(up) = upstream_time {
            let wall_now = self.wall.now().as_micros();
            self.inner.write().lag_micros = Some(wall_now.saturating_sub(up.0));
        }
    }

    pub(crate) fn mark_degraded(&self, since_micros: i64, evidence: Evidence) {
        self.inner.write().health = SourceHealthState::Degraded {
            since_micros,
            last_fault: evidence.to_string(),
        };
    }

    pub(crate) fn mark_halted(&self, reason: HaltedReason) {
        self.inner.write().health = SourceHealthState::Halted(reason);
    }

    pub(crate) fn mark_unrunnable(&self, reason: UnrunnableReason) {
        self.inner.write().health = SourceHealthState::Unrunnable(reason);
    }

    pub fn last_committed_tick(&self) -> Option<Tick> {
        self.inner.read().last_committed_tick
    }
}

impl SourceStatusView for SourceStatus {
    fn quiet_for(&self, after: Duration) -> bool {
        let now = self.monotonic.now();
        self.inner
            .read()
            .last_committed_tick
            .is_none_or(|at| now.saturating_duration_since(at) >= after)
    }

    fn snapshot(&self) -> SourceStatusSnapshot {
        let inner = self.inner.read();
        SourceStatusSnapshot {
            phase: inner.phase,
            committed_cursor: inner.committed_cursor.clone(),
            lag_micros: inner.lag_micros,
            health: inner.health.clone(),
            quarantine_count: inner.quarantine_count,
        }
    }
}
