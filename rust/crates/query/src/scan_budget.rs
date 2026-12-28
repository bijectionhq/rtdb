//! Lane-isolated scan concurrency budget below `context` and `scan_admission`.

use std::sync::Arc;

use bijection_effects::Tick;
pub use rtdb_budget::traffic_lane::{
    LaneConcurrencyGate, LaneConcurrencyLimits, LaneConcurrencySnapshot, LanePermit, TrafficLane,
};
use rtdb_value::error::{Anomaly, Result};

use crate::scan_budget_step;

/// Default total concurrent scan budget per host when no tighter limit is configured.
pub const DEFAULT_MAX_CONCURRENT_SCANS: usize = 64;

/// Refuses a request whose deadline has come, before it draws on any budget.
pub(crate) fn check_deadline(deadline: Option<Tick>, now: Tick) -> Result<()> {
    scan_budget_step::deadline_result(deadline.map(|cutoff| now < cutoff)).map_err(|()| {
        Anomaly::from_code(crate::errors::DEADLINE_EXCEEDED, "The request deadline expired before scan admission")
    })
}

/// Passive lane-isolated scan concurrency budget protecting [`TrafficLane::Interactive`] headroom
/// from [`TrafficLane::Bulk`] and [`TrafficLane::Background`] saturation, while fast-rejecting
/// expired deadlines before acquiring any scan permit.
#[derive(Clone, Debug)]
pub struct ScanAdmissionBudget {
    gate: Arc<LaneConcurrencyGate>,
}

impl Default for ScanAdmissionBudget {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_MAX_CONCURRENT_SCANS)
    }
}

impl ScanAdmissionBudget {
    pub fn new(limits: LaneConcurrencyLimits) -> Self {
        Self {
            gate: LaneConcurrencyGate::new(limits),
        }
    }

    pub fn with_capacity(total: usize) -> Self {
        Self::new(LaneConcurrencyLimits::from_total(total))
    }

    pub fn snapshot(&self) -> LaneConcurrencySnapshot {
        self.gate.snapshot()
    }

    /// Rejects expired deadlines immediately before touching scan concurrency, then acquires a
    /// [`LanePermit`] for `lane`.
    pub fn admit(&self, lane: TrafficLane, deadline: Option<Tick>, now: Tick) -> Result<LanePermit> {
        check_deadline(deadline, now)?;
        self.gate.try_acquire(lane)
    }
}
