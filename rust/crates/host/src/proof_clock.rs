//! The clock by which this node judges capabilities, raised to the time of the keepers.
use std::sync::Arc;

use logkeeper_effects::Monotonic;
use rtdb_log::wall_gap::WallGap;
use rtdb_trust::trust_roots::{CapabilityProofClock, WitnessedFloor};
use rtdb_value::timestamp::Timestamp;

/// The last keeper round of any log of this process.
struct LastRound(Arc<WallGap>);

impl WitnessedFloor for LastRound {
    fn passed(&self) -> Option<Timestamp> { self.0.passed() }
}

pub(crate) fn of(monotonic: &Arc<dyn Monotonic>, gap: Option<&Arc<WallGap>>) -> Arc<CapabilityProofClock> {
    let monotonic = Arc::clone(monotonic);
    Arc::new(match gap {
        Some(gap) => CapabilityProofClock::witnessed(monotonic, Arc::new(LastRound(Arc::clone(gap)))),
        None => CapabilityProofClock::new(monotonic),
    })
}
