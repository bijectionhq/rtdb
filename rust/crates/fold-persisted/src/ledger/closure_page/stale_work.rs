use std::time::Duration;

use rtdb_log::Witnessed;
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

/// The immutable stale-work horizon of a plain-unit retirement fence (SWB3).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlainFenceHorizon {
    decision_at: Timestamp,
    bound_at_decision: Option<Duration>,
}

impl PlainFenceHorizon {
    /// Captures the keeper-witnessed decision's commit instant and the bound in force at that decision.
    pub fn at_decision(decision_at: Timestamp, stale_work_bound: Option<Duration>) -> Self {
        Self { decision_at, bound_at_decision: stale_work_bound }
    }

    /// The time condition alone. Reclamation separately requires PAGE-GC and RS-P.
    pub fn has_elapsed(self, now: Witnessed) -> bool {
        self.has_elapsed_at(now.lower())
    }

    fn has_elapsed_at(self, witnessed_lower: Timestamp) -> bool {
        let Some(bound) = self.bound_at_decision else { return false };
        let elapsed_ns = (i128::from(witnessed_lower.0) - i128::from(self.decision_at.0)) * 1_000;
        u128::try_from(elapsed_ns).is_ok_and(|elapsed| elapsed >= bound.as_nanos())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_fence_uses_the_recorded_bound_and_exact_witness_boundary() {
        let decision_at = Timestamp(100);
        let exact = PlainFenceHorizon::at_decision(decision_at, Some(Duration::from_micros(20)));
        assert!(!exact.has_elapsed_at(Timestamp(119)));
        assert!(exact.has_elapsed_at(Timestamp(120)));

        let fractional = PlainFenceHorizon::at_decision(decision_at, Some(Duration::from_nanos(20_001)));
        let mut bytes = Vec::new();
        ciborium::into_writer(&fractional, &mut bytes).unwrap();
        let saved: PlainFenceHorizon = ciborium::from_reader(bytes.as_slice()).unwrap();
        assert!(!saved.has_elapsed_at(Timestamp(120)));
        assert!(saved.has_elapsed_at(Timestamp(121)));

        let zero = PlainFenceHorizon::at_decision(decision_at, Some(Duration::ZERO));
        assert!(!zero.has_elapsed_at(Timestamp(99)));
        assert!(zero.has_elapsed_at(decision_at));
        assert!(!PlainFenceHorizon::at_decision(decision_at, None).has_elapsed_at(Timestamp(i64::MAX)));
        assert!(!PlainFenceHorizon::at_decision(decision_at, Some(Duration::MAX)).has_elapsed_at(Timestamp(i64::MAX)));
    }
}
