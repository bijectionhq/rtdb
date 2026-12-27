//! Declared-loss release gate driven by [`rtdb_reclaim::disposal::disposal_verdict`].
//!
//! [`AwaitReason::SuccessorUnrooted`] in `rtdb-reclaim` is the single source of truth for an
//! unrooted declared-loss successor; this module maps it once into [`LossReleaseRefusal`].

use rtdb_reclaim::AwaitReason;
use rtdb_value::error::Anomaly;
use uuid::Uuid;

/// Typed refusal returned when releasing a declared-loss database cannot advance yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LossReleaseRefusal {
    /// The pure reclaim kernel verdict requires waiting before retiring the lost database
    /// (for example [`AwaitReason::SuccessorUnrooted`]).
    Await(AwaitReason),
    /// A storage, log, or erasure-resolution anomaly prevented the release.
    Anomaly(Anomaly),
}

impl From<Anomaly> for LossReleaseRefusal {
    fn from(error: Anomaly) -> Self {
        Self::Anomaly(error)
    }
}

impl LossReleaseRefusal {
    pub fn into_anomaly(self, lost: Uuid) -> Anomaly {
        match self {
            Self::Await(reason) => await_anomaly(lost, reason),
            Self::Anomaly(error) => error,
        }
    }
}

fn await_anomaly(lost: Uuid, reason: AwaitReason) -> Anomaly {
    match reason {
        AwaitReason::SuccessorUnrooted { successor } => Anomaly::from_code(
            crate::errors::SUCCESSOR_UNROOTED,
            format!("{lost} keeps its roots until its successor {successor} registers one of its own"),
        ),
        AwaitReason::UncertifiedCoverage => Anomaly::from_code(
            crate::errors::UNCERTIFIED_COVERAGE,
            format!("{lost} keeps its roots until its durable generation range is certified"),
        ),
        other @ (AwaitReason::RetentionHeld { .. } | AwaitReason::ForkStagingActive
            | AwaitReason::LineageHoldsRemain | AwaitReason::HoldInstanceStands) => Anomaly::from_code(
            crate::errors::DISPOSAL_AWAIT,
            format!("{lost} awaits disposal precondition: {other:?}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::{DISPOSAL_AWAIT, SUCCESSOR_UNROOTED, UNCERTIFIED_COVERAGE};

    #[test]
    fn loss_refusals_preserve_the_storage_error_and_the_reason_to_wait() {
        let lost = Uuid::from_u128(1);
        let successor = Uuid::from_u128(2);
        let error = Anomaly::from_code(DISPOSAL_AWAIT, "storage refused the read");
        assert_eq!(LossReleaseRefusal::from(error.clone()).into_anomaly(lost), error);
        for (reason, code) in [
            (AwaitReason::SuccessorUnrooted { successor }, SUCCESSOR_UNROOTED),
            (AwaitReason::UncertifiedCoverage, UNCERTIFIED_COVERAGE),
            (AwaitReason::RetentionHeld { until: rtdb_value::timestamp::Timestamp(1) }, DISPOSAL_AWAIT),
            (AwaitReason::ForkStagingActive, DISPOSAL_AWAIT),
            (AwaitReason::LineageHoldsRemain, DISPOSAL_AWAIT),
            (AwaitReason::HoldInstanceStands, DISPOSAL_AWAIT),
        ] {
            assert_eq!(LossReleaseRefusal::Await(reason).into_anomaly(lost).code, code);
        }
    }
}
