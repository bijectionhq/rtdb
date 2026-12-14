//! Passive admission rules shared by typed and SQL index declarations.

use serde::{Deserialize, Serialize};

/// Whether a preparation is before its exclusive deadline in history time.
pub fn stage_live_at(decision_time: i64, expires_at_micros: i64) -> bool {
    decision_time < expires_at_micros
}

/// The label and exclusive deadline supplied when preparing an index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageLease {
    pub owner: Vec<u8>,
    pub expires_at_micros: i64,
}

impl StageLease {
    pub const MAX_OWNER_BYTES: usize = 64;

    pub fn valid_at(&self, now_micros: i64) -> bool {
        self.owner.len() <= Self::MAX_OWNER_BYTES && stage_live_at(now_micros, self.expires_at_micros)
    }
}

/// Counts observed for a projection at the caller's selected cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionCoverage {
    pub held: u64,
    pub missing: u64,
    pub owners: u32,
}

impl SectionCoverage {
    pub fn complete(self) -> bool { self.owners > 0 && self.missing == 0 }
}

/// The preparation admitted by the dialect's ordered declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Preparation {
    MatchingLiveStage,
    TypedEvolutionWithoutStage,
    SqlDeclarationWithoutStage,
}

impl Preparation {
    pub fn allows_activation(self, coverage: SectionCoverage) -> bool {
        coverage.complete() && match self {
            Self::MatchingLiveStage => true,
            Self::TypedEvolutionWithoutStage => false,
            Self::SqlDeclarationWithoutStage => coverage.held == 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preparation_deadline_is_exclusive_for_every_valid_label_length() {
        for size in [0, 1, StageLease::MAX_OWNER_BYTES] {
            let lease = StageLease { owner: vec![1; size], expires_at_micros: 100 };
            assert!(lease.valid_at(99));
            assert!(!lease.valid_at(100));
            assert!(!lease.valid_at(101));
        }
        let oversized = StageLease { owner: vec![1; StageLease::MAX_OWNER_BYTES + 1], expires_at_micros: 100 };
        assert!(!oversized.valid_at(99));
        assert!(!stage_live_at(i64::MIN, i64::MIN));
        assert!(stage_live_at(i64::MAX - 1, i64::MAX));
    }

    #[test]
    fn activation_preserves_the_typed_stage_requirement_and_sql_direct_path() {
        let empty = SectionCoverage { held: 0, missing: 0, owners: 1 };
        let held = SectionCoverage { held: 1, ..empty };
        let missing = SectionCoverage { missing: 1, ..empty };
        let unanswered = SectionCoverage { owners: 0, ..empty };

        assert!(Preparation::MatchingLiveStage.allows_activation(held));
        assert!(!Preparation::TypedEvolutionWithoutStage.allows_activation(empty));
        assert!(Preparation::SqlDeclarationWithoutStage.allows_activation(empty));
        assert!(!Preparation::SqlDeclarationWithoutStage.allows_activation(held));
        for coverage in [missing, unanswered] {
            assert!(!Preparation::MatchingLiveStage.allows_activation(coverage));
            assert!(!Preparation::TypedEvolutionWithoutStage.allows_activation(coverage));
            assert!(!Preparation::SqlDeclarationWithoutStage.allows_activation(coverage));
        }
    }
}
