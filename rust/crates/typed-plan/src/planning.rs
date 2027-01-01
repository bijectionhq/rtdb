#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod checked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scope_admitted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod planning_step;

pub use scope_admitted::{RejectionReason, SelectionBasis};
use checked::may_list;

/// Maximum rejected alternative entries kept in one [`PlanReceipt`].
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;

/// Which operator domain produced a [`PlanReceipt`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PlanDomain {
    Scan,
    Group,
    Rank,
}

impl PlanDomain {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scan => "scan",
            Self::Group => "group",
            Self::Rank => "rank",
        }
    }
}

pub use planning_step::PhysicalStrategy;

impl PhysicalStrategy {
    pub const fn as_str(self) -> &'static str {
        planning_step::strategy_name_step(self)
    }

    /// Canonical operator domain owning this physical strategy.
    pub const fn domain(self) -> PlanDomain {
        match self {
            Self::NoAccess | Self::PrimaryKeySeek | Self::OrderedIndexSeek | Self::UnitsSeek
            | Self::PrimaryColumnarScan | Self::PartitionScan | Self::WholeTableScan => PlanDomain::Scan,
            Self::GroupIndexOnly => PlanDomain::Group,
            Self::RankVectorApproximate | Self::RankVectorExact | Self::RankSpatialRegion
            | Self::RankSpatialDistance | Self::RankTextBm25 | Self::RankFused => PlanDomain::Rank,
        }
    }

    /// Whether `self` may legally appear as a rejected alternative under `domain`.
    ///
    /// Single-table aggregate planning (`plan_scan`) legitimately spans `Scan` and
    /// `Group`: an aggregate scan that falls back to `PartitionScan`/`WholeTableScan`
    /// rejects `GroupIndexOnly`, and a covered `GroupIndexOnly` rejects
    /// `PartitionScan`/`WholeTableScan`.
    pub const fn is_rejected_compatible_with(self, domain: PlanDomain) -> bool {
        if matches!(
            (domain, self),
            (PlanDomain::Scan, Self::GroupIndexOnly)
                | (PlanDomain::Group, Self::PartitionScan | Self::WholeTableScan)
        ) {
            return true;
        }
        matches!(
            (domain, self.domain()),
            (PlanDomain::Scan, PlanDomain::Scan)
                | (PlanDomain::Group, PlanDomain::Group)
                | (PlanDomain::Rank, PlanDomain::Rank)
        )
    }
}

impl SelectionBasis {
    pub const fn as_str(self) -> &'static str {
        scope_admitted::basis_name(self)
    }
}

impl RejectionReason {
    pub const fn as_str(self) -> &'static str {
        scope_admitted::rejection_name(self)
    }
}

/// One bounded rejected physical alternative recorded for execution evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RejectedCandidate {
    pub strategy: PhysicalStrategy,
    pub reason: RejectionReason,
}

impl RejectedCandidate {
    pub const fn new(strategy: PhysicalStrategy, reason: RejectionReason) -> Self {
        Self { strategy, reason }
    }
}

/// Scope-safe physical planning receipt naming the chosen strategy,
/// selection basis, and bounded rejected alternatives.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanReceipt {
    pub domain: PlanDomain,
    pub chosen: PhysicalStrategy,
    pub basis: SelectionBasis,
    pub rejected: Vec<RejectedCandidate>,
}

impl PlanReceipt {
    pub fn new(domain: PlanDomain, chosen: PhysicalStrategy, basis: SelectionBasis) -> Self {
        Self { domain, chosen, basis, rejected: Vec::new() }
    }

    pub fn with_rejected(
        domain: PlanDomain,
        chosen: PhysicalStrategy,
        basis: SelectionBasis,
        rejected: impl IntoIterator<Item = RejectedCandidate>,
    ) -> Self {
        let mut receipt = Self::new(domain, chosen, basis);
        for candidate in rejected {
            receipt.push_rejected(candidate.strategy, candidate.reason);
        }
        receipt
    }

    pub fn push_rejected(&mut self, strategy: PhysicalStrategy, reason: RejectionReason) {
        let candidate = RejectedCandidate::new(strategy, reason);
        if planning_step::receipt_push_admitted(self.rejected.len(), self.rejected.contains(&candidate)) {
            self.rejected.push(candidate);
        }
    }

    /// Validate structural, bound, domain-compatibility, uniqueness, and non-contradiction
    /// invariants of a [`PlanReceipt`] (used by wire codecs and strict admission checks).
    pub fn is_well_formed(&self) -> bool {
        self.chosen.domain() == self.domain
            && may_list(&self.rejected, MAX_REJECTED_ALTERNATIVES, |candidate| self.may_reject(candidate), |a, b| a == b)
    }

    /// Whether an alternative fits the domain and does not contradict the choice. An ordered seek alone can be chosen over
    /// another ordered seek, by its cost or its budget.
    fn may_reject(&self, candidate: &RejectedCandidate) -> bool {
        planning_step::may_reject_candidate(
            candidate.strategy.is_rejected_compatible_with(self.domain),
            candidate.strategy == self.chosen,
            self.chosen == PhysicalStrategy::OrderedIndexSeek,
            matches!(
                candidate.reason,
                RejectionReason::HigherEstimatedCost | RejectionReason::SpeculationBudgetExhausted
            ),
        )
    }
}
