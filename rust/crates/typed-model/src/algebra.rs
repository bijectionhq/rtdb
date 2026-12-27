#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod algebra_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod properties;

use algebra_step::Paging;
pub use properties::{
    Approximation, Basis, Bounds, CompositionRefusal, Continuation, CursorBinding, Dependency, AccessPredicate, FastPathRefusal,
    Identity, Maintenance, Multiplicity, MultiplicityNeed, Order, OrderTerm, Properties, RankOrder, Requirements,
    ScopedMaintenanceObligations, ValidTime,
};

pub const fn continuation_of(paging: Paging) -> Continuation {
    match paging {
        Paging::Unpaged => Continuation::None,
        Paging::Forbidden => Continuation::Forbidden,
        Paging::Seek => Continuation::OrderedSeek { binding: CursorBinding::FULL, tie_broken: true },
        Paging::Recompute => Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
    }
}

impl AccessPredicate {
    pub const PUBLIC: Self = Self {
        row_filtered: false,
        clear_fields_only: true,
        row_exclusion_sensitive: false,
        expiry_enforced: false,
    };
}

impl CursorBinding {
    pub const FULL: Self = Self {
        cut: true,
        query: true,
        authority: true,
        schema: true,
        erasure_rechecked: true,
    };
}

impl Default for Requirements {
    fn default() -> Self {
        Self {
            multiplicity: MultiplicityNeed::Any,
            requires_exact: false,
            requires_clear_fields: true,
            requires_atemporal_or_fixed: false,
            requires_identity: false,
            requires_tie_broken_order: false,
            allows_row_filter: true,
            allows_row_exclusion: true,
            requires_workspace_charge: false,
        }
    }
}

impl std::fmt::Display for CompositionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Query composition refused: {self:?}")
    }
}

impl std::error::Error for CompositionRefusal {}

impl Properties {
    /// Properties of a base ordered index scan.
    pub fn index_scan(
        leading: Vec<String>,
        descending: bool,
        valid_time: ValidTime,
        access_predicate: AccessPredicate,
        paged: bool,
        logical_limit: Option<u64>,
    ) -> Self {
        let clock_bound = algebra_step::clock_bound(valid_time.requires_clock_invalidation(), access_predicate.expiry_enforced);
        let erasure_bound = access_predicate.row_exclusion_sensitive;
        let identity = match valid_time {
            ValidTime::Atemporal => Identity::FactId,
            ValidTime::FixedInstant | ValidTime::MovingPresent | ValidTime::Interval { .. } => {
                Identity::EntitySlice
            },
        };
        let continuation = continuation_of(algebra_step::read_paging(false, paged));
        Self {
            order: Order::Index { leading, descending, tie_broken_by_id: true },
            identity,
            multiplicity: Multiplicity::Unique,
            valid_time,
            access_predicate,
            dependency: Dependency::snapshot(clock_bound, erasure_bound),
            approximation: Approximation::Exact,
            continuation,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: paged,
            },
        }
    }

    /// Properties of a ranked read (text, vector, spatial, or fused).
    pub fn ranked(
        kind: RankOrder,
        approximation: Approximation,
        access_predicate: AccessPredicate,
        paged: bool,
        logical_limit: Option<u64>,
    ) -> Result<Self, CompositionRefusal> {
        if !access_predicate.clear_fields_only {
            return Err(CompositionRefusal::ScopeUnsatisfied);
        }
        // Recall-bounded approximate vector reads forbid exact continuation paging.
        if algebra_step::pages_approximately(paged, approximation.is_recall_bounded()) {
            return Err(CompositionRefusal::ApproximateNotAllowed);
        }
        let calibrated = approximation.is_recall_bounded();
        let continuation = continuation_of(algebra_step::read_paging(calibrated, paged));
        Ok(Self {
            order: Order::Rank { kind, tie_broken: true },
            identity: Identity::FactId,
            multiplicity: Multiplicity::Unique,
            valid_time: ValidTime::Atemporal,
            access_predicate,
            dependency: Dependency {
                maintenance: Maintenance::RankedLookahead { calibrated },
                clock_bound: access_predicate.expiry_enforced,
                erasure_bound: access_predicate.row_exclusion_sensitive,
            },
            approximation,
            continuation,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        })
    }

    /// Properties of a resolved temporal timeline alignment or overlap walk.
    pub const fn temporal_timeline(
        valid_time: ValidTime,
        access_predicate: AccessPredicate,
        logical_limit: Option<u64>,
    ) -> Self {
        let clock_bound = algebra_step::clock_bound(valid_time.requires_clock_invalidation(), access_predicate.expiry_enforced);
        Self {
            order: Order::ValidTime { ascending: true },
            identity: Identity::EntitySlice,
            multiplicity: Multiplicity::Unique,
            valid_time,
            access_predicate,
            dependency: Dependency::snapshot(clock_bound, access_predicate.row_exclusion_sensitive),
            approximation: Approximation::Exact,
            continuation: Continuation::None,
            bounds: Bounds {
                logical_limit,
                work_charged: true,
                workspace_charged: true,
                reply_byte_split: false,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn c01_4_counterexample_clock_and_erasure_dependencies_survive_composition() {
        let timeline = Properties::temporal_timeline(
            ValidTime::MovingPresent,
            AccessPredicate {
                row_filtered: false,
                clear_fields_only: true,
                row_exclusion_sensitive: true,
                expiry_enforced: false,
            },
            Some(256),
        );
        assert!(timeline.dependency.clock_bound);
        assert!(timeline.dependency.erasure_bound);

        // Fixed-instant-only operator rejects MovingPresent.
        assert_eq!(
            timeline.satisfies(Requirements {
                requires_atemporal_or_fixed: true,
                ..Requirements::default()
            }),
            Err(CompositionRefusal::MovingPresentNotAllowed)
        );
        // Cache without erasure recheck rejects input that is sensitive to row exclusion (F12-2).
        assert_eq!(
            timeline.satisfies(Requirements {
                allows_row_exclusion: false,
                ..Requirements::default()
            }),
            Err(CompositionRefusal::RowExclusionUnsafe)
        );
    }
}
