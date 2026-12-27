//! Passive operators over rows the caller has already admitted.
//! These contracts grant no access to a database or snapshot.

pub mod algebra;
pub mod planning;

pub use rtdb_typed_engine::query::{AggregateMerger, MergedAggregate};

/// Memory admission for one request and for retained state across requests.
pub mod workspace {
    pub use rtdb_budget::admission::Admission;
    pub use rtdb_typed_engine::workspace::{Account, Hold, HoldAdmission, RetainedBudget, RetainedEntry};
    pub use rtdb_typed_model::workspace::{
        OPERATOR_STATE_BYTES, Workspace, checked_add_bytes, entry_bytes, field_bytes, fields_bytes,
    };
}

/// Equality joins, grouped pages and bounded windows over admitted rows.
pub mod join {
    pub use rtdb_typed_model::planning::{JoinAccess, JoinStrategy};
    pub use rtdb_typed_engine::planning::{JOIN_SCRATCH_BYTES, RightWindow, RightWindowInputs, adaptive_right_window};
    pub use rtdb_typed_engine::query::{
        equijoin::{
            Column, ComputedMeasure, Fold, JoinReduction, JoinedGroup, JoinedMeasure, MaterializedRight,
            Page, Pair, Receipt, Resume, SIDE_LIMIT, Side, composite_batch, composite_group, composite_run, page, probes,
        },
        group_page::{GroupPage, admit_group_page_plan, group_bytes, order_groups},
        join_chain::{StageStep, stages_for_steps},
    };

    /// A traversal asks its caller for each batch or run of partners.
    pub mod traversal {
        pub use rtdb_typed_engine::query::join_traversal::{
            BatchReply, JoinTraversal, RunReply, StepPartner, StepProgress, TablePartner, TraversalAction,
            TraversalPlan, TraversalStepSpec, WindowConsumer,
        };
    }

    /// Positions and prefix commitments for resuming a page.
    pub mod resumable {
        pub use rtdb_typed_engine::query::resumable::{
            OrderedGroups, PrefixChain, ResumeFallback, ResumeStrategy, RunSplitAnchor, equality,
        };
    }

    /// Ordered partitions for ranking and deduplication.
    pub mod window {
        pub use rtdb_typed_engine::query::window::{
            PartitionWindow, WindowCursor, WindowEntry, WindowOp, WindowOrder, WindowSpec, WindowedRows,
        };
    }
}

/// Seed and maintain bounded rankings from admitted pages and changes.
pub mod ranking {
    pub use rtdb_typed_model::maintained::{RankedIndexVersion, TextCorpusMode, TextQuery, TextStatistics};
    pub use rtdb_typed_engine::maintained::{
        DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS, ExactVectorCounter,
        FusedLegSpec, FusedLegSpecKind, FusedTopEntry, JoinKeyColumn, JoinedPartnerSpec, MAX_MAINTAINED_TOP_K,
        MaintainedExactTextTopK, MaintainedRankedState, RankedAnswerFingerprint, RankedChangeEvent, RankedChangePage,
        RankedCommitGroup, RankedEntry, RankedMaintenance, RankedPlanEligibility, RankedPlanKind, RankedProjection,
        RankedSeedPage, RankedSeedReadKind, RankedSeedSession, RankedSeedStep, RankedSnapshot, RankedStateSpec,
        RankedStateStep, RefillReason, SpatialLegSpec, TextLegSpec, TextTermSpec, VectorLegSpec, analyze_text_str,
        classify_ranked_maintenance, ranked_state::{INITIAL_DESCRIBE_PAGE_BYTES, INITIAL_SEED_PAGE_BYTES},
    };
}
