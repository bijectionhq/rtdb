pub(crate) mod allocation;
mod compact;
pub mod derived_lane;
mod driver;
pub mod errors;
mod failure;
mod job;
pub mod jobs;
mod key_tables;
mod merge;
pub mod online_index;
pub mod page_values;
pub mod unit_backfill;
pub mod unit_purge;

pub use derived_lane::{
    DerivedJob, DerivedLane, DerivedLaneHandle, build_derived_job, plan_derived_jobs, uncovered_records,
};
pub use driver::{CycleDriver, CycleHandle, CycleWorker};
pub use failure::{CompactionFailure, CompactionObserver, LoggingCompactionObserver};
pub use job::{
    CapRewrite, CompactionInput, CompactionJob, FORK_CAP_REWRITES_PER_PLAN, JobRank, MASK_REWRITES_PER_PLAN, RecencyMode,
    available_jobs, available_jobs_erasing, available_jobs_purging, cap_rewrite, capped_files_remain, inherited_files_remain,
    masked_files_remain, plan_compaction_jobs, plan_fork_cap_jobs, plan_mask_jobs, plan_purge_jobs,
};
pub use merge::{MergeConfig, RecencyPartition, SegmentCompactor, recency_partition};
pub use online_index::{
    ApplyOutcome, BackfillChunk, BackfillPacing, BackfillRow, BackgroundQosBudget, CutoverAttempt,
    DeltaBatch, DeltaEvent, DeltaMutationKind, EntryPrecedence, InMemoryIndexBuildStore,
    IndexBuildStore, OnlineIndexBuildReport, OnlineIndexBuilder, OnlineIndexSink, OnlineIndexSource,
    VersionedIndexTable,
};

/// Where a maintenance task reads its database: the newest partition each time it asks, or one fixed root.
pub trait SnapshotSource: Send + Sync {
    fn snapshot(&self) -> std::sync::Arc<rtdb_fold_persisted::PartitionValue>;
}

impl SnapshotSource for rtdb_fold_persisted::PartitionState {
    fn snapshot(&self) -> std::sync::Arc<rtdb_fold_persisted::PartitionValue> { self.value() }
}

/// Reading a stored file within the memory budget, as compaction reads its inputs.

fn invalid(message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_unit_store::errors::INVALID_STATE, message.to_string())
}

fn closed() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_unit_store::errors::MAINTENANCE_CLOSED, "Maintenance scope ended")
}
