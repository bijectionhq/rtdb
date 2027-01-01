#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintenance_step;

pub(crate) mod allocation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carry_step;
pub mod compact;
pub mod derived_kinds;
pub mod derived_lane;
mod driver;
pub mod errors;
mod failure;
pub mod incidents;
mod job;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod job_plan_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod job_step;
pub mod jobs;
mod key_tables;
mod merge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merge_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing_step;
pub mod typed_projections;
mod unjudged_row;
pub mod unit_purge;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk;

pub use compact::cold_tier::{
    ARCHIVE_COLD_ROW_GROUP_ROWS, ColdTableProfile, ColdTarget, ColdTierPolicy,
    DEFAULT_MAX_PATCH_RATIO_BPS,
    DEFAULT_TARGET_COLD_FILE_BYTES, DEFAULT_WARM_WINDOW_MICROS, DataFormat,
    INDEXED_COLD_ROW_GROUP_ROWS, MAX_TARGET_COLD_FILE_BYTES, MIN_TARGET_COLD_FILE_BYTES,
    cold_data_key, publish_cold_manifest_offload, select_offloadable_cold_runs,
};

pub use derived_lane::{DerivedJob, build_derived_job, plan_derived_jobs, uncovered_records};
pub use driver::{CycleDriver, CycleHandle, CycleWorker};
pub use failure::{CompactionFailure, CompactionObserver, LoggingCompactionObserver, LateJob, late_publication, Refused, RefusedFile, RefusedGraduation, RefusedJob, RefusedTable, UnbuiltSection, RemovalBehind, RemovalState, StarvedJob, UnaccountedFile};
pub use job::{
    CapRewrite, CompactionInput, CompactionJob, FORK_CAP_REWRITES_PER_PLAN, JobRank,
    RECEIPT_RECLAMATION_REWRITES_PER_PLAN, RecencyMode, available_jobs, available_jobs_erasing, available_jobs_purging,
    cap_rewrite, plan_compaction_jobs,
    plan_fork_cap_jobs, plan_purge_jobs, plan_receipt_reclamation_jobs,
};
pub use merge::{FULL_MERGE_BYTES, MergeConfig, RecencyPartition, SegmentCompactor, recency_partition};

/// Where a maintenance task reads its database: the newest partition each time it asks, or one fixed root.
pub trait SnapshotSource: Send + Sync {
    fn snapshot(&self) -> std::sync::Arc<rtdb_fold_persisted::PartitionValue>;
}

impl SnapshotSource for rtdb_fold_persisted::PartitionState {
    fn snapshot(&self) -> std::sync::Arc<rtdb_fold_persisted::PartitionValue> { self.value() }
}

use rtdb_unit_contract::errors::{INVALID_STATE, MAINTENANCE_CLOSED};
use rtdb_value::error::{Anomaly, Code};

fn anomaly(notice: maintenance_step::Notice<Code, String>) -> Anomaly {
    match notice {
        maintenance_step::Notice::Invalid(code, detail) => Anomaly::from_code(code, detail),
        maintenance_step::Notice::Closed(code) => Anomaly::from_code(code, "Maintenance scope ended"),
    }
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    anomaly(maintenance_step::invalid_report(message.to_string(), INVALID_STATE, MAINTENANCE_CLOSED))
}

/// Refuses to go on once the scope of the work has ended.
fn unless_closed(cancellation: &tokio_util::sync::CancellationToken) -> rtdb_value::error::Result<()> {
    if cancellation.is_cancelled() { Err(closed()) } else { Ok(()) }
}

fn closed() -> Anomaly {
    anomaly(maintenance_step::closed_report(INVALID_STATE, MAINTENANCE_CLOSED))
}
