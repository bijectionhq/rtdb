pub(crate) mod allocation;
mod artefact;
mod compact;
mod driver;
mod entity_history;
mod erase_mask;
mod failure;
pub mod gc;
mod job;
pub mod jobs;
mod key_tables;
mod merge;
pub mod page_values;
mod publication;
pub mod rewrite;

pub use artefact::{ArtefactDriver, ArtefactHandle, available_artefact_jobs, retired_artefacts, stray_artefacts};
pub use driver::{CompactionDriver, CompactionHandle, CompactionExecutor, CycleDriver, CycleHandle, CycleWorker};
pub use entity_history::EntityHistoryPublication;
pub use failure::{CompactionFailure, CompactionObserver, LoggingCompactionObserver};
pub use gc::CollectionObserver;
pub use erase_mask::{EraseMask, MaskCursor, ScopedErase};
pub use job::{
    CapRewrite, CompactionInput, CompactionJob, FORK_CAP_REWRITES_PER_PLAN, JobRank, RecencyMode,
    available_jobs, available_jobs_erasing, cap_rewrite, capped_files_remain, inherited_files_remain,
    plan_compaction_jobs, plan_fork_cap_jobs,
};
pub use merge::{MergeConfig, RecencyPartition, SegmentCompactor, recency_partition};
pub use publication::{CatalogSource, CompactionPublisher};

/// Reading a stored file within the memory budget, as compaction reads its inputs.

fn invalid(message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect("rtdb.maintenance/invalid-state", message.to_string())
}

fn closed() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::fault("rtdb.maintenance/closed", "Maintenance scope ended")
}
