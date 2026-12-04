mod artefact;
mod collection_metrics;
mod driver;
mod entity_history;
mod erase_mask;
mod failure;
pub mod gc;
mod job;
pub mod jobs;
mod merge;
mod publication;
pub mod rewrite;
pub mod storage_requests;
mod table_history;

pub use artefact::{ArtefactBuilder, ArtefactSource, wants, ArtefactDatabase, ArtefactDefinition, ArtefactKind, ArtefactDriver, ArtefactHandle, ArtefactJob, ArtefactPublisher, available_artefact_jobs, retired_artefacts, stray_artefacts};
pub use table_history::{HistoryCoverage, HistoryRead, HistoryRow, HistoryVisitor, TableHistorySource};
pub use driver::{CompactionDriver, CompactionHandle, CompactionExecutor, CycleDriver, CycleHandle, CycleWorker};
pub use entity_history::EntityHistoryArtefacts;
pub use failure::{CompactionFailure, CompactionObserver, LoggingCompactionObserver};
pub use gc::CollectionObserver;
pub use collection_metrics::CollectionMetrics;
pub use erase_mask::{EraseMask, Erased, ErasedSource, MaskCursor, NoErasures, ScopedErase};
pub use job::{
    CapRewrite, CompactionInput, CompactionJob, ERASURE_REWRITES_PER_PLAN, FORK_CAP_REWRITES_PER_PLAN, JobRank, RecencyMode,
    available_jobs, available_jobs_erasing, cap_rewrite, capped_files_remain, successor_job, Replacement, SuccessorJob,
};
pub use merge::allocation::{AllocatedTrieFiles, TrieFileInput, allocate_trie_files};
pub use merge::{MergeConfig, RecencyPartition, SegmentCompactor, recency_partition};
pub use publication::{CatalogSource, CompactionPublisher, SnapshotSource, TableRetirements};

/// Reading a stored file within the memory budget, as compaction reads its inputs.
pub mod input { pub use crate::merge::{download, open_input, read_page}; }

fn invalid(message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect("rtdb.maintenance/invalid-state", message.to_string())
}

fn closed() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::fault("rtdb.maintenance/closed", "Maintenance scope ended")
}
