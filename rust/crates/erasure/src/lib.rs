#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod audits;
pub mod incidents;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overlooked;
pub mod errors;
pub mod footprint;
mod passes;
mod pending_retirements;
pub mod progress;
pub mod receipt;
pub mod settlement;
mod storage;

pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, HistoryWriter, LossReleaseRefusal, Reclamation};
pub use passes::collector::{Collector, DropOrder, NoDrops, RuledDrop, RuledDrops};
pub use passes::owed_erase::{NoPublisher, OwedErases};
pub use rtdb_reclaim::{EndedBranch, HoldRuling, OrderedHolds, kernel_step::{SuspendWriter, drop_fence_step, drop_writer_step, suspend_writer_step}};
pub use passes::erasure::{ArchiveVisit, DestroyFrames, EraseFollowUpDues, EraseOutcome, RewriteCondemned, audit::EraseAudit, census_names::{CensusEntry, standing_names}, frames::{Drive, FrameStanding, FramesHeld, Standing}, frame_review_due, holders::RootHolder, images::{ImageStanding, ImagesHeld}, rewrite_due};
pub use pending_retirements::{PendingRetirements, PendingRetirementsReading};
pub use settlement::ProgressCoverage;
pub use storage::{DeadlineCopies, DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use passes::erasure::{
    DEADLINE_MARGIN, data_object,
    audit::ErasureAudit,
    patch::{derived_objects, put_metadata_patch},
    plan::{ErasePlan, Unrouted},
};
