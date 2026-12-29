#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod asked_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod audits;
mod domain_collection;
mod incidents;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod joins;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overlooked;
pub mod errors;
pub mod footprint;
mod passes;
mod pending_retirements;
pub mod progress;
pub mod receipt;
pub mod purge;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod searched_step;
pub mod settlement;
mod storage;
#[cfg(test)]
mod test_log;

pub use domain_collection::{CollectionParts, DomainCollection, TerminalRetentionReader};
pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, HistoryWriter, Reclamation};
pub use passes::collector::{Collector, DropOrder};
pub use passes::owed_erase::{NoPublisher, OwedErases};
pub use passes::erasure::{ArchiveVisit, DestroyFrames, EraseFollowUpDues, EraseOutcome, RewriteCondemned, audit::EraseAudit, frames::{Drive, FrameDrive, FrameStanding, FramesHeld, Standing, frame_drive_step}, frame_review_due, holders::RootHolder, images::{ImageStanding, ImagesHeld}, rewrite_due};
pub use pending_retirements::{PendingRetirements, PendingRetirementsReading};
pub use settlement::ProgressCoverage;
pub use storage::{DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use passes::erasure::{
    DEADLINE_MARGIN, data_object,
    audit::ErasureAudit,
    patch::{derived_objects, put_metadata_patch},
    plan::{ErasePlan, Unrouted},
};
