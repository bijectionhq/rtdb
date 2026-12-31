//! Pure logical-erasure values and decisions: masks, ledger marks, publication admission, and deployment
//! erasure policy. No `async`, no store, no clock, and no ports.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attachment_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closed_bounds;
mod closed_runs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closes_step;
pub mod dependency;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dependency_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_mark;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod left_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod left_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_compare;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_step;
mod mask;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mask_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod missed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named_walk;
pub mod policy;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod posting_step;

pub use bind_step::{ErasedIids, LedgerBoundary, LedgerTarget, RowBoundaries};
pub use closed_runs::{ReadingPage, RunsOfUnits};
pub use closes_step::Closes;
pub use held_step::Held;
pub use left_walk::LeftInLedger;
pub use ledger_mark::{LedgerMark, admit_publication};
pub use mark_step::EraseMark;
pub use mask::{ErasedSubjects, FamilyErase, LineageErasures, MissingPage, ResolutionParts};
pub use mask_step::{EventMask, PublicationAdmission, Slot};
pub use policy::{
    ERASE_REWRITE_BOUND, ERASE_REWRITE_THROUGHPUT, ERASE_WINDOW, EraseBasis, EraseInflight, ErasurePolicy,
    VALID_TIME_GRAIN_MICROS,
    require_within,
};
