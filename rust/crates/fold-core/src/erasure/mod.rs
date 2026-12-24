//! Pure logical-erasure values and decisions: masks, ledger marks, publication admission, and deployment
//! erasure policy. No `async`, no store, no clock, and no ports.

mod closed_runs;
mod closes_step;
pub mod dependency;
mod held_step;
mod ledger_mark;
mod left_step;
mod mask;
mod mask_step;
pub mod policy;
mod posting_step;

pub use closed_runs::{ReadingPage, RunsOfUnits};
pub use closes_step::Closes;
pub use held_step::Held;
pub use ledger_mark::{LedgerMark, admit_publication};
pub use mask::{EraseMark, ErasedIids, ErasedSubjects, FamilyErase, LedgerBoundary, LedgerTarget, LeftInLedger, LineageErasures, MissingPage, ResolutionParts, RowBoundaries};
pub use mask_step::{EventMask, PublicationAdmission, Slot};
pub use policy::{
    ERASE_REWRITE_BOUND, ERASE_REWRITE_THROUGHPUT, ERASE_WINDOW, EraseBasis, EraseInflight, ErasurePolicy,
    VALID_TIME_GRAIN_MICROS,
    require_within,
};
