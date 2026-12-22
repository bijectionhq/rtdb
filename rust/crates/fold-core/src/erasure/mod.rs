//! Pure logical-erasure values and decisions: masks, ledger marks, publication admission, and deployment
//! erasure policy. No `async`, no store, no clock, and no ports.

pub mod dependency;
mod ledger_mark;
mod mask;
mod mask_step;
pub mod policy;

pub use ledger_mark::{LedgerMark, admit_publication};
pub use mask::{EraseMark, ErasedIids, ErasedSubjects, FamilyErase, LedgerBoundary, LedgerTarget, LineageErasures, MissingPage, ResolutionParts, RowBoundaries};
pub use mask_step::{EventMask, PublicationAdmission, Slot};
pub use policy::{
    ERASE_REWRITE_BOUND, ERASE_REWRITE_THROUGHPUT, ERASE_WINDOW, EraseBasis, EraseInflight, ErasurePolicy,
    VALID_TIME_GRAIN_MICROS,
    require_within,
};
