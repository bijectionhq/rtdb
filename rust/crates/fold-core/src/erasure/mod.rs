//! Pure logical-erasure values and decisions: masks, ledger marks, publication admission, and deployment
//! erasure policy. No `async`, no store, no clock, and no ports.

mod ledger_mark;
mod mask;
pub mod policy;

pub use ledger_mark::{LedgerMark, PublicationAdmission, admit_publication};
pub use mask::{EraseMark, ErasedIids, ErasedSubjects, FamilyErase, LedgerBoundary, LedgerTarget, LineageErasures, MissingPage, Slot};
pub use policy::{
    ERASE_REWRITE_BOUND, ERASE_REWRITE_THROUGHPUT, ERASE_WINDOW, ERASED_SINCE_BASIS, EraseBasis, EraseHead, EraseInflight, ErasurePolicy,
    VALID_TIME_GRAIN_MICROS,
    require_within,
};
