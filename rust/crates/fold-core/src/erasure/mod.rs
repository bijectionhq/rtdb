//! Pure logical-erasure values and decisions: masks, erase predicates, ledger marks, publication
//! admission, and deployment erasure policy. No `async`, no store, no clock, and no ports.

mod ledger_mark;
mod mask;
pub mod policy;
pub mod predicate;

pub use ledger_mark::{LedgerMark, PublicationAdmission, admit_publication};
pub use mask::{EraseMark, ErasedIids, ErasedSubjects, LineageErasures, MissingPage, Slot};
pub use policy::{
    ERASE_REWRITE_BOUND, ERASED_SINCE_BASIS, EraseBasis, EraseHead, EraseInflight, ErasurePolicy,
    INVALID_ERASE_INFLIGHT, LEGAL_ERASURE_BOUND, PURGE_TARGET, VALID_TIME_GRAIN_MICROS, legal_erase_by, purge_target,
    require_within,
};
pub use predicate::{ErasePredicate, PredicateErase, ReadResolve, Resolutions, Resolver, key_id, request_digest};
