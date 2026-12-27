#![feature(proc_macro_hygiene)]

extern crate self as rtdb_history;

// The same two enums as the history and client crates. stand_ins.py checks both definitions.
pub mod archive {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Refusal {
        /// Fresh release authority could not be established. Retain the prior
        /// checkpoint. This carries no evidence of collection or invalidation.
        AuthorityUnavailable,
        /// The installation revoked or does not admit the selected disclosure.
        GrantRevoked,
        /// Writer tenure, selected head or erasure coverage changed.
        SourceChanged,
        /// The observation provider could not answer. Retry without advancing.
        ProviderUnavailable,
        /// Retired erasure pages are being looked up. Retry this same
        /// selection without advancing or discarding its predecessor.
        ClosurePending,
        /// Reconcile the exact transfer before retrying. It may have left custody.
        PublicationUnknown,
        InvalidHistory,
        OutsideArchive,
        Corrupt,
        Pinned,
        TooLarge,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveError {
    /// The right to release could not be established now. It says nothing about what was collected or erased.
    AuthorityUnavailable,
    /// The caller may not have this, or not any more.
    GrantRevoked,
    /// The writer, the selected image or the erasures moved. Observe again.
    SourceChanged,
    /// The source gave no answer. Repeat without advancing.
    Unavailable,
    /// Older erasures are still being looked up. Repeat the same request.
    ClosurePending,
    /// The transfer may have happened. Reconcile it before repeating.
    PublicationUnknown,
    InvalidHistory,
    /// The target or the cursor lies outside the history that is kept.
    OutsideArchive,
    Corrupt,
    Pinned,
    TooLarge,
}

#[path = "../../../rust/crates/fold-persisted/src/history/address_history/address_history_w42_step.rs"]
mod address_history_w42_step;
#[path = "../../../rust/crates/client-api/src/archive/archive_w42_step.rs"]
mod archive_w42_step;
#[path = "../../../rust/crates/cell-registers/src/records/ended/ended_w42_step.rs"]
mod ended_w42_step;
#[path = "../../../rust/crates/writer/src/pipeline/seat/seat_w42_step.rs"]
mod seat_w42_step;

#[path = "../../../rust/crates/log/src/scoped_head/scoped_head_w32_step.rs"]
mod scoped_head_w32_step;

#[path = "../../../rust/crates/log/src/scoped_head/seal_preparations/seal_preparations_step.rs"]
mod seal_preparations_step;

mod laws;

fn main() {}
