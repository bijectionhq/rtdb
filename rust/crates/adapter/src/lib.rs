#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.adapter.v1.rs"));
}

mod anomaly;
mod database;
mod feed;
mod flight;
mod native;
mod retention;
pub mod seal_evidence;
mod validate;

/// The header a call bound to a serving writer epoch names it in, in decimal ([`proto::ServingScope`]).
pub const WRITER_EPOCH_HEADER: &str = "x-rtdb-writer-epoch";

pub use anomaly::anomaly_refusal;
pub use database::{DatabaseId, gone};
pub use feed::{FeedPage, FeedValue, select_changes};
pub use flight::{
    Backend, ChangePoll, ChangeResponse, ChangesBackend, EraseBackend, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome,
    ReadStream, Row, Rows, SubmitBackend, SubmitResult, Verb, WriterBinding, erase_exchange, exchange,
    changes_exchange, handoff_exchange, heads_exchange, hold_exchange, lifecycle_exchange, read_exchange, submit_exchange,
};
pub use native::{
    DataSubmitError, SubmitDecision, complete_submit, lower_data_submit, receipt_submit, resolve_submit,
};
pub use retention::{FeedHoldRequest, admit_read_floor};
pub use rtdb_fold::changes::feed::Wait as ChangeWait;
/// The selected-feed kernel's history and effects, for a backend assembling the retained touches it selects from.
pub mod feed_history {
    pub use rtdb_fold::changes::{GroupAdmission, Retained, feed::{Effect, KeyRange, Poll}};
}
