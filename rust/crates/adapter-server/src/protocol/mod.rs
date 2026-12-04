#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.adapter.v1.rs"));

    impl ServingScope {
        pub fn placed(scope: ScopeRef, pool: impl Into<String>, cell: impl Into<String>) -> Self {
            Self { r#ref: Some(scope), pool: pool.into(), cell: cell.into() }
        }
    }
}

mod anomaly;
mod database;
mod feed;
mod flight;
mod native;
mod retention;
pub mod seal_evidence;
mod validate;


/// A named position always carries Exact evidence. A head lookup can opt into either kind.
pub(crate) fn read_seal_kind(request: &proto::ReadRequest) -> Option<proto::SealKind> {
    if request.at.is_some() {
        Some(proto::SealKind::Exact)
    } else {
        request.require_cut_evidence.then(|| request.seal_evidence())
    }
}

pub use anomaly::anomaly_refusal;
pub use database::{DatabaseId, gone};
pub(crate) use flight::read_refusal_frame;
pub use feed::{FeedPage, FeedValue, select_changes};
pub use flight::{
    Backend, ChangePoll, ChangeResponse, ChangesBackend, EraseBackend, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, SuspensionRead,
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

#[cfg(test)]
struct TestClock;

#[cfg(test)]
impl rtdb_types::HostClock for TestClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}
