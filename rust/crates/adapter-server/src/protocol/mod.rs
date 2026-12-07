#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    pub use rtdb_adapter_api::cell::v1::*;
    pub use rtdb_adapter_api::data::v1::*;
}

mod anomaly;
mod database;
mod feed;
mod flight;
mod native;
mod retention;
pub mod seal_evidence;
pub(crate) mod status;
mod validate;
pub(crate) use validate::pool_watch_position;

use rtdb_tx::adapter_request::SUBMIT_ENVELOPE;

pub const APPEND_ENVELOPE: proto::AppendEnvelope = proto::AppendEnvelope {
    max_guards: SUBMIT_ENVELOPE.max_guards,
    max_mutations: SUBMIT_ENVELOPE.max_mutations,
    max_bytes: SUBMIT_ENVELOPE.max_bytes,
    max_bytes_per_operation: SUBMIT_ENVELOPE.max_bytes_per_operation,
};

pub const MAX_ROW_SELECTIONS: u32 = rtdb_log::feed_key::MAX_ROW_SELECTIONS as u32;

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
pub(crate) use flight::{WatchRequest, WatchSubscription, read_refusal_frame, verb_from_frame, watch_bytes_refusal, watch_memory, watch_session_exchange, watch_subscription_refusal};
pub use feed::{FeedPage, FeedValue, select_changes};
pub use flight::{
    Backend, ChangePoll, ChangeResponse, ChangesBackend, EraseBackend, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, PendingRowDuesResponse, PoolFeedSubscription, SuspensionRead,
    ReadStream, Row, Rows, SubmitBackend, SubmitResult, Subscription, Verb, WriterBinding, erase_exchange, exchange,
    changes_exchange, handoff_exchange, heads_exchange, hold_exchange, lifecycle_exchange, read_exchange, submit_exchange,
};
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, receipt_submit,
};
pub use retention::{FeedHoldRequest, admit_read_floor};
pub use status::{
    RefusalEffect, decode_status_refusal, effect_for, status_code, status_from_anomaly,
    status_from_external, status_from_refusal, status_with_metadata,
};
#[cfg(test)]
struct TestClock;

#[cfg(test)]
impl rtdb_budget::runtime::HostClock for TestClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}
