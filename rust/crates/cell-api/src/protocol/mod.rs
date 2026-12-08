#![forbid(unsafe_code)]

//! The RTDB adapter protocol: transport-free verbs (`verbs`) and their Flight transport.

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
pub mod verbs;
pub mod typed_rows;
pub mod typed_wire;
pub mod seal_evidence;
pub mod status;
pub(crate) mod validate;
pub(crate) use validate::pool_watch_position;

use rtdb_tx::adapter_request::SUBMIT_ENVELOPE;

pub const APPEND_ENVELOPE: proto::AppendEnvelope = proto::AppendEnvelope {
    max_guards: SUBMIT_ENVELOPE.max_guards,
    max_mutations: SUBMIT_ENVELOPE.max_mutations,
    max_bytes: SUBMIT_ENVELOPE.max_bytes,
    max_bytes_per_operation: SUBMIT_ENVELOPE.max_bytes_per_operation,
};

/// A named position always carries Exact evidence. A head lookup can opt into either kind.
pub fn read_seal_kind(request: &proto::ReadRequest) -> Option<proto::SealKind> {
    if request.at.is_some() {
        Some(proto::SealKind::Exact)
    } else {
        request.require_cut_evidence.then(|| request.seal_evidence())
    }
}

pub use anomaly::anomaly_refusal;
pub use database::{DatabaseId, gone};
pub use flight::{read_refusal_frame, verb_from_frame, watch_session_exchange};
pub use verbs::{WatchRequest, WatchSubscription, watch_bytes_refusal, watch_memory, watch_subscription_refusal};
pub use flight::{
    Backend, ChangePoll, ChangesBackend, EraseBackend, EraseStatus, RowChangeResponse, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, PendingRowDuesResponse, PoolFeedSubscription, SuspensionRead,
    ReadStream, Row, Rows, SubmitBackend, SubmitResult, Subscription, Verb, WriterBinding, erase_status_exchange, exchange,
    changes_exchange, handoff_exchange, heads_exchange, hold_exchange, lifecycle_exchange, read_exchange, submit_exchange,
};
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, lower_submit_branches, receipt_submit,
};
pub use retention::{FeedHoldRequest, admit_read_floor};
pub use status::{
    RefusalEffect, decode_status_refusal, effect_for, status_code, status_from_anomaly,
    status_from_external, status_from_refusal, status_with_metadata,
};
#[cfg(test)]
pub(crate) struct TestClock;

#[cfg(test)]
impl rtdb_effects::Monotonic for TestClock {
    fn now(&self) -> rtdb_effects::Tick { rtdb_effects::Tick::from_tokio(tokio::time::Instant::now()) }
    fn sleep_until(&self, deadline: rtdb_effects::Tick) -> rtdb_effects::Pause<'_> {
        Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
    }
    fn yield_now(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}

#[cfg(test)]
impl rtdb_effects::WallClock for TestClock {
    fn now(&self) -> rtdb_effects::WallTime { rtdb_effects::WallTime::from_system_time(std::time::SystemTime::now()) }
}
