#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.adapter.v1.rs"));

    impl ServingScope {
        pub fn placed(scope: ScopeRef, pool: impl Into<String>, cell: impl Into<String>) -> Self {
            Self { r#ref: Some(scope), pool: pool.into(), cell: cell.into() }
        }
    }

    impl From<&seal_terminal_request::Cause> for terminal_sealed::Cause {
        fn from(cause: &seal_terminal_request::Cause) -> Self {
            match cause {
                seal_terminal_request::Cause::SuccessorDatabaseId(id) => Self::SuccessorDatabaseId(id.clone()),
                seal_terminal_request::Cause::Split(split) => Self::Split(split.clone()),
            }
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
pub(crate) mod status;
mod validate;
pub(crate) use validate::pool_watch_position;

use logkeeper_contract::MAX_APPEND_RECORDS;
use logkeeper_proto::kwire::MAX_FRAME_BYTES;
use store::persistence::derive_work::{DERIVE_WORK, ENTRY_WORK, MAX_ORDERED_DERIVE_WORK};

const FRAME_INPUT_BYTES: usize = MAX_FRAME_BYTES / 4;
const DERIVE_FIXED_WORK: u64 = MAX_APPEND_RECORDS as u64 * (DERIVE_WORK + 4 * ENTRY_WORK);
const DERIVE_INPUT_BYTES: usize = ((MAX_ORDERED_DERIVE_WORK - DERIVE_FIXED_WORK) / 4) as usize;
const MAX_SUBMIT_BYTES: usize = if FRAME_INPUT_BYTES < DERIVE_INPUT_BYTES {
    FRAME_INPUT_BYTES
} else {
    DERIVE_INPUT_BYTES
};

pub const APPEND_ENVELOPE: proto::AppendEnvelope = proto::AppendEnvelope {
    max_guards: (MAX_APPEND_RECORDS / 2) as u32,
    max_mutations: (MAX_APPEND_RECORDS - MAX_APPEND_RECORDS / 2) as u32,
    max_bytes: MAX_SUBMIT_BYTES as u32,
    max_bytes_per_operation: (MAX_SUBMIT_BYTES / 2) as u32,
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
pub(crate) use flight::{WatchRequest, WatchSubscription, read_refusal_frame, watch_bytes_refusal, watch_memory, watch_session_exchange, watch_subscription_refusal};
pub use feed::{FeedPage, FeedValue, select_changes};
pub use flight::{
    Backend, ChangePoll, ChangeResponse, ChangesBackend, EraseBackend, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, PendingRowDuesResponse, PoolFeedSubscription, SuspensionRead,
    ReadStream, Row, Rows, SubmitBackend, SubmitResult, Subscription, Verb, WriterBinding, erase_exchange, exchange,
    changes_exchange, handoff_exchange, heads_exchange, hold_exchange, lifecycle_exchange, read_exchange, submit_exchange,
};
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, receipt_submit, refuse_anchored,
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
