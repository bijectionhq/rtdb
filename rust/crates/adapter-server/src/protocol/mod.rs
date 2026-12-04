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

    impl From<&rtdb_types::lineage::ForkFilter> for split_child::Filter {
        fn from(filter: &rtdb_types::lineage::ForkFilter) -> Self {
            use rtdb_types::lineage::ForkFilter;
            match filter {
                ForkFilter::Prefix(key) => Self::KeyPrefix(key.clone().into()),
                ForkFilter::Range { start, end } => Self::KeyRange(ByteRange {
                    start: start.clone().into(), end: end.clone().map(Into::into),
                }),
            }
        }
    }

    impl From<&split_child::Filter> for rtdb_types::lineage::ForkFilter {
        fn from(filter: &split_child::Filter) -> Self {
            match filter {
                split_child::Filter::KeyPrefix(key) => Self::Prefix(key.to_vec()),
                split_child::Filter::KeyRange(range) => Self::Range {
                    start: range.start.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()),
                },
            }
        }
    }

    impl From<&fork_request::Filter> for forked::Filter {
        fn from(filter: &fork_request::Filter) -> Self {
            match filter {
                fork_request::Filter::KeyPrefix(prefix) => Self::KeyPrefix(prefix.clone()),
                fork_request::Filter::KeyRange(range) => Self::KeyRange(range.clone()),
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
    ReadStream, Row, Rows, SubmitBackend, SubmitResult, Subscription, Verb, WriterBinding, erase_exchange, exchange,
    changes_exchange, handoff_exchange, heads_exchange, hold_exchange, lifecycle_exchange, read_exchange, submit_exchange,
};
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, receipt_submit,
};
pub use retention::{FeedHoldRequest, admit_read_floor};
#[cfg(test)]
struct TestClock;

#[cfg(test)]
impl rtdb_types::HostClock for TestClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}
