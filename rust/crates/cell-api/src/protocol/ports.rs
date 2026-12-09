//! The typed answers the adapter verbs ([`super::verbs`]) take from their ports: the bound cell routes and the bound
//! data calls. The verbs never see the transport.

use futures::stream::BoxStream;
use rtdb_session::feeds::retained_changes::feed::Poll;
use rtdb_budget::kernel::DatabaseId as KernelDatabaseId;
use rtdb_value::coord::WriterEpoch;

use crate::protocol::{DatabaseId, proto};

pub type Outcome<T> = Result<T, proto::refusal::Reason>;
pub type ReadStream = BoxStream<'static, Outcome<proto::ReadPage>>;
pub type ChangePoll = Poll<RowChangeResponse>;

/// One poll of a typed change feed.
pub enum RowChangeResponse {
    Page(proto::RowChangePage),
    /// The marker of the restore whose record is at `at`, for a cursor in `[cap, at)`.
    Restored {
        cap: u64,
        at: u64,
        cap_time_micros: Option<i64>,
    },
}

/// What an erase's status is.
#[derive(Clone, Debug, PartialEq)]
pub enum EraseStatus {
    /// Masked at `erased`; the physical purge is aimed at `target_micros` and owed by `erase_by_micros`.
    Pending { erased: proto::Cut, target_micros: i64, erase_by_micros: i64 },
    Purged(proto::PurgeReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub enum PendingRowDuesResponse {
    Page(proto::PendingRowDuesPage),
    /// A continuation cursor predated an in-place restore recorded at `at` back to `cap`.
    Restored {
        cap: u64,
        at: u64,
        cap_time_micros: Option<i64>,
    },
}

pub enum SubmitResult {
    Applied(proto::Applied),
    Validated(proto::Validated),
    RecordedRefusal {
        cut: proto::Cut,
        reason: proto::refusal::Reason,
    },
}

/// The writer an admitted submit exchange is bound to: its database, the log it appends to, and its epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterBinding {
    pub database: DatabaseId,
    pub db_log: KernelDatabaseId,
    pub epoch: WriterEpoch,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SuspensionRead {
    Running(proto::ServingScope),
    Suspended(proto::SuspensionReceipt),
}

pub type Subscription = BoxStream<'static, rtdb_value::error::Result<proto::SubscriptionEvent>>;
pub type PoolFeedSubscription = BoxStream<'static, Outcome<proto::PoolWatchPage>>;
