//! The ports the adapter verbs ([`super::verbs`]) drive: one backend trait per verb family, and the typed answers they
//! return. The gRPC services bind each port to an admitted call; the verbs never see the transport.

use std::sync::Arc;

use bytes::Bytes;
use futures::stream::BoxStream;
use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
use rtdb_budget::kernel::DatabaseId as KernelDatabaseId;
use rtdb_value::coord::WriterEpoch;

use crate::protocol::{DatabaseId, FeedHoldRequest, proto};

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

/// Ordered Submit on one authenticated database route.
/// One resolver request evaluates the exact time, retry key, guards, branch and mutations.
/// Applied means durable and applied. Validated answers at the confirmed cut.
/// Unavailable leaves the outcome unknown.
#[async_trait::async_trait]
pub trait SubmitBackend: Send + Sync + 'static {
    /// Capture the writer for the authenticated submit exchange at admission.
    fn bind_writer(&self) -> Outcome<WriterBinding>;

    /// Confirm this binding at the ordered append. A superseded writer returns Fenced.
    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        wire_bytes: usize,
    ) -> Outcome<SubmitResult>;
}

/// The status of an erase a typed submit recorded, on one authenticated database route.
#[async_trait::async_trait]
pub trait EraseBackend: Send + Sync + 'static {
    /// Whether the erase the id names is purged, and its purge receipt. A malformed id is refused InvalidRequest, and one
    /// naming a position not yet applied NoDecision.
    async fn erase_status(&self, request: proto::EraseStatusRequest) -> Outcome<EraseStatus>;
}

/// Feed holds on one authenticated database route.
#[async_trait::async_trait]
pub trait HoldBackend: Send + Sync + 'static {
    /// Admit the requested log, record the feed hold, and return its applied cut, which follows the cursor.
    /// The hold expires once the folded keeper-witnessed lower bound reaches its `until`.
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut>;

    /// Release the caller's hold in the admitted database. An absent hold succeeds.
    async fn unhold(&self, hold_id: u64) -> Outcome<()>;
}

/// The writer handoff on one authenticated database route, through the epoch-fenced writer port.
#[async_trait::async_trait]
pub trait HandoffBackend: Send + Sync + 'static {
    /// Return the ordered operation's authenticated predecessor epoch and committed handoff.
    /// Resolve an omitted epoch against that predecessor and claim its successor.
    async fn handoff(&self, request: proto::HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)>;
}

#[derive(Clone, Debug, PartialEq)]
pub enum SuspensionRead {
    Running(proto::ServingScope),
    Suspended(proto::SuspensionReceipt),
}

pub type Subscription = BoxStream<'static, rtdb_value::error::Result<proto::SubscriptionEvent>>;
pub type PoolFeedSubscription = BoxStream<'static, Outcome<proto::PoolWatchPage>>;

/// The selected change feed on one authenticated database route.
#[async_trait::async_trait]
pub trait ChangesBackend: Send + Sync + 'static {
    fn monotonic(&self) -> &dyn rtdb_effects::Monotonic;

    /// Poll one authorized snapshot with the selected-feed kernel.
    /// A cursor before a restore's cap pages through the cap and no further; a cursor in `[cap, at)` returns its
    /// marker and never a page. `rtdb_fold_persisted::history::DbHead::feed_restore` decides which over the snapshot's fold.
    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: Wait,
    ) -> Outcome<ChangePoll>;
    /// Observe an applied position strictly above observed, including one reached before this call.
    async fn wait_for_changes(&self, request: &proto::ChangesRequest, observed: u64)
    -> Outcome<()>;
}

