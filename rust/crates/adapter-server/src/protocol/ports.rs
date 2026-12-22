//! Typed answers from the adapter protocol's transport-free ports.

use futures::stream::BoxStream;
use rtdb_value::coord::LogId;
use rtdb_value::coord::{DatabaseId, Version, WriterEpoch};

use crate::protocol::proto;

pub type Outcome<T> = Result<T, proto::refusal::Reason>;
pub type ReadStream = BoxStream<'static, Outcome<proto::ReadPage>>;

/// One page read of a typed change feed.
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
    /// `family_masked`: the issuer has published the mask its fork family must obey at read admission.
    Pending {
        erased: proto::Cut, target_micros: i64, erase_by_micros: i64, family_masked: bool,
        replica_unavailable: Option<proto::erase_pending::ReplicaUnavailable>,
    },
    Purged(proto::PurgeReceipt),
    Retired(proto::PurgeReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub enum PendingRowDuesResponse {
    Page(proto::PendingRowDuesPage),
    /// A resumed cursor or watermark lies inside an in-place restore's undone interval: its cap, its marker and the
    /// cap's time, or `None` for a restricted reader, to which only the discontinuity is disclosed.
    Restored(Option<(Version, Version, Option<i64>)>),
}

pub enum SubmitResult {
    Applied(proto::Applied),
    FenceNoop(proto::Applied),
    Validated(proto::Validated),
    /// The key was decided at this cut and its answer is gone. Never evidence that nothing was applied.
    AnswerErased(proto::AnswerErased),
    Refused {
        recorded_at: Option<proto::Cut>,
        reason: proto::refusal::Reason,
        site: Option<proto::SubmitSite>,
        effect: super::RefusalEffect,
        /// Proves a recorded refusal.
        evidence: Option<proto::RecordedRefusalEvidence>,
        /// This exchange issued no append of the write and none can follow (`Refusal.appended_nothing`).
        appended_nothing: bool,
    },
}

pub struct SubmitAnswer {
    pub outcome: Outcome<SubmitResult>,
    pub work: Option<rtdb_typed::submit::SubmitWorkReport>,
}

/// The writer an admitted submit exchange is bound to: its database, the log it appends to, and its epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterBinding {
    pub database: DatabaseId,
    pub db_log: LogId,
    pub epoch: WriterEpoch,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SuspensionRead {
    Running(proto::ServingScope),
    Suspended(proto::SuspensionReceipt),
}

pub type Subscription = BoxStream<'static, Outcome<(proto::SubscriptionEvent, rtdb_auth::AnswerRelease)>>;
pub type PoolFeedSubscription = BoxStream<'static, Outcome<(proto::PoolWatchPage, rtdb_auth::AnswerRelease)>>;
