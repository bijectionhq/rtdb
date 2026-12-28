//! Typed answers from the adapter protocol's transport-free ports.

use futures::stream::BoxStream;
use rtdb_storage_encoding::coord::LogId;
use rtdb_storage_encoding::coord::{DatabaseId, Version, WriterEpoch};

use crate::protocol::proto;

pub type Outcome<T> = Result<T, proto::Reason>;
/// The answer of a port that writes. Its refusal says how far the write had come.
pub type WriteOutcome<T> = Result<T, super::status::WriteRefused>;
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

/// The status of one erase and the proof of its issuer.
#[derive(Clone, Debug, PartialEq)]
pub struct EraseAnswer {
    pub certificate: proto::ErasureCertificate,
    /// The signed births that lead from the database asked to an ancestor that issued the erase. Empty where it issued it itself.
    pub issuer_lineage: Vec<proto::ReadCutEvidence>,
}


pub enum SubmitResult {
    Applied(proto::Applied),
    Validated(proto::Validated),
    /// The key was decided at this cut and its answer is gone. Never evidence that nothing was applied.
    AnswerErased(proto::AnswerErased),
    /// Applied, with an erase whose in-flight bound this reply comes too late to certify.
    ErasedLate(proto::ErasedLate),
    Refused {
        recorded_at: Option<proto::Cut>,
        reason: proto::Reason,
        effect: super::RefusalEffect,
        /// Proves a recorded refusal.
        evidence: Option<proto::RecordedRefusalEvidence>,
        /// This exchange issued no append of the write and none can follow (`Refusal.appended_nothing`).
        appended_nothing: bool,
    },
}

impl SubmitResult {
    /// The same result, where a refusal that leaves the key open also tells whether this exchange `appended_nothing`.
    pub(crate) fn of_exchange(mut self, exchange: bool) -> Self {
        if let Self::Refused { recorded_at, effect, appended_nothing, .. } = &mut self {
            *appended_nothing = super::status::exchange_append(
                recorded_at.is_some(), *effect == super::RefusalEffect::MayHaveApplied, *appended_nothing, exchange,
            );
        }
        self
    }
}

pub struct SubmitAnswer {
    pub outcome: WriteOutcome<SubmitResult>,
    pub work: Option<rtdb_typed_model::submit::SubmitWorkReport>,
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

pub type Subscription = BoxStream<'static, Outcome<proto::SubscriptionEvent>>;
pub type PoolFeedSubscription = BoxStream<'static, Outcome<rtdb_database::delivery::cleared::Cleared<proto::PoolWatchPage>>>;
