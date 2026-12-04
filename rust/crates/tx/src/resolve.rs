//! The writer's port to resolution: the one boundary at which a logged input and a read become a decision.

use async_trait::async_trait;
use rtdb_index::read::Read;
use rtdb_types::{Anomaly, Result, SourcePosition, Timestamp, TransactionKey, TxId, kernel::Pos};
use rtdb_format::PlacedAttempt;

use crate::system_time::{TimeReq, assign, time_refusal};
use crate::source_failure::SourceFailure;
use crate::writer::{TransactionWriter, WriterPublication};
use crate::resolved_tx::ResolvedTx;
use crate::source::SourceTransaction;

pub trait TransactionAuthorization: Send + Sync {
    /// Rejects an absent principal or a principal without the reference superuser authority.
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> Result<()>;
}

/// A pending write that can retain a prepared submission plan until resolution.
pub trait ScheduledWrite: From<crate::TxOp> + Send + Sync + 'static {
    fn operation(&self) -> &crate::TxOp;
    fn into_operation(self) -> crate::TxOp;
    /// Coalesces consecutive equal SQL texts while preserving positional argument order.
    fn append_sql(&mut self, next: Self) -> Result<Option<Self>>;
}

/// Resolves one transaction in sequence, on the leader.
///
/// A decision reads only the request, so the same request decides the same way wherever it runs.
#[async_trait]
pub trait Resolve: Send + Sync {
    async fn resolve(&self, request: ResolveRequest<'_>) -> std::result::Result<ResolveOutcome, SourceFailure>;

    /// The receipt clock installed by `head`, read from `applied`, whose basis is `head`.
    async fn head_receipt_time(&self, applied: Read, head: TransactionKey) -> Result<Option<Timestamp>>;
}

pub struct ResolveRequest<'a> {
    /// The durable state with every staged transaction ahead of this one, whose basis is the predecessor's head.
    pub read: Read,
    /// The log position reserved for the transaction, which is its transaction id.
    pub at: Pos,
    pub predecessor: PredecessorHead,
    pub input: ResolveInput<'a>,
}

/// What a resolution reads of the writer's resolved head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PredecessorHead {
    pub head: Option<TransactionKey>,
    /// `None` until the head's receipt clock is read; then the receipt time it installed, if any.
    pub receipt_time: Option<Option<Timestamp>>,
    /// Whether staged transactions sit between the durable snapshot and the head.
    pub staged: bool,
    pub system_time_lead_micros: u64,
}

impl PredecessorHead {
    pub fn previous_system_time(&self) -> Option<i64> { self.head.map(|key| key.system_time.0) }

    pub fn latest_receipt_time(&self) -> Option<Timestamp> { self.receipt_time.flatten() }

    /// The system time a transaction observed at `observed` takes after this head.
    pub fn smooth(&self, observed: Timestamp) -> Result<Timestamp> {
        assign(None, self.previous_system_time(), TimeReq::Observed(observed.0))
            .map(Timestamp)
            .map_err(time_refusal)
    }
}

pub enum ResolveInput<'a> {
    /// A source transaction read at `position` and appended at `log_time`.
    Source {
        position: SourcePosition,
        log_time: Timestamp,
        request: SourceTransaction,
        writer: Option<WriterPublication<'a>>,
    },
    /// A source record that aborts with `reason` without resolving its operations; a fenced one retires nothing.
    SourceAbort {
        position: SourcePosition,
        log_time: Timestamp,
        attempt: Option<PlacedAttempt>,
        reason: Anomaly,
        fenced: bool,
    },
    /// A transaction `writer` writes into the open transaction, observed at `now`.
    External {
        position: SourcePosition,
        now: Timestamp,
        system_time: Option<Timestamp>,
        token: Option<Vec<u8>>,
        writer: &'a mut dyn TransactionWriter,
    },
}

pub struct ResolveOutcome {
    pub resolved: ResolvedTx,
    pub receipt_time: Timestamp,
}

pub fn tx_id(at: Pos) -> Result<TxId> { i64::try_from(at.0).map(TxId).map_err(|_| crate::overflow()) }
