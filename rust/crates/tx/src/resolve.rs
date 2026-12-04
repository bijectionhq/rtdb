//! The writer's port to resolution: the one boundary at which a logged input and a snapshot become a decision.
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_format::generated::xtdb::log::proto::resolved_tx::DbOp;
use rtdb_index::Snapshot;
use rtdb_types::{Anomaly, Result, SourcePosition, Timestamp, TransactionKey, kernel::Pos};
use rtdb_format::PlacedAttempt;

use crate::system_time::{TimeReq, assign, time_refusal};
use crate::source_failure::SourceFailure;
use crate::writer::{TransactionWriter, WriterPublication};
use crate::{ResolvedTx, SourceTransaction};

/// Resolves one transaction in sequence, on the leader.
///
/// A decision reads only the request, so the same request decides the same way wherever it runs.
#[async_trait]
pub trait Resolve: Send + Sync {
    async fn resolve(&self, request: ResolveRequest<'_>) -> std::result::Result<ResolveOutcome, SourceFailure>;

    /// The receipt clock installed by `head`, read from `applied`, the snapshot whose basis is `head`.
    async fn head_receipt_time(&self, applied: Snapshot, head: TransactionKey) -> Result<Option<Timestamp>>;
}

pub struct ResolveRequest<'a> {
    /// The durable snapshot with every staged transaction ahead of this one, whose basis is the predecessor's head.
    pub snapshot: Snapshot,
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
        classic_authority: Option<&'a rtdb_index::fold_meta::FoldMeta>,
    },
    /// A source record that aborts with `reason` without resolving its operations; a fenced one retires nothing.
    SourceAbort {
        position: SourcePosition,
        log_time: Timestamp,
        attempt: Option<PlacedAttempt>,
        reason: Anomaly,
        fenced: bool,
    },
    /// A database operation whose admission the node decided as `verdict`.
    DbOp {
        position: SourcePosition,
        log_time: Timestamp,
        operation: DbOp,
        verdict: Result<()>,
    },
    /// A transaction `writer` writes into the open transaction, observed at `now`.
    External {
        position: SourcePosition,
        now: Timestamp,
        system_time: Option<Timestamp>,
        token: Option<Vec<u8>>,
        writer: &'a mut dyn TransactionWriter,
    },
    /// The funded refusal of an interactive commit whose resolution was skipped or ran out of its budget.
    InteractiveRefusal {
        position: SourcePosition,
        log_time: Timestamp,
        previous_receipt: Option<Timestamp>,
        error: Anomaly,
        funding: Arc<MemoryBudget>,
    },
}

pub struct ResolveOutcome {
    pub resolved: ResolvedTx,
    pub receipt_time: Timestamp,
}
