use std::sync::{Arc, Weak};

use rtdb_database::read_files::DatabaseFiles;
use rtdb_database::held_read::HeldRead;
use rtdb_keys::claims::Claim;
use rtdb_query::{DatabaseSnapshot, HeldJudgement};
use rtdb_value::labels::ReaderScope;
use rtdb_database::read_capture::{DatabaseCapture, ReadCut};
use rtdb_database::{read_progress::InflightBasis, serving::ServingAttachment};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

/// A session's read of one database held across its statements: the cell's admitted read, from which each statement
/// opens the stored tables it scans (Pass J §3.1).
pub struct LogQueryCapture<A> {
    pub attachment: Weak<A>,
    pub read: HeldRead,
}

impl<A> std::fmt::Debug for LogQueryCapture<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogQueryCapture").field("cut", &self.read.cut()).finish_non_exhaustive()
    }
}

/// A serving read the cell admitted for one request's statements: the admitted read, the cut the reply names
/// (projected for a label-scoped reader), the claim a tracked read sealed and the reader scope placed from auth
/// admission. Its statements open their own tables ([`DatabaseSnapshot::admitted`]).
pub struct AdmittedQuery {
    pub read: HeldRead,
    pub cut: ReadCut,
    pub claim: Option<Claim>,
    /// The explicit reader scope placed from auth admission; unrestricted reads carry `ReaderScope::Unrestricted`.
    pub reader_scope: ReaderScope,
}

impl AdmittedQuery {
    /// An unscoped read at the admitted read's own cut.
    pub fn unscoped(read: HeldRead, claim: Option<Claim>) -> Self {
        let cut = read.cut();
        Self { read, cut, claim, reader_scope: ReaderScope::Unrestricted }
    }
}

/// The engine's database over an admitted read, whose statements each open the tables they scan.
pub fn admitted_snapshot(read: HeldRead, storage: &DatabaseFiles) -> Result<DatabaseSnapshot> {
    DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(storage.engine_files()), rtdb_query::open_source)
}

/// A read inside a read-write transaction: the snapshot its first statement read, with its own writes so far, as the
/// overlaid capture of its one database (Pass J §3.1).
pub struct TransactionCapture<A> {
    pub(crate) attachment: Weak<A>,
    pub(crate) capture: DatabaseCapture,
    pub(crate) claim_reads: Arc<rtdb_domain::claim::ClaimReads>,
}

impl<A> std::fmt::Debug for TransactionCapture<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransactionCapture").field("cut", &self.capture.cut()).finish_non_exhaustive()
    }
}

/// The read an open transaction keeps while its client asks for nothing. It holds rows an erase may have removed since,
/// so its session judges it again whenever it is due and fails the transaction once it is refused.
pub(crate) struct HeldTransactionRead<A> {
    attachment: Weak<A>,
    inflight: InflightBasis,
    judgement: HeldJudgement,
}

impl<A: ServingAttachment> HeldTransactionRead<A> {
    /// `judgement` began before the read was captured under `inflight`.
    pub(crate) fn new(attachment: Weak<A>, inflight: InflightBasis, judgement: HeldJudgement) -> Self {
        Self { attachment, inflight, judgement }
    }

    pub(crate) fn judged_until(&self) -> logkeeper_contract::effects::Tick { self.judgement.next() }

    /// An error says that the transaction must let its read go now.
    pub(crate) async fn judge(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(
            crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction"))?;
        self.judgement.judge(async {
            attachment.placed().check_erased_since(&self.inflight, cancellation).await.map(drop)
        }).await
    }
}

pub enum QueryCapture<A> {
    Log(Arc<LogQueryCapture<A>>),
    Transaction(Arc<TransactionCapture<A>>),
}

impl<A> QueryCapture<A> {
    pub fn is_log(&self) -> bool { matches!(self, Self::Log(_)) }

    /// The cut that the read answers at.
    pub fn cut(&self) -> ReadCut {
        match self {
            Self::Log(log) => log.read.cut(),
            Self::Transaction(tx) => tx.capture.cut(),
        }
    }

    /// The clock floor of a held read: its cut's system time.
    pub fn clock_floor(&self) -> Option<rtdb_value::instant_text::Instant> {
        match self {
            Self::Log(db_log) => db_log.read.cut().recorded_time.map(Into::into),
            Self::Transaction(_) => None,
        }
    }

    /// The claim recorder of an open read-write transaction's reads.
    pub fn claim_reads(&self) -> Option<&Arc<rtdb_domain::claim::ClaimReads>> {
        match self {
            Self::Log(_) => None,
            Self::Transaction(tx) => Some(&tx.claim_reads),
        }
    }
}

impl<A> Clone for QueryCapture<A> {
    fn clone(&self) -> Self {
        match self {
            Self::Log(read) => Self::Log(Arc::clone(read)),
            Self::Transaction(read) => Self::Transaction(Arc::clone(read)),
        }
    }
}

impl<A> std::fmt::Debug for QueryCapture<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Log(read) => f.debug_tuple("Log").field(read).finish(),
            Self::Transaction(read) => f.debug_tuple("Transaction").field(read).finish(),
        }
    }
}

impl<A> PartialEq for QueryCapture<A> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Log(left), Self::Log(right)) => Arc::ptr_eq(left, right),
            (Self::Transaction(left), Self::Transaction(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl<A> Eq for QueryCapture<A> {}
