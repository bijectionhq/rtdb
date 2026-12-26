#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capture_step;
mod kind;
use capture_step::{Change, Watched, asks_anew, cleared, is_stopped};
pub use kind::QueryCapture;

use std::{pin::pin, sync::{Arc, Weak}};

use futures::{StreamExt, future::select, stream::FuturesUnordered};
use rtdb_database::read_files::DatabaseFiles;
use rtdb_database::held_read::HeldRead;
use rtdb_keys::claims::Claim;
use rtdb_query::{DatabaseSnapshot, HeldJudgement};
use rtdb_domain::claim::ClaimReads;
use rtdb_value::labels::ReaderScope;
use rtdb_database::read_capture::{DatabaseCapture, ReadCut};
use rtdb_database::{read_progress::InflightBasis, serving::ServingAttachment};
use bijection_effects::Monotonic;
use parking_lot::Mutex;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use crate::{StatementRead, node_runtime::Database, restart::Snapshot};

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

/// The engine's database over an admitted read, whose statements each open the tables they scan.
pub async fn admitted_snapshot(read: HeldRead, storage: &DatabaseFiles) -> Result<DatabaseSnapshot> {
    DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(storage.engine_files()), rtdb_query::open_source)?.with_definitions().await
}

/// A read inside a read-write transaction: the snapshot its first statement read, with its own writes so far, as the
/// overlaid capture of its one database (Pass J §3.1).
pub struct TransactionCapture<A> {
    pub(crate) attachment: Weak<A>,
    pub(crate) capture: DatabaseCapture,
    pub(crate) claim_reads: Arc<ClaimReads>,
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

    pub(crate) fn judged_until(&self) -> bijection_effects::Tick { self.judgement.next() }

    /// An error says that the transaction must let its read go now.
    pub(crate) async fn judge(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(
            crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction"))?;
        self.judgement.judge(async {
            attachment.placed().check_erased_since(&self.inflight, cancellation).await.map(drop)
        }).await
    }
}

/// Where a transport finds the read of a session's open transaction while a statement of the session runs. The transaction
/// owns the read. This names it, with the work to stop when the read must go before the statement ends.
#[derive(Clone)]
pub struct HeldWatch {
    watched: Arc<Mutex<Watched<Weak<HeldTransactionRead<Database>>, CancellationToken>>>,
    monotonic: Arc<dyn Monotonic>,
    cancellation: CancellationToken,
}

impl HeldWatch {
    pub(crate) fn new(monotonic: Arc<dyn Monotonic>, cancellation: CancellationToken) -> Self {
        Self { watched: Arc::new(Mutex::new(cleared(Weak::new()))), monotonic, cancellation }
    }

    pub(crate) fn keeps(&self, held: &Arc<HeldTransactionRead<Database>>) { self.watched.lock().held = Arc::downgrade(held); }

    pub(crate) fn runs(&self, work: CancellationToken) {
        let mut watched = self.watched.lock();
        watched.work = Some(work);
        watched.stopped = is_stopped(watched.stopped, Change::Begin);
    }

    /// The writer judges what it commits.
    pub(crate) fn submits(&self) { *self.watched.lock() = cleared(Weak::new()); }

    fn held(&self) -> Option<Arc<HeldTransactionRead<Database>>> { self.watched.lock().held.upgrade() }

    /// Whether the open transaction keeps a read.
    pub fn holds(&self) -> bool { self.held().is_some() }

    /// What another attempt of a statement would read from.
    pub fn snapshot(&self) -> Snapshot { crate::restart::snapshot_for(self.holds()) }

    /// The error that a statement of the session failed with, as its client is told it. One that failed because the snapshot
    /// of its open transaction is not to be read any more asks for a new transaction.
    pub fn of_transaction(&self, error: Anomaly) -> Anomaly {
        let snapshot = self.snapshot();
        let held_stop = match snapshot {
            Snapshot::Kept => Some(self.watched.lock().stopped),
            Snapshot::Renewed => None,
        };
        snapshot.told_after(error, asks_anew(held_stop))
    }

    /// Judges the transaction's read if that is due. An error says that the transaction must let it go now.
    pub async fn judge(&self) -> Result<()> {
        match self.held() {
            Some(held) if held.judged_until() <= self.monotonic.now() => held.judge(&self.cancellation).await,
            _ => Ok(()),
        }
    }

    /// Keeps the transaction's read and `reads` judged, and returns once one of them must go.
    pub async fn refused(&self, reads: &[StatementRead]) {
        let transaction = async {
            loop {
                let due = self.held().map_or_else(|| self.monotonic.now().saturating_add(HeldJudgement::EVERY), |held| held.judged_until());
                self.monotonic.sleep_until(due).await;
                if self.judge().await.is_err() { return; }
            }
        };
        if reads.is_empty() { return transaction.await; }
        let mut statements: FuturesUnordered<_> = reads.iter().map(|read| async move {
            while let Some(due) = read.judged_until() {
                self.monotonic.sleep_until(due).await;
                if read.judge_held().await.is_err() { return; }
            }
            std::future::pending().await
        }).collect();
        select(pin!(transaction), statements.next()).await;
    }

    /// Ends the statement under way, as its time limit does, so that the session can let a refused read go.
    pub fn stop(&self) {
        let mut watched = self.watched.lock();
        if let Some(work) = &watched.work {
            work.cancel();
        }
        watched.stopped = is_stopped(watched.stopped, Change::Stop { has_work: watched.work.is_some() });
    }
}

/// Runs the judgements that `reads` gives every [`HeldJudgement::EVERY`]. One that waits for its answer holds up no other,
/// and its own read is given up by its own time.
pub async fn judge_in_rounds<F: Future<Output = ()>>(monotonic: Arc<dyn Monotonic>, reads: impl Fn() -> Vec<F>) {
    let mut under_way = FuturesUnordered::new();
    loop {
        let mut round = monotonic.sleep_until(monotonic.now().saturating_add(HeldJudgement::EVERY));
        loop {
            tokio::select! {
                biased;
                () = &mut round => break,
                Some(()) = under_way.next(), if !under_way.is_empty() => {}
            }
        }
        under_way.extend(reads());
    }
}

impl<A> QueryCapture<A> {
    /// The cut that the read answers at.
    pub fn cut(&self) -> ReadCut {
        match self {
            Self::Log(log) => log.read.cut(),
            Self::Transaction(tx) => tx.capture.cut(),
        }
    }

    /// Whether the read answers a session that must see `floor`.
    pub fn floor_held(&self, floor: rtdb_value::coord::Cut) -> rtdb_value::cut_selection::FloorHeld<Anomaly> {
        match self {
            Self::Log(log) => log.read.floor_held(floor),
            Self::Transaction(tx) => tx.capture.read().floor_held(floor),
        }
    }

    /// The clock floor of a held read: its cut's system time.
    pub fn clock_floor(&self) -> Option<rtdb_value::instant_text::Instant> {
        match self {
            Self::Log(db_log) => db_log.read.cut().recorded_time.map(Into::into),
            Self::Transaction(_) => None,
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

#[cfg(test)]
#[test]
fn a_stop_belongs_only_to_the_running_statement() {
    let watch = HeldWatch::new(rtdb_effects::system::monotonic(), CancellationToken::new());
    let first = CancellationToken::new();
    watch.runs(first.clone());
    watch.stop();
    watch.stop();
    assert!(first.is_cancelled());
    assert!(watch.watched.lock().stopped);
    let cancelled = Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "cancelled");
    assert_eq!(watch.of_transaction(cancelled).code, crate::errors::CONNECTION_CANCELLED);

    let next = CancellationToken::new();
    watch.runs(next.clone());
    assert!(!watch.watched.lock().stopped);
    watch.submits();
    assert!(watch.watched.lock().work.is_none());
    watch.stop();
    assert!(!next.is_cancelled());
    assert!(!watch.watched.lock().stopped);

    let last = CancellationToken::new();
    watch.runs(last.clone());
    watch.stop();
    assert!(last.is_cancelled());
    watch.submits();
    assert!(watch.watched.lock().work.is_none());
    assert!(!watch.watched.lock().stopped);
}
