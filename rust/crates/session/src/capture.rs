use std::sync::{Arc, Weak};

use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_fold_persisted::read::AdmittedRead;
use rtdb_keys::claims::Claim;
use rtdb_query::DatabaseSnapshot;
use rtdb_query_scan::ReaderScope;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::connection::SessionCapture;

/// A session's read of one database held across its statements: the cell's admitted read, from which each statement
/// opens the stored tables it scans (Pass J §3.1).
pub struct LogQueryCapture<A> {
    pub attachment: Weak<A>,
    pub read: AdmittedRead,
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
    pub read: AdmittedRead,
    pub cut: Cut,
    pub claim: Option<Claim>,
    /// The explicit reader scope placed from auth admission; unrestricted reads carry `ReaderScope::Unrestricted`.
    pub reader_scope: ReaderScope,
    pub key_generation: Option<u64>,
}

impl AdmittedQuery {
    /// An unscoped read at the admitted read's own cut.
    pub fn unscoped(read: AdmittedRead, claim: Option<Claim>) -> Self {
        let cut = read.cut();
        Self { read, cut, claim, reader_scope: ReaderScope::Unrestricted, key_generation: None }
    }
}

/// The engine's database over `read`, a read whose tables are already resident (Pass J D4): its one partition at one
/// shard, and across shards each shard's part serving the rows that shard owns.
pub fn database_snapshot(read: DatabaseRead, storage: &DatabaseFiles) -> Result<DatabaseSnapshot> {
    Ok(DatabaseSnapshot::from_capture(read.into_capture(storage)?, rtdb_query::open_source))
}

/// The engine's database over an admitted read, whose statements each open the tables they scan.
pub fn admitted_snapshot(read: AdmittedRead, storage: &DatabaseFiles) -> Result<DatabaseSnapshot> {
    DatabaseSnapshot::admitted(read, Arc::clone(storage.engine_files()), rtdb_query::open_source)
}

/// Caps `read` at `system_time` when it holds a committed transaction basis, leaving empty databases uncapped.
pub(crate) fn cap_database_read(read: DatabaseRead, system_time: Timestamp) -> Result<DatabaseRead> {
    if read.tx_basis().is_none() {
        return Ok(read);
    }
    read.with_system_time_cap(Some(system_time))
}

/// A read inside a read-write transaction: the snapshot its first statement read, with its own writes so far.
pub struct TransactionCapture<A> {
    pub attachment: Weak<A>,
    pub read: DatabaseRead,
    /// What delivery is held to, as for any SQL read: the snapshot without the transaction's writes.
    pub inflight: rtdb_cell::database_handle::read_progress::InflightBasis,
    pub claim_reads: Arc<rtdb_keys::claim_reads::ClaimReads>,
    /// The stand-in for the writer's system time the transaction's writes resolve at, which its reads take as their clock.
    pub current_time: Timestamp,
}

impl<A> std::fmt::Debug for TransactionCapture<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransactionCapture").field("cut", &self.read.cut()).finish_non_exhaustive()
    }
}

pub enum QueryCapture<A> {
    Log(Arc<LogQueryCapture<A>>),
    Transaction(Arc<TransactionCapture<A>>),
}

impl<A> QueryCapture<A> {
    pub fn is_log(&self) -> bool { matches!(self, Self::Log(_)) }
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

impl<A: Send + Sync + 'static> SessionCapture for QueryCapture<A> {
    fn clock_floor(&self) -> Option<rtdb_value::instant_text::Instant> {
        match self {
            Self::Log(db_log) => Some(db_log.read.cut().system_time.into()),
            Self::Transaction(_) => None,
        }
    }

    fn claim_reads(&self) -> Option<&Arc<rtdb_keys::claim_reads::ClaimReads>> {
        match self {
            Self::Log(_) => None,
            Self::Transaction(tx) => Some(&tx.claim_reads),
        }
    }
}
