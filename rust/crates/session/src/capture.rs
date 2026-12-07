use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};

use crate::connection::SessionCapture;

#[async_trait]
pub trait HeldQueryRead: Send + Sync + 'static {
    fn cut(&self) -> Cut;
    async fn resident(&self, tables: &[TableRef]) -> Result<DatabaseRead>;

    /// Across shards (SHARD-v1 §4), the engine's partitions with `tables` resident at every shard's part, one per share
    /// in the order the context's snapshot holds them; `None` at one shard, whose statement reads [`Self::resident`].
    async fn shard_partitions(&self, _tables: &[TableRef]) -> Result<Option<rtdb_query::StatementPartitions>> {
        Ok(None)
    }
}

pub struct LogQueryCapture<A, R> {
    pub attachment: Weak<A>,
    pub read: R,
}

impl<A, R: HeldQueryRead> std::fmt::Debug for LogQueryCapture<A, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogQueryCapture").field("cut", &self.read.cut()).finish_non_exhaustive()
    }
}

/// A log capture's residency for the statements of one query context: the capture's own database from its head, and
/// any other database the context holds as the context captured it.
pub struct CaptureResidency<A, R> {
    capture: Arc<LogQueryCapture<A, R>>,
    database: String,
    others: std::collections::BTreeSet<String>,
}

impl<A, R> CaptureResidency<A, R> {
    pub fn new<'a>(capture: Arc<LogQueryCapture<A, R>>, database: &str, databases: impl Iterator<Item = &'a str>) -> Self {
        let others = databases.filter(|name| *name != database).map(str::to_owned).collect();
        Self { capture, database: database.to_owned(), others }
    }
}

#[async_trait]
impl<A: Send + Sync + 'static, R: HeldQueryRead> rtdb_query::StatementResidency for CaptureResidency<A, R> {
    async fn resident(&self, database: &str, tables: &[rtdb_value::id::TableRef]) -> Result<Option<rtdb_query::StatementPartitions>> {
        if database == self.database {
            if let Some(parts) = self.capture.read.shard_partitions(tables).await? {
                return Ok(Some(parts));
            }
            return Ok(Some(rtdb_query::StatementPartitions::from_read(self.capture.read.resident(tables).await?.into_engine_read())));
        }
        if !self.others.contains(database) {
            return Err(Anomaly::fault("rtdb/capture-residency", "The statement scans a database its context did not capture"));
        }
        Ok(None)
    }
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

pub enum QueryCapture<A, R> {
    Log(Arc<LogQueryCapture<A, R>>),
    Transaction(Arc<TransactionCapture<A>>),
}

impl<A, R> QueryCapture<A, R> {
    pub fn is_log(&self) -> bool { matches!(self, Self::Log(_)) }
}

impl<A, R> Clone for QueryCapture<A, R> {
    fn clone(&self) -> Self {
        match self {
            Self::Log(read) => Self::Log(Arc::clone(read)),
            Self::Transaction(read) => Self::Transaction(Arc::clone(read)),
        }
    }
}

impl<A, R: HeldQueryRead> std::fmt::Debug for QueryCapture<A, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Log(read) => f.debug_tuple("Log").field(read).finish(),
            Self::Transaction(read) => f.debug_tuple("Transaction").field(read).finish(),
        }
    }
}

impl<A, R> PartialEq for QueryCapture<A, R> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Log(left), Self::Log(right)) => Arc::ptr_eq(left, right),
            (Self::Transaction(left), Self::Transaction(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl<A, R> Eq for QueryCapture<A, R> {}

impl<A: Send + Sync + 'static, R: HeldQueryRead> SessionCapture for QueryCapture<A, R> {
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
