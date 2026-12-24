//! No log of a node's own is born before a row says that the node has some.
//!
//! The IDs of a node's served log and of its probe log follow from the node's ID, and no register lists them. Without the row
//! nobody finds them once the node is gone.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    Birth, BoxFuture, DbRef, Head, HeadVersion, Heads, Refusal, RetireUnborn, RetireUnbornOutcome, SealEnvelope, Sealed, Versioned,
    WriteError, WriteResult,
};
use rtdb_value::error::Result;

/// Writes the row of this node. A repeat finds it and changes nothing.
pub trait OwnLogsRow: Send + Sync {
    fn write(&self) -> BoxFuture<'_, Result<()>>;
}

/// Decorator: the [`Heads`] that a node's own logs are born through. A birth goes on only once the row is written.
pub struct RowFirst {
    heads: Arc<dyn Heads>,
    row: Arc<dyn OwnLogsRow>,
}

impl RowFirst {
    pub fn new(heads: Arc<dyn Heads>, row: Arc<dyn OwnLogsRow>) -> Self { Self { heads, row } }
}

impl Heads for RowFirst {
    fn birth<'a>(&'a self, db: &'a DbRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            if let Err(error) = self.row.write().await {
                tracing::warn!(code = %error.code.name, "The row of this node's own logs could not be written, so none is born");
                // Nothing was sent to the head register.
                return Err(WriteError::Definite(Refusal::Unreachable));
            }
            self.heads.birth(db, birth).await
        })
    }

    fn retire_unborn(&self, order: RetireUnborn) -> BoxFuture<'_, WriteResult<RetireUnbornOutcome>> {
        self.heads.retire_unborn(order)
    }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> { self.heads.seal(envelope) }

    fn set_annex<'a>(
        &'a self, db: &'a DbRef, expected: HeadVersion, annex: Bytes,
    ) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.heads.set_annex(db, expected, annex)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use logkeeper_contract::{CellId, HeadReads, NoRoots, NodeId};
    use logkeeper_testkit::MemoryLog;
    use rtdb_value::error::Anomaly;

    use super::*;

    /// A row that is written once `up`.
    struct Row { up: AtomicBool }

    impl OwnLogsRow for Row {
        fn write(&self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                if self.up.load(Ordering::Relaxed) { return Ok(()); }
                Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "No register answers"))
            })
        }
    }

    #[tokio::test]
    async fn no_log_is_born_before_its_row() {
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let (cell, pool) = (CellId::new("c").unwrap(), logkeeper_testkit::test_pool("p"));
        let log = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots)));
        let row = Arc::new(Row { up: AtomicBool::new(false) });
        let heads = RowFirst::new(log.clone(), row.clone());
        let db = crate::served::node_served_log(cell, pool, NodeId(1));
        let birth = || Birth::empty(db.db, Bytes::from_static(b"served"));
        assert!(matches!(heads.birth(&db, birth()).await, Err(WriteError::Definite(Refusal::Unreachable))));
        assert!(log.head(&db).await.unwrap().is_none());
        row.up.store(true, Ordering::Relaxed);
        heads.birth(&db, birth()).await.unwrap();
        assert!(log.head(&db).await.unwrap().is_some());
    }
}
