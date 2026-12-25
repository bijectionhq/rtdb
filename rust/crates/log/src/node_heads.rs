//! The handle through which the two own logs of one node are born, rolled and ended.
//!
//! It reaches no other database. While the node runs, nothing ends its logs. Neither is born before a row says that the node
//! has some, because their IDs follow from the node's ID and no register lists them: without the row nobody finds them once
//! the node is gone. When the node has ended, another one ends its logs, and no birth lands any more.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    Birth, BoxFuture, CellId, DbRef, Head, HeadVersion, Heads, Next, NodeId, PoolId, Refusal, RetireUnborn, RetireUnbornOutcome,
    SealEnvelope, Sealed, Versioned, WriteError, WriteResult,
};
use rtdb_value::error::Result;

use crate::{probe::node_probe_log, served::node_served_log};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach;

use reach::{Act, Reach};

/// Writes the row of this node. A repeat finds it and changes nothing.
pub trait OwnLogsRow: Send + Sync {
    fn write(&self) -> BoxFuture<'_, Result<()>>;
}

enum Life {
    Runs(Arc<dyn OwnLogsRow>),
    Ended,
}

/// Decorator: the [`Heads`] of one node's own logs.
pub struct NodeHeads {
    heads: Arc<dyn Heads>,
    served: DbRef,
    probe: DbRef,
    life: Life,
}

impl NodeHeads {
    /// The logs of the running `node`. A birth goes on only once `row` is written.
    pub fn running(heads: Arc<dyn Heads>, row: Arc<dyn OwnLogsRow>, cell: CellId, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Runs(row), cell, pool, node)
    }

    /// The logs of `node`, which has ended.
    pub(crate) fn ended(heads: Arc<dyn Heads>, cell: CellId, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Ended, cell, pool, node)
    }

    fn of(heads: Arc<dyn Heads>, life: Life, cell: CellId, pool: PoolId, node: NodeId) -> Self {
        let served = node_served_log(cell.clone(), pool.clone(), node);
        Self { heads, served, probe: node_probe_log(cell, pool, node), life }
    }

    pub(crate) fn served(&self) -> &DbRef { &self.served }

    pub(crate) fn probe(&self) -> &DbRef { &self.probe }

    fn require(&self, db: &DbRef, act: Act) -> std::result::Result<(), Refusal> {
        match reach::reach(*db == self.served || *db == self.probe, matches!(self.life, Life::Ended), act) {
            Reach::Allowed => Ok(()),
            Reach::OtherLog => Err(Refusal::NotInScope),
            Reach::WrongLife => Err(Refusal::InvalidBasis),
        }
    }
}

impl Heads for NodeHeads {
    fn birth<'a>(&'a self, db: &'a DbRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            self.require(db, Act::Birth)?;
            let Life::Runs(row) = &self.life else { return Err(Refusal::InvalidBasis.into()) };
            if let Err(error) = row.write().await {
                tracing::warn!(code = %error.code.name, "The row of this node's own logs could not be written, so none is born");
                // Nothing was sent to the head register.
                return Err(WriteError::Definite(Refusal::Unreachable));
            }
            self.heads.birth(db, birth).await
        })
    }

    fn retire_unborn(&self, order: RetireUnborn) -> BoxFuture<'_, WriteResult<RetireUnbornOutcome>> {
        Box::pin(async move {
            self.require(&order.child, Act::RetireUnborn)?;
            self.heads.retire_unborn(order).await
        })
    }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(async move {
            let act = if matches!(envelope.next(), Next::Hot { .. }) { Act::Roll } else { Act::Close };
            self.require(envelope.db(), act)?;
            self.heads.seal(envelope).await
        })
    }

    /// Neither log has an annex.
    fn set_annex<'a>(&'a self, _: &'a DbRef, _: HeadVersion, _: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(std::future::ready(Err(Refusal::InvalidBasis.into())))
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
        let heads = NodeHeads::running(log.clone(), row.clone(), cell, pool, NodeId(1));
        let db = heads.served().clone();
        let birth = || Birth::empty(db.db, Bytes::from_static(b"served"));
        assert!(matches!(heads.birth(&db, birth()).await, Err(WriteError::Definite(Refusal::Unreachable))));
        assert!(log.head(&db).await.unwrap().is_none());
        row.up.store(true, Ordering::Relaxed);
        heads.birth(&db, birth()).await.unwrap();
        assert!(log.head(&db).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn the_handle_reaches_only_the_logs_of_its_node_and_a_running_node_ends_none() {
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let (cell, pool) = (CellId::new("c").unwrap(), logkeeper_testkit::test_pool("p"));
        let log = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots)));
        let row = Arc::new(Row { up: AtomicBool::new(true) });
        let running = NodeHeads::running(log.clone(), row, cell.clone(), pool.clone(), NodeId(1));
        let other = node_served_log(cell.clone(), pool.clone(), NodeId(2));
        let birth = |db: &DbRef| Birth::empty(db.db, Bytes::from_static(b"served"));
        assert!(matches!(running.birth(&other, birth(&other)).await, Err(WriteError::Definite(Refusal::NotInScope))));
        let db = running.served().clone();
        let born = running.birth(&db, birth(&db)).await.unwrap();
        let end = || SealEnvelope::new(&db, born.version, Next::End(logkeeper_contract::Ending::Terminal {
            expected_end: logkeeper_contract::Lsn(0), memo: Bytes::new(),
        }));
        assert!(matches!(running.seal(end()).await, Err(WriteError::Definite(Refusal::InvalidBasis))));
        let ended = NodeHeads::ended(log.clone(), cell, pool, NodeId(1));
        let probe = ended.probe().clone();
        assert!(matches!(ended.birth(&probe, birth(&probe)).await, Err(WriteError::Definite(Refusal::InvalidBasis))));
        ended.seal(end()).await.unwrap();
        assert!(matches!(log.head(&db).await.unwrap().unwrap().value, Head::End { .. }));
    }
}
