//! The handle through which the two own logs of one node are born, rolled and ended.
//!
//! It reaches no other database. While the node runs, nothing ends its logs. Neither is born before a row says that the node
//! has some, because their IDs follow from the node's ID and no register lists them: without the row nobody finds them once
//! the node is gone. When the node has ended, another one ends its logs, and no birth lands any more.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    Birth, BoxFuture, Head, HeadVersion, Heads, LogRef, Next, NodeId, Refusal, SealEnvelope, Sealed, Versioned, WriteError, WriteResult,
};
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId}};
use rtdb_value::error::Result;

use crate::{log_address::log_ref, probe::node_probe_log, served::node_served_log};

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
    pub fn running(heads: Arc<dyn Heads>, row: Arc<dyn OwnLogsRow>, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Runs(row), cell, pool, node)
    }

    /// The logs of `node`, which has ended.
    pub(crate) fn ended(heads: Arc<dyn Heads>, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Ended, cell, pool, node)
    }

    fn of(heads: Arc<dyn Heads>, life: Life, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        let served = node_served_log(cell.clone(), pool.clone(), node);
        Self { heads, served, probe: node_probe_log(cell, pool, node), life }
    }

    pub(crate) fn served(&self) -> &DbRef { &self.served }

    pub(crate) fn probe(&self) -> &DbRef { &self.probe }

    fn require(&self, log: &LogRef, act: Act) -> std::result::Result<(), Refusal> {
        match reach::reach(reach::own_log(*log == log_ref(&self.served), *log == log_ref(&self.probe)), matches!(self.life, Life::Ended), act) {
            Reach::Allowed => Ok(()),
            Reach::OtherLog => Err(Refusal::NotInScope),
            Reach::WrongLife => Err(Refusal::InvalidBasis),
        }
    }
}

impl Heads for NodeHeads {
    fn birth<'a>(&'a self, log: &'a LogRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            self.require(log, Act::Birth)?;
            let Life::Runs(row) = &self.life else { return Err(Refusal::InvalidBasis.into()) };
            if let Err(error) = row.write().await {
                tracing::warn!(code = %error.code.name, "The row of this node's own logs could not be written, so none is born");
                // Nothing was sent to the head register.
                return Err(WriteError::Definite(Refusal::Unreachable));
            }
            self.heads.birth(log, birth).await
        })
    }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(async move {
            let act = reach::seal_act(matches!(envelope.next(), Next::Open { .. }));
            self.require(envelope.log_ref(), act)?;
            self.heads.seal(envelope).await
        })
    }

    /// Neither log has an annex.
    fn set_annex<'a>(&'a self, _: &'a LogRef, _: HeadVersion, _: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(std::future::ready(Err(Refusal::InvalidBasis.into())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use logkeeper_contract::{Ending, HeadReads, Lsn, NodeId, root_digest};
    use logkeeper_testkit::{MemoryLog, MemoryLogWorld};
    use rtdb_domain::placement::Scope;
    use rtdb_value::error::Anomaly;

    use super::*;
    use crate::log_address::{cluster, group_id};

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

    fn node_one(world: &Arc<std::sync::Mutex<MemoryLogWorld>>) -> (Scope, Arc<MemoryLog>) {
        let scope = crate::memory::named("c", "p");
        let log = Arc::new(MemoryLog::handle(world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        (scope, log)
    }

    fn birth(log: &LogRef) -> Birth { Birth::empty(log.log, root_digest(b"served")) }

    #[tokio::test]
    async fn no_log_is_born_before_its_row() {
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let (Scope { cell, pool }, log) = node_one(&world);
        let row = Arc::new(Row { up: AtomicBool::new(false) });
        let heads = NodeHeads::running(log.clone(), row.clone(), cell, pool, NodeId(1));
        let db = log_ref(heads.served());
        assert!(matches!(heads.birth(&db, birth(&db)).await, Err(WriteError::Definite(Refusal::Unreachable))));
        assert!(log.head(&db).await.unwrap().is_none());
        row.up.store(true, Ordering::Relaxed);
        heads.birth(&db, birth(&db)).await.unwrap();
        assert!(log.head(&db).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn the_handle_reaches_only_the_logs_of_its_node_and_a_running_node_ends_none() {
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let (Scope { cell, pool }, log) = node_one(&world);
        let row = Arc::new(Row { up: AtomicBool::new(true) });
        let running = NodeHeads::running(log.clone(), row, cell.clone(), pool.clone(), NodeId(1));
        let other = log_ref(&node_served_log(cell.clone(), pool.clone(), NodeId(2)));
        assert!(matches!(running.birth(&other, birth(&other)).await, Err(WriteError::Definite(Refusal::NotInScope))));
        let db = log_ref(running.served());
        let born = running.birth(&db, birth(&db)).await.unwrap();
        let end = || SealEnvelope::new(&db, born.version, Next::End(Ending::Closed { expected_end: Lsn(0), memo: Bytes::new() }));
        assert!(matches!(running.seal(end()).await, Err(WriteError::Definite(Refusal::InvalidBasis))));
        let ended = NodeHeads::ended(log.clone(), cell, pool, NodeId(1));
        let probe = log_ref(ended.probe());
        assert!(matches!(ended.birth(&probe, birth(&probe)).await, Err(WriteError::Definite(Refusal::InvalidBasis))));
        ended.seal(end()).await.unwrap();
        assert!(matches!(log.head(&db).await.unwrap().unwrap().value, Head::Ended { .. }));
    }
}
