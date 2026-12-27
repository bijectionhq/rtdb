//! The handle through which the own log of one node is born, rolled and ended.
//!
//! It reaches no other database. While the node runs, nothing ends its log. It is not born before a row says that the node has
//! one, because its ID follows from the node's ID and no register lists it: without the row nobody finds it once the node is
//! gone. When the node has ended, another one ends its log, and no birth lands any more.

use std::sync::Arc;

use bytes::Bytes;
use {logkeeper_proto::{Birth, BoxFuture, Head, Heads, Next, Cause, SealEnvelope, Sealed, Versioned, WriteFailure, WriteResult}, logkeeper_contract::{HeadVersion, LogRef, NodeId}};
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId}};
use rtdb_value::error::Result;

use crate::{log_address::log_ref, served::node_served_log};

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

/// Decorator: the [`Heads`] of one node's own log.
pub struct NodeHeads {
    heads: Arc<dyn Heads>,
    served: DbRef,
    life: Life,
}

impl NodeHeads {
    /// The log of the running `node`. A birth goes on only once `row` is written.
    pub fn running(heads: Arc<dyn Heads>, row: Arc<dyn OwnLogsRow>, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Runs(row), cell, pool, node)
    }

    /// The log of `node`, which has ended.
    pub(crate) fn ended(heads: Arc<dyn Heads>, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        Self::of(heads, Life::Ended, cell, pool, node)
    }

    fn of(heads: Arc<dyn Heads>, life: Life, cell: CellName, pool: PoolId, node: NodeId) -> Self {
        Self { heads, served: node_served_log(cell, pool, node), life }
    }

    pub(crate) fn served(&self) -> &DbRef { &self.served }

    fn require(&self, log: &LogRef, act: Act) -> std::result::Result<(), Cause> {
        match reach::reach(*log == log_ref(&self.served), matches!(self.life, Life::Ended), act) {
            Reach::Allowed => Ok(()),
            Reach::OtherLog => Err(Cause::NotInScope),
            Reach::WrongLife => Err(Cause::InvalidBasis),
        }
    }
}

impl Heads for NodeHeads {
    fn birth<'a>(&'a self, log: &'a LogRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            self.require(log, Act::Birth)?;
            let Life::Runs(row) = &self.life else { return Err(Cause::InvalidBasis.into()) };
            if let Err(error) = row.write().await {
                tracing::warn!(code = %error.code.name, "The row of this node's own log could not be written, so it is not born");
                // Nothing was sent to the head register.
                return Err(WriteFailure::Definite(Cause::Unreachable));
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

    /// The log has no annex.
    fn set_annex<'a>(&'a self, _: &'a LogRef, _: HeadVersion, _: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(std::future::ready(Err(Cause::InvalidBasis.into())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use {logkeeper_proto::{Ending, HeadReads}, logkeeper_contract::{Lsn, NodeId, root_digest}};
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
        assert!(matches!(heads.birth(&db, birth(&db)).await, Err(WriteFailure::Definite(Cause::Unreachable))));
        assert!(log.head(&db).await.unwrap().is_none());
        row.up.store(true, Ordering::Relaxed);
        heads.birth(&db, birth(&db)).await.unwrap();
        assert!(log.head(&db).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn the_handle_reaches_only_the_log_of_its_node_and_a_running_node_does_not_end_it() {
        let world = MemoryLog::world(std::time::Duration::from_millis(50));
        let (Scope { cell, pool }, log) = node_one(&world);
        let row = Arc::new(Row { up: AtomicBool::new(true) });
        let running = NodeHeads::running(log.clone(), row, cell.clone(), pool.clone(), NodeId(1));
        let other = log_ref(&node_served_log(cell.clone(), pool.clone(), NodeId(2)));
        assert!(matches!(running.birth(&other, birth(&other)).await, Err(WriteFailure::Definite(Cause::NotInScope))));
        let db = log_ref(running.served());
        let born = running.birth(&db, birth(&db)).await.unwrap();
        let end = || SealEnvelope::new(&db, born.version, Next::End(Ending::Closed { expected_end: Lsn(0), memo: Bytes::new() }));
        assert!(matches!(running.seal(end()).await, Err(WriteFailure::Definite(Cause::InvalidBasis))));
        let ended = NodeHeads::ended(log.clone(), cell, pool, NodeId(1));
        assert!(matches!(ended.birth(&db, birth(&db)).await, Err(WriteFailure::Definite(Cause::InvalidBasis))));
        ended.seal(end()).await.unwrap();
        assert!(matches!(log.head(&db).await.unwrap().unwrap().value, Head::Ended { .. }));
    }
}
