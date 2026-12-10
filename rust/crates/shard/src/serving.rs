//! The seam between home's runtime and the node's shard peer front (SHARD-v2 R4).
//!
//! A database whose home has a shard seated on another node must serve that node: the node's peer front answers
//! `rtdb.shard.v1.ShardPort` from [`HomeEndpoint`](super::HomeEndpoint). The front is opened eagerly, by the writer that
//! owns the endpoint, and closed by the same writer:
//!
//! - [`Sharded`](super::Sharded) opens it as its writer wakes with any shard seated on another node, and again after a
//!   split that seats the first one;
//! - the [`FrontLease`] it holds closes the front when the runtime is dropped, which a park and a dropped writer both do.
//!
//! Nothing opens a front lazily and nothing opens one without a writer. A peer that dials home while it is parked finds no
//! front; its request goes through the wake path of the node, which wakes the database, and the caller retries the typed
//! retryable refusal. At N = 1, and for a database whose shards all run in this process, no lease is ever taken.

use std::sync::Arc;

use uuid::Uuid;

use super::HomeEndpoint;

/// What a node's shard peer front offers the writer that owns a database's home.
pub trait ShardServing: Send + Sync {
    /// Serves `database`'s home, through `endpoint`, to the shard writers and followers of other nodes.
    fn open(&self, database: Uuid, endpoint: Arc<HomeEndpoint>);
    /// Stops serving `database`: its home parked or was dropped.
    fn close(&self, database: Uuid);
}

/// The front of one database's home while its writer runs: closed when dropped.
pub(crate) struct FrontLease {
    serving: Arc<dyn ShardServing>,
    database: Uuid,
}

impl FrontLease {
    pub(crate) fn open(serving: Arc<dyn ShardServing>, database: Uuid, endpoint: Arc<HomeEndpoint>) -> Self {
        serving.open(database, endpoint);
        Self { serving, database }
    }
}

impl Drop for FrontLease {
    fn drop(&mut self) { self.serving.close(self.database); }
}
