//! Which serving node a call of the cell ingress goes to, and the connections to those nodes that the ingress keeps.

use std::{collections::BTreeMap, sync::Arc};

use futures::future::BoxFuture;
use logkeeper_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_cell_membership::routing::{Candidate, CellRouter, IngressDialer};
use rtdb_domain::names::PoolName;
use rtdb_identity::network_caps::RelaySession;
use rtdb_net::NetStream;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

#[path = "pool_connections_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_connections_step;
use pool_connections_step::{Slot, slot_action};

const MAX_CONNECTIONS: usize = 1024;

/// Where a call can go. Routes, members, their order and their changes stay behind this port, so no client of the
/// ingress has to follow them.
pub trait PoolRouter: Send + Sync {
    /// The pool that serves `database`, or `None` if the cell has no such database. The answer may be older than the
    /// last move, but not older than the move of generation `told` that the caller knows of.
    fn home(&self, database: DatabaseId, told: Option<u64>) -> BoxFuture<'_, Result<Option<PoolName>>>;

    /// At most `limit` members of `pool` that can serve a call now, best first for `hint`.
    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate>;
}

impl PoolRouter for CellRouter {
    fn home(&self, database: DatabaseId, told: Option<u64>) -> BoxFuture<'_, Result<Option<PoolName>>> {
        Box::pin(async move {
            CellRouter::home(self, database, told).await?.map(|pool| PoolName::try_from(pool.as_str().to_owned())).transpose()
        })
    }

    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate> {
        self.ranked_members(pool.as_str(), hint).take(limit).collect()
    }
}

/// Speaks the client protocol of the ingress over an authenticated stream to a pool member.
pub type OpenChannel<C> = fn(NetStream) -> BoxFuture<'static, Result<C>>;

/// The connections of one ingress worker to the members of its cell's pools, one for each member and use.
/// A connection spawns its transport tasks on the worker that first dials it.
pub struct PoolConnections<C> {
    router: Arc<dyn PoolRouter>,
    dialer: Arc<dyn IngressDialer>,
    clock: Arc<dyn Monotonic>,
    candidates: usize,
    open: OpenChannel<C>,
    connections: Mutex<BTreeMap<Upstream, CachedConnection<C>>>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Upstream {
    pool: PoolName,
    address: String,
    node: String,
    key: rtdb_crypto::KeyDigest,
    /// Long-lived watches use a channel that cannot inherit a data answer's delivery cutoff.
    watch: bool,
}

/// One physical connection and the proof from its handshake. Reconnection requires a new pair.
#[derive(Clone)]
pub struct PoolConnection<C> {
    pub channel: C,
    pub peer: RelaySession,
    closed: CancellationToken,
}

struct CachedConnection<C> {
    connection: Arc<OnceCell<PoolConnection<C>>>,
    touched: Tick,
}

impl<C: Clone + Send + Sync + 'static> PoolConnections<C> {
    /// Connects over `router`'s pool members, dialled through `dialer`. Each call tries at most `candidates` members of its
    /// pool.
    pub fn new(
        router: Arc<dyn PoolRouter>, dialer: Arc<dyn IngressDialer>, clock: Arc<dyn Monotonic>, candidates: usize, open: OpenChannel<C>,
    ) -> Self {
        Self { router, dialer, clock, candidates, open, connections: Mutex::default() }
    }

    /// The same members with no connection yet.
    pub fn for_worker(&self) -> Self {
        Self::new(self.router.clone(), self.dialer.clone(), self.clock.clone(), self.candidates, self.open)
    }

    pub fn router(&self) -> &dyn PoolRouter { self.router.as_ref() }

    /// A connection to the best member of `pool` that answers. A `watch` never shares one with another call.
    pub async fn connect(&self, pool: PoolName, hint: Arc<str>, watch: bool) -> Result<PoolConnection<C>> {
        for member in self.router.candidates(&pool, &hint, self.candidates) {
            let Some(key) = member.record.writer_key() else { continue };
            let upstream = Upstream {
                pool: pool.clone(), address: member.record.addr().to_owned(),
                node: member.record.node.as_str().to_owned(), key, watch,
            };
            let cached = self.slot(&upstream);
            let expected = pool.clone();
            let (dialer, open) = (self.dialer.clone(), self.open);
            let result = cached.get_or_try_init(move || -> BoxFuture<'static, _> {
                Box::pin(Self::dial(dialer, open, expected, member))
            }).await;
            if let Ok(connection) = result {
                return Ok(connection.clone());
            }
        }
        Err(Anomaly::from_code(super::errors::NO_NODE, "The target pool has no reachable serving node"))
    }

    fn slot(&self, upstream: &Upstream) -> Arc<OnceCell<PoolConnection<C>>> {
        let mut connections = self.connections.lock();
        let touched = self.clock.now();
        let used = connections.len();
        let existing = connections.get_mut(upstream).map(|entry| {
            let closed = entry.connection.get().map(|connection| connection.closed.is_cancelled());
            (entry, closed)
        });
        match slot_action(existing, used, MAX_CONNECTIONS) {
            Slot::Reuse(entry) => {
                entry.touched = touched;
                return entry.connection.clone();
            }
            Slot::EvictOldest => {
                if let Some(oldest) = connections.iter().min_by_key(|(_, entry)| entry.touched).map(|(key, _)| key.clone()) {
                    connections.remove(&oldest);
                }
            }
            Slot::Install => {}
        }
        let connection = Arc::new(OnceCell::new());
        connections.insert(upstream.clone(), CachedConnection { connection: connection.clone(), touched });
        connection
    }

    async fn dial(dialer: Arc<dyn IngressDialer>, open: OpenChannel<C>, pool: PoolName, member: Candidate) -> Result<PoolConnection<C>> {
        let connection = dialer.open_ingress_http2(&pool, &member).await?;
        let peer = connection.relay_member(pool.as_str())?;
        let closed = CancellationToken::new();
        let stream = connection.into_stream().with_guard(closed.clone().drop_guard());
        let channel = open(stream).await?;
        Ok(PoolConnection { channel, peer, closed })
    }
}
