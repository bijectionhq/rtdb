//! Which serving node a call of the cell ingress goes to, and the connections to those nodes that the ingress keeps.

use std::{collections::BTreeMap, sync::Arc};

use futures::future::BoxFuture;
use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_cell_records::routing::{Candidate, CellRouter, IngressDialer, PeerSession};
use rtdb_domain::names::PoolName;
use rtdb_net::NetStream;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

#[path = "pool_connections_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_connections_step;
use pool_connections_step::{Slot, slot_action};

const MAX_CONNECTIONS: usize = 1024;

/// Speaks the client protocol of the ingress over an authenticated stream to a pool member.
pub type OpenChannel<C> = fn(NetStream) -> BoxFuture<'static, Result<C>>;

/// The connections of one ingress worker to the members of its cell's pools, one for each member and use.
/// A connection spawns its transport tasks on the worker that first dials it.
pub struct PoolConnections<C, P> {
    router: Arc<dyn CellRouter>,
    dialer: Arc<dyn IngressDialer<Stream = NetStream, Peer = P>>,
    clock: Arc<dyn Monotonic>,
    candidates: usize,
    open: OpenChannel<C>,
    connections: Mutex<BTreeMap<Upstream, CachedConnection<C, P>>>,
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
pub struct PoolConnection<C, P> {
    pub channel: C,
    pub peer: P,
    closed: CancellationToken,
}

struct CachedConnection<C, P> {
    connection: Arc<OnceCell<PoolConnection<C, P>>>,
    touched: Tick,
}

fn evict_oldest<C, P>(connections: &mut BTreeMap<Upstream, CachedConnection<C, P>>) {
    let oldest = connections.iter().reduce(|first, next| {
        pool_connections_step::older(first, next, next.1.touched < first.1.touched)
    });
    if let Some((key, _)) = oldest {
        let victim = key.clone();
        connections.remove(&victim);
    }
}

impl<C: Clone + Send + Sync + 'static, P: Clone + Send + Sync + 'static> PoolConnections<C, P> {
    /// Connects over `router`'s pool members, dialled through `dialer`. Each call tries at most `candidates` members of its
    /// pool.
    pub fn new(
        router: Arc<dyn CellRouter>, dialer: Arc<dyn IngressDialer<Stream = NetStream, Peer = P>>, clock: Arc<dyn Monotonic>, candidates: usize, open: OpenChannel<C>,
    ) -> Self {
        Self { router, dialer, clock, candidates, open, connections: Mutex::default() }
    }

    /// The same members with no connection yet.
    pub fn for_worker(&self) -> Self {
        Self::new(self.router.clone(), self.dialer.clone(), self.clock.clone(), self.candidates, self.open)
    }

    pub fn router(&self) -> &dyn CellRouter { self.router.as_ref() }

    /// A connection to the best member of `pool` that answers. A `watch` never shares one with another call.
    pub async fn connect(&self, pool: PoolName, hint: Arc<str>, watch: bool) -> Result<PoolConnection<C, P>> {
        for member in self.router.candidates(pool.as_str(), &hint, self.candidates) {
            let Some(key) = member.writer_key else { continue };
            let upstream = Upstream {
                pool: pool.clone(), address: member.address.clone(),
                node: member.node.clone(), key, watch,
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
        Err(Anomaly::from_code(super::errors::NO_NODE, "No serving node is reachable"))
    }

    fn slot(&self, upstream: &Upstream) -> Arc<OnceCell<PoolConnection<C, P>>> {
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
            Slot::EvictOldest => evict_oldest(&mut connections),
            Slot::Install => {}
        }
        let connection = Arc::new(OnceCell::new());
        connections.insert(upstream.clone(), CachedConnection { connection: connection.clone(), touched });
        connection
    }

    async fn dial(dialer: Arc<dyn IngressDialer<Stream = NetStream, Peer = P>>, open: OpenChannel<C>, pool: PoolName, member: Candidate) -> Result<PoolConnection<C, P>> {
        let PeerSession { stream, peer } = dialer.open_ingress_http2(&pool, &member).await?;
        let closed = CancellationToken::new();
        let stream = stream.with_guard(closed.clone().drop_guard());
        let channel = open(stream).await?;
        Ok(PoolConnection { channel, peer, closed })
    }
}
