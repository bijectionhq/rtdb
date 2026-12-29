//! The routing information a client front may use, independent of the membership cache and transport.

use std::pin::Pin;
use std::time::Duration;
use rtdb_domain::names::PoolName;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IngressTopology {
    #[default]
    Shared,
    ThreadPerCore(std::num::NonZeroUsize),
}

impl IngressTopology {
    /// Stable worker index for an already numbered logical shard.
    /// TCP flow selection itself belongs to the kernel.
    pub fn worker_for_shard(self, shard: u64) -> usize {
        match self {
            Self::Shared => 0,
            Self::ThreadPerCore(count) => (shard % count.get() as u64) as usize,
        }
    }
}

#[derive(Clone)]
pub struct IngressOptions {
    pub topology: IngressTopology,
    /// Candidates offered the connection before the client is closed (O5: `k = 3`).
    pub k: usize,
    /// Deadline for the ClientHello and, for HTTP/2, the rest of the handshake.
    pub hello_within: Duration,
    /// How long a node may take to answer the ClientHello.
    pub node_within: Duration,
    /// How long established connections may finish after the listener stops.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    /// Bounds spliced pgwire connections that name the same pool.
    pub maximum_connections_per_pool: usize,
    /// How long the edge reuses a pool’s ranked candidates.
    pub route_ttl: Duration,
}

impl Default for IngressOptions {
    fn default() -> Self {
        Self {
            topology: IngressTopology::Shared,
            k: 3,
            hello_within: Duration::from_secs(10),
            node_within: Duration::from_secs(10),
            shutdown_grace: Duration::ZERO,
            maximum_connections: 4096,
            maximum_connections_per_pool: 4096,
            route_ttl: Duration::from_secs(2),
        }
    }
}

/// One ranked advertisement. The client listener and the authenticated relay have distinct addresses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub node: String,
    pub address: String,
    pub client: Option<String>,
    pub writer_key: Option<[u8; 32]>,
}

/// Where a call can go. Routes, members, their order and their changes stay behind this port, so no client of the
/// ingress has to follow them.
pub trait CellRouter: Send + Sync {
    /// The pool that serves `database`, or `None` if the cell has no such database. The answer may be older than the
    /// last move, but not older than the move of generation `told` that the caller knows of.
    fn home(&self, database: DatabaseId, told: Option<u64>) -> Pin<Box<dyn Future<Output = Result<Option<PoolName>>> + Send + '_>>;

    /// The current binding of a database named by a Flight SQL session.
    fn home_by_name<'a>(&'a self, name: &'a str) -> Pin<Box<dyn Future<Output = Result<Option<PoolName>>> + Send + 'a>>;

    /// At most `limit` members of `pool` that can serve a call now, best first for `hint`.
    fn candidates(&self, pool: &str, hint: &str, limit: usize) -> Vec<Candidate>;
}

/// A single transport and the peer evidence obtained from its handshake.
pub struct PeerSession<Stream, Peer> {
    pub stream: Stream,
    pub peer: Peer,
}

/// Authenticates a routed member before the ingress hands it a client request.
#[async_trait::async_trait]
pub trait IngressDialer: Send + Sync {
    type Stream;
    type Peer;

    async fn open_ingress_http2(&self, pool: &PoolName, member: &Candidate) -> Result<PeerSession<Self::Stream, Self::Peer>>;
}
