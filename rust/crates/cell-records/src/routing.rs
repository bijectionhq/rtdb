//! The routing information a client front may use, independent of the membership cache and transport.

use std::pin::Pin;
use rtdb_domain::names::PoolName;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;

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
