//! Object-level read affinity between the nodes and workers of one zone.
//!
//! On a disk-cache miss for an object, [`PeerFetch`] asks the zone peer that the object's rendezvous rank prefers for
//! the missing range before the provider. The peer answers only from its own caches and never reads the provider on
//! another's behalf, so a request costs at most one local lookup and the peer cache stays a pure hint.
//!
//! Peers serve the bytes their caches hold, which are the stored, sealed bytes: they need no keys and see no plaintext.
//! Objects are immutable and create-only, and every byte a peer returns is verified against its published digest
//! before it is kept, so a peer can cause a slower read but never a wrong one.

pub mod tls;
mod wire;

use std::{fmt, net::SocketAddr, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use tokio::sync::Semaphore;

use rtdb_store::{key::ObjectKey, error::Result};

pub use wire::{MAX_PEER_RANGE_BYTES, PeerConnector, PeerStream, StreamTransport, serve_peer_connection};

/// Domain separator for zone peer-cache rendezvous ranking.
pub const PEER_CACHE_DOMAIN: &[u8] = b"rtdb.unit-store.peer-cache.v1\0";

/// A node or worker of the zone, identified by the lifetime of its caches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u128);

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { write!(formatter, "{:032x}", self.0) }
}

/// Passive port: the zone's peers that serve their caches, as the control plane knows them now.
pub trait ZonePeers: Send + Sync {
    fn peers(&self) -> Vec<(NodeId, SocketAddr)>;
}

/// Passive port: one range request to one peer.
#[async_trait]
pub trait PeerTransport: Send + Sync {
    /// The bytes of `range` of the cached object `key` that `peer` holds, or `None` where it does not hold all of them.
    async fn fetch(&self, peer: SocketAddr, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>>;
    /// The whole cached object `key` that `peer` holds, of whatever size, or `None` where it does not hold all of it.
    async fn fetch_object(&self, peer: SocketAddr, key: &ObjectKey) -> Result<Option<Bytes>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerCacheConfig {
    /// How long a peer has to answer before the read goes to the provider.
    pub timeout: Duration,
    /// The most peer requests in flight at once; a miss past it goes to the provider.
    pub max_requests: usize,
    /// The most bytes in flight from peers at once; a miss past it goes to the provider.
    pub max_bytes: usize,
}

impl Default for PeerCacheConfig {
    fn default() -> Self { Self { timeout: Duration::from_millis(50), max_requests: 64, max_bytes: 64 << 20 } }
}

/// Bytes a peer returned, charged to the memory budget until dropped.
pub struct PeerBytes {
    pub bytes: Bytes,
    _charge: Arc<MemoryReservation>,
}

/// Passive: asks the preferred zone peer for a missing range, and answers `None` whenever it cannot, so the caller
/// reads the provider instead.
pub struct PeerFetch {
    this: NodeId,
    peers: Arc<dyn ZonePeers>,
    transport: Arc<dyn PeerTransport>,
    config: PeerCacheConfig,
    requests: Semaphore,
    bytes: Semaphore,
    memory: Arc<MemoryBudget>,
}

impl PeerFetch {
    pub fn new(
        this: NodeId, peers: Arc<dyn ZonePeers>, transport: Arc<dyn PeerTransport>, config: PeerCacheConfig, memory: Arc<MemoryBudget>,
    ) -> Self {
        let bytes = config.max_bytes.min(Semaphore::MAX_PERMITS);
        Self { this, peers, transport, config, requests: Semaphore::new(config.max_requests), bytes: Semaphore::new(bytes), memory }
    }

    /// The zone peer the rank of `key` prefers, other than this node.
    fn preferred(&self, key: &ObjectKey) -> Option<SocketAddr> {
        let peers: Vec<(String, SocketAddr)> = self.peers.peers().into_iter()
            .filter(|(node, _)| *node != self.this)
            .map(|(node, address)| (node.to_string(), address))
            .collect();
        rtdb_value::rendezvous::rank(PEER_CACHE_DOMAIN, key.as_str(), &peers, |(node, _)| node.as_str()).first().map(|(_, address)| *address)
    }

    /// The whole cached object `key` from its preferred peer, without asking the provider its size, or `None` on any
    /// refusal, error, timeout, miss or oversized answer. The caller verifies the bytes against the object's digest
    /// before it uses them.
    pub async fn fetch_object(&self, key: &ObjectKey) -> Option<PeerBytes> {
        let peer = self.preferred(key)?;
        let _request = self.requests.try_acquire().ok()?;
        let _bytes = self.bytes.try_acquire_many(u32::try_from(MAX_PEER_RANGE_BYTES).ok()?).ok()?;
        let answer = tokio::time::timeout(self.config.timeout, self.transport.fetch_object(peer, key)).await;
        match answer {
            Ok(Ok(Some(bytes))) if bytes.len() <= MAX_PEER_RANGE_BYTES => {
                let charge = self.memory.reserve(bytes.len()).ok()?;
                Some(PeerBytes { bytes, _charge: charge })
            }
            Ok(Ok(_)) => None,
            Ok(Err(error)) => {
                tracing::debug!(target: "rtdb_cache::peer_cache", %peer, %error, "A peer cache request failed; reading the provider");
                None
            }
            Err(_) => {
                tracing::debug!(target: "rtdb_cache::peer_cache", %peer, "A peer cache request timed out; reading the provider");
                None
            }
        }
    }

    /// `range` of the cached object `key` from its preferred peer, or `None` on any refusal, error, timeout, miss or
    /// short answer. The caller verifies the bytes before it uses them.
    pub async fn fetch(&self, key: &ObjectKey, range: Range<u64>) -> Option<PeerBytes> {
        let length = usize::try_from(range.end.checked_sub(range.start)?).ok()?;
        if length == 0 || length > MAX_PEER_RANGE_BYTES { return None; }
        let peer = self.preferred(key)?;
        let _request = self.requests.try_acquire().ok()?;
        let _bytes = self.bytes.try_acquire_many(u32::try_from(length).ok()?).ok()?;
        let charge = self.memory.reserve(length).ok()?;
        let answer = tokio::time::timeout(self.config.timeout, self.transport.fetch(peer, key, range)).await;
        match answer {
            Ok(Ok(Some(bytes))) if bytes.len() == length => Some(PeerBytes { bytes, _charge: charge }),
            Ok(Ok(_)) => None,
            Ok(Err(error)) => {
                tracing::debug!(target: "rtdb_cache::peer_cache", %peer, %error, "A peer cache request failed; reading the provider");
                None
            }
            Err(_) => {
                tracing::debug!(target: "rtdb_cache::peer_cache", %peer, "A peer cache request timed out; reading the provider");
                None
            }
        }
    }
}
