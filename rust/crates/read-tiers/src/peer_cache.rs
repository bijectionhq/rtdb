//! Peer client port for zone read-affinity over sealed bytes (Pass L §3.3).
//!
//! Peers serve only stored sealed bytes: they hold no keys and see no plaintext.
//! The peer TLS server and wire framing live outside storage (in pass N / host).

use std::{future::Future, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{error::Result, key::ObjectKey};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_domain::names::NodeId;
use tokio::sync::Semaphore;

/// Domain separator for zone peer-cache rendezvous ranking.
pub const PEER_CACHE_DOMAIN: &[u8] = b"rtdb.unit-store.peer-cache.v1\0";

/// The largest range one peer request may ask for.
pub const MAX_PEER_RANGE_BYTES: usize = 8 << 20;

/// Passive port: the stable cache identities currently serving in this zone.
pub trait ZonePeers: Send + Sync {
    fn peers(&self) -> Vec<NodeId>;
}

/// Passive port: one authenticated request to the current process serving a cache.
#[async_trait]
pub trait PeerTransport: Send + Sync {
    async fn fetch(&self, peer: NodeId, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>>;
    /// Bounds the response before allocating its body.
    async fn fetch_object(
        &self,
        peer: NodeId,
        key: &ObjectKey,
        maximum_bytes: usize,
    ) -> Result<Option<Bytes>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerCacheConfig {
    pub timeout: Duration,
    pub max_requests: usize,
    pub max_bytes: usize,
}

impl Default for PeerCacheConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_millis(50),
            max_requests: 64,
            max_bytes: 64 << 20,
        }
    }
}

/// Bytes a peer returned, charged to the memory budget until dropped.
pub struct PeerBytes {
    bytes: Bytes,
    _charge: Arc<MemoryReservation>,
}

impl PeerBytes {
    pub fn into_bytes(self) -> Bytes {
        Bytes::from_owner(self)
    }

    /// Transfers the body to a caller that already holds its own read reservation.
    pub(crate) fn into_reserved_bytes(self) -> Bytes {
        self.bytes
    }
}

impl AsRef<[u8]> for PeerBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Passive client: asks the preferred zone peer for a missing range, answering `None` whenever it
/// cannot so the caller falls back to the provider.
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
        this: NodeId,
        peers: Arc<dyn ZonePeers>,
        transport: Arc<dyn PeerTransport>,
        config: PeerCacheConfig,
        memory: Arc<MemoryBudget>,
    ) -> Self {
        let bytes = config.max_bytes.min(Semaphore::MAX_PERMITS);
        Self {
            this,
            peers,
            transport,
            config,
            requests: Semaphore::new(config.max_requests),
            bytes: Semaphore::new(bytes),
            memory,
        }
    }

    fn preferred(&self, key: &ObjectKey) -> Option<NodeId> {
        let peers: Vec<(String, NodeId)> = self
            .peers
            .peers()
            .into_iter()
            .filter(|node| *node != self.this)
            .map(|node| (peer_rank_id(node), node))
            .collect();
        rtdb_domain::rendezvous::rank(PEER_CACHE_DOMAIN, key.as_str(), &peers, |(node, _)| {
            node.as_str()
        })
        .first()
        .map(|(_, node)| *node)
    }

    pub async fn fetch_object(&self, key: &ObjectKey, length: Option<usize>) -> Option<PeerBytes> {
        let limit = self.config.max_bytes.min(MAX_PEER_RANGE_BYTES);
        let maximum_bytes = length.unwrap_or(limit);
        if maximum_bytes > limit {
            return None;
        }
        let peer = self.preferred(key)?;
        self.request(
            peer,
            maximum_bytes,
            length,
            self.transport.fetch_object(peer, key, maximum_bytes),
        )
        .await
    }

    pub async fn fetch(&self, key: &ObjectKey, range: Range<u64>) -> Option<PeerBytes> {
        let length = usize::try_from(range.end.checked_sub(range.start)?).ok()?;
        if length == 0 || length > MAX_PEER_RANGE_BYTES {
            return None;
        }
        let peer = self.preferred(key)?;
        self.request(
            peer,
            length,
            Some(length),
            self.transport.fetch(peer, key, range),
        )
        .await
    }

    async fn request(
        &self,
        peer: NodeId,
        maximum_bytes: usize,
        length: Option<usize>,
        transfer: impl Future<Output = Result<Option<Bytes>>>,
    ) -> Option<PeerBytes> {
        let _request = self.requests.try_acquire().ok()?;
        let _bytes = self
            .bytes
            .try_acquire_many(u32::try_from(maximum_bytes).ok()?)
            .ok()?;
        let charge = match length {
            Some(length) => Some(self.memory.try_reserve(length)?),
            None => None,
        };
        match tokio::time::timeout(self.config.timeout, transfer).await {
            Ok(Ok(Some(bytes)))
                if bytes.len() <= maximum_bytes && length.is_none_or(|n| bytes.len() == n) =>
            {
                let charge = match charge {
                    Some(charge) => charge,
                    None => self.memory.try_reserve(bytes.len())?,
                };
                Some(PeerBytes {
                    bytes,
                    _charge: charge,
                })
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
}

fn peer_rank_id(node: NodeId) -> String {
    node.as_uuid().simple().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_peer_rank_keeps_the_same_node_id_bytes() {
        let id = NodeId::new("00112233-4455-6677-8899-aabbccddeeff".parse().unwrap()).unwrap();
        assert_eq!(
            peer_rank_id(id).as_bytes(),
            b"00112233445566778899aabbccddeeff"
        );
    }
}
