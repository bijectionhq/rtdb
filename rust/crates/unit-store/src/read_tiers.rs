//! The read tiers of a storage domain's immutable objects: the node's disk cache, then the zone peer the object's rank
//! prefers, then the provider. Objects are kept as stored, sealed, so a copy opens only under a key generation that
//! still exists.

use std::sync::Arc;

use bytes::Bytes;

use tokio::io::AsyncWriteExt;

use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use crate::ObjectStore;
use crate::disk_cache::DiskCache;
use rtdb_read_tiers::peer_cache::MAX_PEER_RANGE_BYTES;

/// Passive: reads of a provider's immutable objects through a disk cache and its zone's peers.
pub struct ReadTiers {
    cache: Arc<DiskCache>,
    namespace: ObjectKey,
    cached: Arc<dyn ObjectStore>,
}

impl ReadTiers {
    /// Reads of `provider` through `cache`. Every node and worker reading the same provider names the same
    /// `namespace`, since a peer finds a copy by its cache key.
    pub fn new(cache: Arc<DiskCache>, namespace: ObjectKey, provider: Arc<dyn ObjectStore>) -> Result<Self> {
        let cached = cache.scope(namespace.clone(), provider)?;
        Ok(Self { cache, namespace, cached })
    }

    /// The provider seen through the disk cache, which keeps what it reads.
    pub fn store(&self) -> &Arc<dyn ObjectStore> { &self.cached }

    fn cache_key(&self, key: &ObjectKey) -> Result<ObjectKey> { ObjectKey::new(format!("{}/{key}", self.namespace)) }

    /// The whole of `key` as this node's cache holds it, unverified.
    pub fn local(&self, key: &ObjectKey) -> Option<Bytes> {
        let bytes = self.cache.cached_object(&self.cache_key(key).ok()?)?;
        Some(Bytes::copy_from_slice(bytes.as_slice()))
    }

    /// Whether this node's cache holds every byte of `key`.
    pub fn holds(&self, key: &ObjectKey) -> bool {
        self.cache_key(key).is_ok_and(|cache_key| self.cache.holds_object(&cache_key))
    }

    /// Fills this node's cache with the whole of `key`, `length` bytes as stored, from the zone peer its rank prefers.
    /// The ranges, at most [`MAX_PEER_RANGE_BYTES`] each and one in memory at a time, are hashed as they arrive and
    /// staged in the cache's directory, within its capacity; the object is kept only once all of it hashes to
    /// `sha256`. Any range the peer does not answer abandons the fill, leaving the whole object to the provider.
    /// Answers whether the object was kept.
    pub(crate) async fn fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> bool {
        match self.try_fill_from_peer(key, length, sha256).await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::debug!(target: "rtdb_cache::read_tiers", %key, %error, "A peer fill failed; reading the provider");
                false
            }
        }
    }

    async fn try_fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> Result<bool> {
        if !self.cache.consults_peers() { return Ok(false); }
        let cache_key = self.cache_key(key)?;
        let Some(staged) = self.cache.stage(length)? else { return Ok(false) };
        let mut file = tokio::fs::File::from_std(staged.reopen()?);
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        let mut at = 0;
        while at < length {
            let end = length.min(at + MAX_PEER_RANGE_BYTES as u64);
            let Some(chunk) = self.cache.peer_range(&cache_key, at..end).await else { return Ok(false) };
            digest.update(&chunk.bytes);
            file.write_all(&chunk.bytes).await.map_err(|error| Error::io(staged.path(), error))?;
            at = end;
        }
        file.flush().await.map_err(|error| Error::io(staged.path(), error))?;
        if digest.finish().as_ref() != sha256 {
            tracing::warn!(target: "rtdb_cache::read_tiers", %key, "A zone peer's copy does not match its catalog digest; reading the provider");
            return Ok(false);
        }
        self.cache.warm(&cache_key, staged.path()).await?;
        Ok(true)
    }

    /// The first `length` bytes of `key` as stored, from the zone peer its rank prefers, unverified.
    pub(crate) async fn peer_prefix(&self, key: &ObjectKey, length: u64) -> Option<Bytes> {
        self.cache.peer_range(&self.cache_key(key).ok()?, 0..length).await.map(|chunk| chunk.bytes)
    }

    /// The whole of `key` as stored, from the zone peer its rank prefers, unverified.
    pub async fn peer(&self, key: &ObjectKey) -> Option<Bytes> {
        self.cache.peer_object(&self.cache_key(key).ok()?).await
    }

    /// Keeps `bytes`, the whole of `key` as stored, once its caller has verified them.
    pub fn keep(&self, key: &ObjectKey, bytes: &Bytes) {
        if let Ok(cache_key) = self.cache_key(key) { self.cache.keep_object(&cache_key, bytes); }
    }

    /// Drops this node's copy of `key`, best-effort: a copy that outlives its object is only bytes no read names.
    pub fn forget(&self, key: &ObjectKey) {
        if let Err(error) = self.cache_key(key).and_then(|cache_key| self.cache.invalidate(&cache_key)) {
            tracing::debug!(target: "rtdb_cache::read_tiers", %key, %error, "The disk cache kept its copy of a removed or mismatched object");
        }
    }
}
