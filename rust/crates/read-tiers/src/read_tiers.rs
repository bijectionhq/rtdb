//! Concrete sealed-byte read tiers over the node's disk cache, zone peers and `BlobStore` (Pass L §3.3).
//!
//! `ReadTiers` holds ONLY sealed bytes (never keys, never plaintext, never `UnitOpener`),
//! and exposes concrete reserved-read methods directly.

#[path = "read_tiers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_tiers_step;

use read_tiers_step::Fetch;
use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use rtdb_blob::{
    io_region::{IoRegion, ReadContext}, object::BlobMeta, read_reservation::{ReadReservation, RetainedBytes},
    store::BlobStore,
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::{disk_cache::DiskCache, peer_cache::MAX_PEER_RANGE_BYTES};

/// Passive: reads of a provider's immutable sealed objects through a disk cache and zone peers.
pub struct ReadTiers {
    cache: Arc<DiskCache>,
    namespace: ObjectKey,
    provider: Arc<dyn BlobStore>,
    io: Arc<IoRegion>,
}

impl ReadTiers {
    pub fn new(
        cache: Arc<DiskCache>,
        namespace: ObjectKey,
        provider: Arc<dyn BlobStore>,
        io: Arc<IoRegion>,
    ) -> Self {
        Self {
            cache,
            namespace,
            provider,
            io,
        }
    }

    pub fn disk_cache(&self) -> &Arc<DiskCache> {
        &self.cache
    }

    pub fn provider(&self) -> &Arc<dyn BlobStore> {
        &self.provider
    }

    fn cache_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        self.namespace.join(key)
    }

    pub async fn local(&self, key: &ObjectKey) -> Option<Bytes> {
        self.cache.cached_object(&self.cache_key(key).ok()?).await
    }

    pub async fn local_range(&self, key: &ObjectKey, range: Range<u64>) -> Option<Bytes> {
        self.cache.cached(&self.cache_key(key).ok()?, range).await
    }

    pub fn holds(&self, key: &ObjectKey) -> bool {
        read_tiers_step::local_hit(self.cache_key(key).ok().map(|k| self.cache.holds_object(&k)))
    }

    pub async fn fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> bool {
        if !self.cache.consults_peers() { return false; }
        match self.try_fill_from_peer(key, length, sha256).await {
            Ok(kept) => kept,
            Err(error) => {
                let code = rtdb_value::error::Anomaly::from(error).code.name;
                tracing::debug!(target: "rtdb_cache::read_tiers", %key, code, "A peer fill failed; reading the provider");
                false
            }
        }
    }

    async fn try_fill_from_peer(
        &self,
        key: &ObjectKey,
        length: u64,
        sha256: &[u8; 32],
    ) -> Result<bool> {
        let cache_key = self.cache_key(key)?;
        let Some(mut staged) = self.cache.stage(length).await? else {
            return Ok(false);
        };
        let Some((received, digest)) = self.copy_peer(&cache_key, length, staged.file_mut()).await? else {
            return Ok(false);
        };
        if !read_tiers_step::warm_peer(received, length, digest.as_slice() == sha256) {
            tracing::warn!(target: "rtdb_cache::read_tiers", %key, "A zone peer's copy does not match its digest; reading the provider");
            return Ok(false);
        }
        self.cache.warm(&cache_key, staged).await
    }

    async fn copy_peer(
        &self, cache_key: &ObjectKey, length: u64, file: &mut tokio::fs::File,
    ) -> Result<Option<(u64, [u8; 32])>> {
        let mut digest = Sha256::new();
        let mut at = 0;
        while let Some(end) = read_tiers_step::next_chunk(at, length, MAX_PEER_RANGE_BYTES as u64) {
            let Some(chunk) = self.cache.peer_range(cache_key, at..end).await else {
                return Ok(None);
            };
            digest.update(chunk.as_ref());
            file
                .write_all(chunk.as_ref())
                .await
                .map_err(|error| Error::io(cache_key.as_str(), error))?;
            at = end;
        }
        Ok(Some((at, digest.finalize().into())))
    }

    pub async fn peer_prefix(&self, key: &ObjectKey, length: u64) -> Option<Bytes> {
        self.cache
            .peer_range(&self.cache_key(key).ok()?, 0..length)
            .await
            .map(|chunk| chunk.into_bytes())
    }

    pub async fn peer(&self, key: &ObjectKey) -> Option<Bytes> {
        Some(
            self.cache
                .peer_object(&self.cache_key(key).ok()?, None)
                .await?
                .into_bytes(),
        )
    }

    pub fn keep(&self, key: &ObjectKey, bytes: &Bytes) {
        if let Ok(cache_key) = self.cache_key(key) {
            self.cache.keep_object(&cache_key, bytes);
        }
    }

    pub async fn forget(&self, key: &ObjectKey) {
        let result = match self.cache_key(key) {
            Ok(cache_key) => self.cache.invalidate(&cache_key).await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            let code = rtdb_value::error::Anomaly::from(error).code.name;
            tracing::debug!(target: "rtdb_cache::read_tiers", %key, code, "Could not durably invalidate a disk cache object");
        }
    }

    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let _admission = self.io.admit(ctx)?;
        self.provider.head(key, ctx).await
    }

    fn account_read(&self, key: &ObjectKey, bytes: &Bytes, source: Fetch) {
        let (miss, keep) = read_tiers_step::cache_effects(source, bytes.len() as u64);
        if let Some(size) = miss { self.cache.record_miss(size); }
        if keep { self.keep(key, bytes); }
    }

    /// Reads the whole sealed object `key` through disk cache -> peer -> provider, caching on miss.
    pub async fn read_whole(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Bytes> {
        if let Some(hit) = self.local(key).await {
            return Ok(hit);
        }
        if let Some(peer) = self.peer(key).await {
            self.account_read(key, &peer, Fetch::PeerObject);
            return Ok(peer);
        }
        let _admission = self.io.admit(ctx)?;
        let bytes = self.provider.read(key, None, ctx).await?;
        self.account_read(key, &bytes, Fetch::ProviderObject);
        Ok(bytes)
    }

    /// Reads sealed byte `range` of `key` through disk cache -> peer -> provider.
    pub async fn read_range(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        if let Some(hit) = self.local_range(key, range.clone()).await {
            return Ok(hit);
        }
        if let Some(peer) = self
            .cache
            .peer_range(&self.cache_key(key)?, range.clone())
            .await
        {
            return Ok(peer.into_bytes());
        }
        let _admission = self
            .io
            .admit_scheduled(ctx, read_tiers_step::range_bytes(range.start, range.end))
            .await?;
        let bytes = self.provider.read(key, Some(range), ctx).await?;
        self.account_read(key, &bytes, Fetch::ProviderRange);
        Ok(bytes)
    }

    /// Concrete reserved-read method for a whole sealed object.
    pub async fn read_reserved_object(
        &self,
        key: &ObjectKey,
        reservation: ReadReservation,
        ctx: &ReadContext,
    ) -> Result<RetainedBytes> {
        let cache_key = self.cache_key(key)?;
        let ctx = reservation.read_context(ctx);
        let length = reservation.length();
        if let Some(hit) = self.cache.read_cached(&cache_key, None, length as u64, ctx.retained_owner().cloned()).await {
            return reservation.finish(hit);
        }
        if let Some(peer) = self.cache.peer_object(&cache_key, Some(length)).await {
            let bytes = peer.into_reserved_bytes();
            self.cache.keep_object(&cache_key, &bytes);
            return reservation.finish(bytes);
        }
        let _admission = self
            .io
            .admit_scheduled(&ctx, reservation.length() as u64)
            .await?;
        let bytes = self.provider.read(key, None, &ctx).await?;
        self.account_read(key, &bytes, Fetch::ProviderObject);
        reservation.finish(bytes)
    }
}
