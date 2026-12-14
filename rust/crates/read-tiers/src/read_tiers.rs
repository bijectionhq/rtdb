//! Concrete sealed-byte read tiers over the node's disk cache, zone peers and `BlobStore` (Pass L §3.3).
//!
//! `ReadTiers` holds ONLY sealed bytes (never keys, never plaintext, never `UnitOpener`),
//! and exposes concrete reserved-read methods directly.

use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_blob::{
    error::{Error, Result},
    io_region::{IoRegion, ReadContext},
    key::ObjectKey,
    object::BlobMeta,
    read_reservation::{ReadReservation, RetainedBytes},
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
        self.cache_key(key)
            .is_ok_and(|k| self.cache.holds_object(&k))
    }

    pub async fn fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> bool {
        match self.try_fill_from_peer(key, length, sha256).await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::debug!(target: "rtdb_cache::read_tiers", %key, %error, "A peer fill failed; reading the provider");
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
        if !self.cache.consults_peers() {
            return Ok(false);
        }
        let cache_key = self.cache_key(key)?;
        let Some(mut staged) = self.cache.stage(length).await? else {
            return Ok(false);
        };
        let mut digest = Sha256::new();
        let mut at = 0;
        while at < length {
            let end = length.min(at + MAX_PEER_RANGE_BYTES as u64);
            let Some(chunk) = self.cache.peer_range(&cache_key, at..end).await else {
                return Ok(false);
            };
            digest.update(chunk.as_ref());
            staged
                .file_mut()
                .write_all(chunk.as_ref())
                .await
                .map_err(|error| Error::io(cache_key.as_str(), error))?;
            at = end;
        }
        if digest.finalize().as_slice() != sha256 {
            tracing::warn!(target: "rtdb_cache::read_tiers", %key, "A zone peer's copy does not match its digest; reading the provider");
            return Ok(false);
        }
        self.cache.warm(&cache_key, staged).await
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
            tracing::debug!(target: "rtdb_cache::read_tiers", %key, %error, "Could not durably invalidate a disk cache object");
        }
    }

    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let _admission = self.io.admit(ctx)?;
        self.provider.head(key, ctx).await
    }

    /// Reads the whole sealed object `key` through disk cache -> peer -> provider, caching on miss.
    pub async fn read_whole(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Bytes> {
        if let Some(hit) = self.local(key).await {
            return Ok(hit);
        }
        if let Some(peer) = self.peer(key).await {
            self.keep(key, &peer);
            return Ok(peer);
        }
        let _admission = self.io.admit(ctx)?;
        let bytes = self.provider.read(key, None, ctx).await?;
        self.cache.record_miss(bytes.len() as u64);
        self.keep(key, &bytes);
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
            .admit_scheduled(ctx, range.end.saturating_sub(range.start))
            .await?;
        let bytes = self.provider.read(key, Some(range), ctx).await?;
        self.cache.record_miss(bytes.len() as u64);
        Ok(bytes)
    }

    /// Concrete reserved-read method: reads `range` from disk cache, peer, or provider,
    /// retaining the caller's `ReadReservation` across any admitted provider I/O.
    pub async fn read_reserved_range(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
        reservation: ReadReservation,
        ctx: &ReadContext,
    ) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let cache_key = self.cache_key(key)?;
        let ctx = reservation.read_context(ctx);
        if let Some(hit) = self
            .cache
            .read_cached(
                &cache_key,
                Some(range.clone()),
                reservation.length() as u64,
                ctx.retained_owner().cloned(),
            )
            .await
        {
            return reservation.finish(hit);
        }
        if let Some(peer) = self.cache.peer_range(&cache_key, range.clone()).await {
            return reservation.finish(peer.into_reserved_bytes());
        }
        let _admission = self
            .io
            .admit_scheduled(&ctx, range.end - range.start)
            .await?;
        let bytes = self.provider.read(key, Some(range), &ctx).await?;
        self.cache.record_miss(bytes.len() as u64);
        reservation.finish(bytes)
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
        if let Some(hit) = self
            .cache
            .read_cached(
                &cache_key,
                None,
                reservation.length() as u64,
                ctx.retained_owner().cloned(),
            )
            .await
        {
            return reservation.finish(hit);
        }
        if let Some(peer) = self
            .cache
            .peer_object(&cache_key, Some(reservation.length()))
            .await
        {
            let bytes = peer.into_reserved_bytes();
            self.cache.keep_object(&cache_key, &bytes);
            return reservation.finish(bytes);
        }
        let _admission = self
            .io
            .admit_scheduled(&ctx, reservation.length() as u64)
            .await?;
        let bytes = self.provider.read(key, None, &ctx).await?;
        self.cache.record_miss(bytes.len() as u64);
        self.keep(key, &bytes);
        reservation.finish(bytes)
    }
}
