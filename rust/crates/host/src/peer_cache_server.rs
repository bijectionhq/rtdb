//! Peer cache mutually authenticated TLS server and wire framing (moved out of storage to host/pass N).

use std::{collections::HashMap, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{error::{Error, Result as BlobResult}, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{membership::CacheRoute, zone_peers::RosterPeers};
use rtdb_read_tiers::peer_cache::{
    MAX_PEER_RANGE_BYTES, PeerCacheConfig, PeerFetch, PeerTransport,
};
use rtdb_read_tiers::DiskCache;
use rtdb_value::{error::Result, names::NodeId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use rtdb_identity::network::{Cache, MemberChannel, MemberDialer, MemberListener, NamedMember};
use rtdb_net::BoundListener;
use tokio_util::sync::CancellationToken;

const MAX_KEY_BYTES: usize = 1024;
const IDLE_PER_PEER: usize = 4;
const WHOLE_OBJECT: u64 = u64::MAX;
const MISS: u8 = 0;
const HIT: u8 = 1;

struct PeerCacheTransport {
    dialer: MemberDialer<Cache>,
    roster: Arc<RosterPeers>,
    idle: Mutex<HashMap<NodeId, IdlePeer>>,
}

struct IdlePeer {
    route: CacheRoute,
    channels: Vec<MemberChannel<Cache>>,
}

impl PeerCacheTransport {
    async fn checkout(&self, cache: NodeId, route: &CacheRoute) -> BlobResult<MemberChannel<Cache>> {
        if let Some(pool) = self.idle.lock().get_mut(&cache) {
            if &pool.route == route {
                while let Some(mut channel) = pool.channels.pop() {
                    if channel.check_live().is_ok() { return Ok(channel); }
                }
            } else {
                pool.channels.clear();
            }
        }
        self.dialer.open(NamedMember {
            scope: &self.dialer.scope(), node: route.node, address: &route.address, key: route.key,
        }).await
            .map_err(|error| Error::Task(format!("Connecting to cache process {} failed: {error}", route.node)))
    }

    fn release(&self, cache: NodeId, route: CacheRoute, mut channel: MemberChannel<Cache>) -> BlobResult<()> {
        let mut idle = self.idle.lock();
        channel.check_live().map_err(|error| Error::Task(error.to_string()))?;
        let pool = idle.entry(cache).or_insert_with(|| IdlePeer { route: route.clone(), channels: Vec::new() });
        if pool.route != route {
            *pool = IdlePeer { route, channels: Vec::new() };
        }
        if pool.channels.len() < IDLE_PER_PEER { pool.channels.push(channel); }
        Ok(())
    }

    async fn fetch_range(&self, cache: NodeId, key: &ObjectKey, range: Range<u64>) -> BlobResult<Option<Bytes>> {
        let Some(route) = self.roster.route(cache) else { return Ok(None); };
        let mut channel = self.checkout(cache, &route).await?;
        if self.roster.route(cache).as_ref() != Some(&route) { return Ok(None); }
        let answer = request(&mut channel, key, range).await?;
        if self.roster.route(cache).as_ref() != Some(&route) { return Ok(None); }
        self.release(cache, route, channel)?;
        Ok(answer)
    }
}

#[async_trait]
impl PeerTransport for PeerCacheTransport {
    async fn fetch(&self, peer: NodeId, key: &ObjectKey, range: Range<u64>) -> BlobResult<Option<Bytes>> {
        self.fetch_range(peer, key, range).await
    }

    async fn fetch_object(&self, peer: NodeId, key: &ObjectKey) -> BlobResult<Option<Bytes>> {
        self.fetch_range(peer, key, 0..WHOLE_OBJECT).await
    }
}

fn wire_error(error: std::io::Error) -> Error {
    Error::Task(format!("Peer cache connection failed: {error}"))
}

async fn request(
    stream: &mut MemberChannel<Cache>,
    key: &ObjectKey,
    range: Range<u64>,
) -> BlobResult<Option<Bytes>> {
    let key = key.as_str().as_bytes();
    let key_length = u32::try_from(key.len())
        .ok()
        .filter(|length| *length as usize <= MAX_KEY_BYTES)
        .ok_or_else(|| Error::InvalidKey(String::from_utf8_lossy(key).into_owned()))?;
    let mut frame = Vec::with_capacity(4 + key.len() + 16);
    frame.extend_from_slice(&key_length.to_be_bytes());
    frame.extend_from_slice(key);
    frame.extend_from_slice(&range.start.to_be_bytes());
    frame.extend_from_slice(&range.end.to_be_bytes());
    stream.write_all(&frame).await.map_err(wire_error)?;
    stream.flush().await.map_err(wire_error)?;
    match stream.read_u8().await.map_err(wire_error)? {
        MISS => Ok(None),
        HIT => {
            let length = u64::from(stream.read_u32().await.map_err(wire_error)?);
            let whole = range == (0..WHOLE_OBJECT) && length <= MAX_PEER_RANGE_BYTES as u64;
            if !whole && length != range.end - range.start {
                return Err(Error::Task(format!(
                    "A peer answered {length} bytes for a range of {}",
                    range.end - range.start
                )));
            }
            let mut bytes = vec![0; length as usize];
            stream.read_exact(&mut bytes).await.map_err(wire_error)?;
            Ok(Some(bytes.into()))
        }
        other => Err(Error::Task(format!("A peer answered with unknown tag {other}"))),
    }
}

async fn serve_peer_connection(
    stream: &mut MemberChannel<Cache>,
    cache: &Arc<DiskCache>,
) -> BlobResult<()> {
    loop {
        let key_length = match stream.read_u32().await {
            Ok(length) => length as usize,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => return Err(wire_error(error)),
        };
        if key_length > MAX_KEY_BYTES {
            return Err(Error::Task("A peer cache request named an oversized key".into()));
        }
        let mut key = vec![0; key_length];
        stream.read_exact(&mut key).await.map_err(wire_error)?;
        let start = stream.read_u64().await.map_err(wire_error)?;
        let end = stream.read_u64().await.map_err(wire_error)?;
        let key = String::from_utf8(key)
            .ok()
            .and_then(|key| ObjectKey::new(key).ok())
            .ok_or_else(|| Error::Task("A peer cache request named an invalid key".into()))?;
        stream.check_live().map_err(|error| Error::Task(error.to_string()))?;
        let cache = Arc::clone(cache);
        let cached = if start == 0 && end == WHOLE_OBJECT {
            tokio::task::spawn_blocking(move || cache.cached_object(&key))
                .await
                .ok()
                .flatten()
                .filter(|bytes| bytes.len() <= MAX_PEER_RANGE_BYTES)
        } else if start < end && end - start <= MAX_PEER_RANGE_BYTES as u64 {
            tokio::task::spawn_blocking(move || cache.cached(&key, start..end))
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        match cached {
            Some(bytes) => {
                stream.write_u8(HIT).await.map_err(wire_error)?;
                stream.write_u32(bytes.len() as u32).await.map_err(wire_error)?;
                stream.write_all(&bytes).await.map_err(wire_error)?;
            }
            None => stream.write_u8(MISS).await.map_err(wire_error)?,
        }
        stream.flush().await.map_err(wire_error)?;
    }
}

pub(crate) fn attach_peer_cache(
    dialer: MemberDialer<Cache>,
    timeout: Duration,
    cache: &DiskCache,
    this: NodeId,
    peers: Arc<RosterPeers>,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let config = PeerCacheConfig { timeout, ..PeerCacheConfig::default() };
    let transport = Arc::new(PeerCacheTransport { dialer, roster: Arc::clone(&peers), idle: Mutex::default() });
    cache.consult_peers(Arc::new(PeerFetch::new(this, peers, transport, config, Arc::clone(memory))))?;
    Ok(())
}

pub(crate) async fn serve_peer_cache(
    listener: Box<dyn BoundListener>,
    endpoint: MemberListener<Cache>,
    cache: Arc<DiskCache>,
    cancel: CancellationToken,
) -> Result<()> {
    endpoint.run(listener, cancel, move |mut stream| {
        let cache = cache.clone();
        async move {
            if let Err(error) = serve_peer_connection(&mut stream, &cache).await {
                tracing::debug!(peer = %stream.peer_addr(), %error, "A peer cache connection ended in error");
            }
        }
    }).await
}
