//! Peer cache mutually authenticated TLS server and wire framing (moved out of storage to host/pass N).

#[path = "peer_cache_server_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_cache_server_step;

use std::{collections::HashMap, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{error::{Error, Result as BlobResult}, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_membership::membership::CacheRoute;
use rtdb_cell::zone_peers::RosterPeers;
use rtdb_net::read_stated;
use rtdb_read_tiers::peer_cache::{
    MAX_PEER_RANGE_BYTES, PeerCacheConfig, PeerFetch, PeerTransport,
};
use rtdb_read_tiers::DiskCache;
use rtdb_value::{error::Result};
use rtdb_domain::{names::NodeId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use rtdb_identity::network_caps::{Cache, MemberAcceptor, MemberChannel, MemberDialer, MemberRoute, NamedMember};

#[path = "peer_cache_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_cache_step;
use peer_cache_step::{Answered, Asked, Stated};

const MAX_KEY_BYTES: usize = 1024;
const IDLE_PER_PEER: usize = 4;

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
        if peer_cache_step::keeps_channel(pool.channels.len(), IDLE_PER_PEER) { pool.channels.push(channel); }
        Ok(())
    }

    async fn fetch_range(&self, cache: NodeId, key: &ObjectKey, range: Range<u64>, maximum_bytes: usize) -> BlobResult<Option<Bytes>> {
        let Some(route) = self.roster.route(cache) else { return Ok(None); };
        let mut channel = self.checkout(cache, &route).await?;
        if self.roster.route(cache).as_ref() != Some(&route) { return Ok(None); }
        let answer = request(&mut channel, key, range, maximum_bytes).await?;
        if self.roster.route(cache).as_ref() != Some(&route) { return Ok(None); }
        self.release(cache, route, channel)?;
        Ok(answer)
    }
}

#[async_trait]
impl PeerTransport for PeerCacheTransport {
    async fn fetch(&self, peer: NodeId, key: &ObjectKey, range: Range<u64>) -> BlobResult<Option<Bytes>> {
        self.fetch_range(peer, key, range, MAX_PEER_RANGE_BYTES).await
    }

    async fn fetch_object(&self, peer: NodeId, key: &ObjectKey, maximum_bytes: usize) -> BlobResult<Option<Bytes>> {
        let (start, end) = peer_cache_server_step::whole_bounds();
        self.fetch_range(peer, key, start..end, maximum_bytes).await
    }
}

fn wire_error(error: std::io::Error) -> Error {
    Error::Task(format!("Peer cache connection failed: {error}"))
}

async fn request(
    stream: &mut MemberChannel<Cache>,
    key: &ObjectKey,
    range: Range<u64>,
    maximum_bytes: usize,
) -> BlobResult<Option<Bytes>> {
    let key = key.as_str().as_bytes();
    let key_length = peer_cache_step::key_length(key.len(), MAX_KEY_BYTES)
        .ok_or_else(|| Error::InvalidKey(String::from_utf8_lossy(key).into_owned()))?;
    let frame = peer_cache_server_step::request_frame(
        peer_cache_step::request_bytes(key.len()), &key_length.to_be_bytes(), key,
        &range.start.to_be_bytes(), &range.end.to_be_bytes(),
    );
    stream.write_all(&frame).await.map_err(wire_error)?;
    stream.flush().await.map_err(wire_error)?;
    let tag = stream.read_u8().await.map_err(wire_error)?;
    match peer_cache_step::answered(tag) {
        Answered::Miss => Ok(None),
        Answered::Hit => read_hit(stream, range, maximum_bytes).await.map(Some),
        Answered::Unknown => Err(Error::Task(format!("A peer answered with unknown tag {tag}"))),
    }
}

async fn read_hit(stream: &mut MemberChannel<Cache>, range: Range<u64>, maximum_bytes: usize) -> BlobResult<Bytes> {
    let stated = stream.read_u32().await.map_err(wire_error)?;
    match peer_cache_step::stated_length(stated, maximum_bytes, range.start, range.end) {
        Stated::Fits => Ok(read_stated(stream, stated, maximum_bytes).await.map_err(wire_error)?.into()),
        Stated::TooLarge => Err(Error::MessageTooLarge { size: peer_cache_server_step::reported_size(stated), maximum: maximum_bytes }),
        Stated::Mismatch(wanted) => Err(Error::Task(format!("A peer answered {stated} bytes for a range of {wanted}"))),
    }
}

/// The length of the next key. A peer that closes the connection between two requests asks nothing more.
async fn next_request(stream: &mut MemberChannel<Cache>) -> BlobResult<Option<u32>> {
    match stream.read_u32().await {
        Ok(length) => Ok(Some(length)),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(wire_error(error)),
    }
}

async fn read_request(stream: &mut MemberChannel<Cache>, key_length: u32) -> BlobResult<(ObjectKey, Range<u64>)> {
    if !peer_cache_step::key_fits(key_length, MAX_KEY_BYTES) {
        return Err(Error::Task("A peer cache request named an oversized key".into()));
    }
    let key = read_stated(stream, key_length, MAX_KEY_BYTES).await.map_err(wire_error)?;
    let start = stream.read_u64().await.map_err(wire_error)?;
    let end = stream.read_u64().await.map_err(wire_error)?;
    let key = String::from_utf8(key)
        .ok()
        .and_then(|key| ObjectKey::new(key).ok())
        .ok_or_else(|| Error::Task("A peer cache request named an invalid key".into()))?;
    Ok((key, start..end))
}

async fn serve_peer_connection(
    stream: &mut MemberChannel<Cache>,
    cache: &Arc<DiskCache>,
    peers: &RosterPeers,
) -> BlobResult<()> {
    while let Some(key_length) = next_request(stream).await? {
        let (key, range) = read_request(stream, key_length).await?;
        stream.check_live().map_err(|error| Error::Task(error.to_string()))?;
        let admitted = peers.admits(stream.peer());
        let cached = read_cache(cache, admitted, &key, range).await;
        write_answer(stream, cached).await?;
    }
    Ok(())
}

async fn read_cache(cache: &DiskCache, admitted: bool, key: &ObjectKey, range: Range<u64>) -> Option<Bytes> {
    match peer_cache_step::asked(admitted, range.start, range.end, peer_cache_server_step::range_limit(MAX_PEER_RANGE_BYTES)) {
        Asked::Whole => cache.cached_object_within(key, peer_cache_server_step::range_limit(MAX_PEER_RANGE_BYTES)).await,
        Asked::Part => cache.cached(key, range).await,
        Asked::Nothing => None,
    }
}

async fn write_answer(stream: &mut MemberChannel<Cache>, cached: Option<Bytes>) -> BlobResult<()> {
    stream.write_u8(peer_cache_step::answer_tag(cached.is_some())).await.map_err(wire_error)?;
    if let Some(bytes) = cached {
        stream.write_u32(peer_cache_server_step::hit_length(bytes.len())).await.map_err(wire_error)?;
        stream.write_all(&bytes).await.map_err(wire_error)?;
    }
    stream.flush().await.map_err(wire_error)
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

/// The zone peer cache's route on the member's peer listener: it answers the ranged reads of the pool's live writers and
/// workers from `cache`.
pub(crate) fn peer_cache_route(acceptor: MemberAcceptor<Cache>, cache: Arc<DiskCache>, peers: Arc<RosterPeers>) -> MemberRoute {
    acceptor.route(move |mut stream| {
        let (cache, peers) = (cache.clone(), Arc::clone(&peers));
        async move {
            if let Err(error) = serve_peer_connection(&mut stream, &cache, &peers).await {
                tracing::debug!(peer = %stream.peer_addr(), %error, "A peer cache connection ended in error");
            }
        }
    })
}
