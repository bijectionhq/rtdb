//! One range request and its answer, length-prefixed, any number in turn on one connection.
//!
//! A request is `be32(len key) || key || be64(start) || be64(end)`; an answer is `MISS`, or `HIT || be32(len) || bytes`
//! carrying exactly the requested range.
//! A request for `0..WHOLE_OBJECT` asks for the whole object, of a size the requester need not know, and its `HIT`
//! carries all of it. A peer that predates it sees an oversized range and answers `MISS`.

use std::{collections::HashMap, net::SocketAddr, ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::PeerTransport;
use rtdb_store::{error::Error, key::ObjectKey, error::Result};
use crate::disk_cache::DiskCache;

/// The largest range one request may ask for.
pub const MAX_PEER_RANGE_BYTES: usize = 8 << 20;
const MAX_KEY_BYTES: usize = 1024;
const IDLE_PER_PEER: usize = 4;
/// The `end` of a request for a whole object.
const WHOLE_OBJECT: u64 = u64::MAX;
const MISS: u8 = 0;
const HIT: u8 = 1;

pub trait PeerStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PeerStream for T {}

/// Passive port: a connection to a zone peer, mutually authenticated by the identities the zone's members hold.
#[async_trait]
pub trait PeerConnector: Send + Sync {
    async fn connect(&self, peer: SocketAddr) -> Result<Box<dyn PeerStream>>;
}

/// Passive: carries range requests over connections from a [`PeerConnector`], keeping a few idle ones per peer.
pub struct StreamTransport {
    connector: Arc<dyn PeerConnector>,
    idle: Mutex<HashMap<SocketAddr, Vec<Box<dyn PeerStream>>>>,
}

impl StreamTransport {
    pub fn new(connector: Arc<dyn PeerConnector>) -> Self { Self { connector, idle: Mutex::new(HashMap::new()) } }
}

#[async_trait]
impl PeerTransport for StreamTransport {
    async fn fetch(&self, peer: SocketAddr, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        let mut stream = self.stream(peer).await?;
        let answer = request(&mut stream, key, range).await?;
        self.release(peer, stream);
        Ok(answer)
    }

    async fn fetch_object(&self, peer: SocketAddr, key: &ObjectKey) -> Result<Option<Bytes>> {
        let mut stream = self.stream(peer).await?;
        let answer = request(&mut stream, key, 0..WHOLE_OBJECT).await?;
        self.release(peer, stream);
        Ok(answer)
    }
}

impl StreamTransport {
    async fn stream(&self, peer: SocketAddr) -> Result<Box<dyn PeerStream>> {
        let idle = self.idle.lock().get_mut(&peer).and_then(Vec::pop);
        match idle {
            Some(stream) => Ok(stream),
            None => self.connector.connect(peer).await,
        }
    }

    fn release(&self, peer: SocketAddr, stream: Box<dyn PeerStream>) {
        let mut idle = self.idle.lock();
        let pooled = idle.entry(peer).or_default();
        if pooled.len() < IDLE_PER_PEER { pooled.push(stream); }
    }
}

fn wire_error(error: std::io::Error) -> Error { Error::Task(format!("Peer cache connection failed: {error}")) }

async fn request(stream: &mut Box<dyn PeerStream>, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
    let key = key.as_str().as_bytes();
    let key_length = u32::try_from(key.len()).ok().filter(|length| *length as usize <= MAX_KEY_BYTES)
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
                return Err(Error::Task(format!("A peer answered {length} bytes for a range of {}", range.end - range.start)));
            }
            let mut bytes = vec![0; length as usize];
            stream.read_exact(&mut bytes).await.map_err(wire_error)?;
            Ok(Some(bytes.into()))
        }
        other => Err(Error::Task(format!("A peer answered with unknown tag {other}"))),
    }
}

/// Answers range requests on `stream` from what `cache` holds in memory and on disk until the peer closes it.
/// A request the cache cannot answer whole is a miss: the cache never asks its provider on a peer's behalf.
pub async fn serve_peer_connection<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S, cache: &Arc<DiskCache>) -> Result<()> {
    loop {
        let key_length = match stream.read_u32().await {
            Ok(length) => length as usize,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => return Err(wire_error(error)),
        };
        if key_length > MAX_KEY_BYTES { return Err(Error::Task("A peer cache request named an oversized key".into())); }
        let mut key = vec![0; key_length];
        stream.read_exact(&mut key).await.map_err(wire_error)?;
        let start = stream.read_u64().await.map_err(wire_error)?;
        let end = stream.read_u64().await.map_err(wire_error)?;
        let key = String::from_utf8(key).ok().and_then(|key| ObjectKey::new(key).ok())
            .ok_or_else(|| Error::Task("A peer cache request named an invalid key".into()))?;
        let cache = Arc::clone(cache);
        let cached = if start == 0 && end == WHOLE_OBJECT {
            tokio::task::spawn_blocking(move || cache.cached_object(&key)).await.ok().flatten()
                .filter(|bytes| bytes.len() <= MAX_PEER_RANGE_BYTES)
        } else if start < end && end - start <= MAX_PEER_RANGE_BYTES as u64 {
            tokio::task::spawn_blocking(move || cache.cached(&key, start..end)).await.ok().flatten()
        } else {
            None
        };
        match cached {
            Some(bytes) => {
                stream.write_u8(HIT).await.map_err(wire_error)?;
                stream.write_u32(bytes.len() as u32).await.map_err(wire_error)?;
                stream.write_all(bytes.as_slice()).await.map_err(wire_error)?;
            }
            None => stream.write_u8(MISS).await.map_err(wire_error)?,
        }
        stream.flush().await.map_err(wire_error)?;
    }
}
