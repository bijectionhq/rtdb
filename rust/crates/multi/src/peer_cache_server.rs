//! Peer cache mutually authenticated TLS server and wire framing (moved out of storage to host/pass N).

use std::{collections::HashMap, net::SocketAddr, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{error::{Error, Result as BlobResult}, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_read_tiers::peer_cache::{
    MAX_PEER_RANGE_BYTES, NodeId, PeerCacheConfig, PeerFetch, PeerTransport, ZonePeers,
};
use rtdb_unit_store::disk_cache::DiskCache;
use rtdb_value::error::Result;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls};
use tokio_util::sync::CancellationToken;

const MAX_KEY_BYTES: usize = 1024;
const IDLE_PER_PEER: usize = 4;
const WHOLE_OBJECT: u64 = u64::MAX;
const MISS: u8 = 0;
const HIT: u8 = 1;

pub(crate) trait PeerStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PeerStream for T {}

#[async_trait]
pub(crate) trait PeerConnector: Send + Sync {
    async fn connect(&self, peer: SocketAddr) -> BlobResult<Box<dyn PeerStream>>;
}

pub(crate) struct StreamTransport {
    connector: Arc<dyn PeerConnector>,
    idle: Mutex<HashMap<SocketAddr, Vec<Box<dyn PeerStream>>>>,
}

impl StreamTransport {
    pub(crate) fn new(connector: Arc<dyn PeerConnector>) -> Self {
        Self { connector, idle: Mutex::new(HashMap::new()) }
    }

    async fn stream(&self, peer: SocketAddr) -> BlobResult<Box<dyn PeerStream>> {
        let idle = self.idle.lock().get_mut(&peer).and_then(Vec::pop);
        match idle {
            Some(stream) => Ok(stream),
            None => self.connector.connect(peer).await,
        }
    }

    fn release(&self, peer: SocketAddr, stream: Box<dyn PeerStream>) {
        let mut idle = self.idle.lock();
        let pooled = idle.entry(peer).or_default();
        if pooled.len() < IDLE_PER_PEER {
            pooled.push(stream);
        }
    }
}

#[async_trait]
impl PeerTransport for StreamTransport {
    async fn fetch(&self, peer: SocketAddr, key: &ObjectKey, range: Range<u64>) -> BlobResult<Option<Bytes>> {
        let mut stream = self.stream(peer).await?;
        let answer = request(&mut stream, key, range).await?;
        self.release(peer, stream);
        Ok(answer)
    }

    async fn fetch_object(&self, peer: SocketAddr, key: &ObjectKey) -> BlobResult<Option<Bytes>> {
        let mut stream = self.stream(peer).await?;
        let answer = request(&mut stream, key, 0..WHOLE_OBJECT).await?;
        self.release(peer, stream);
        Ok(answer)
    }
}

fn wire_error(error: std::io::Error) -> Error {
    Error::Task(format!("Peer cache connection failed: {error}"))
}

async fn request(
    stream: &mut Box<dyn PeerStream>,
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

pub(crate) async fn serve_peer_connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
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
                stream.write_all(bytes.as_slice()).await.map_err(wire_error)?;
            }
            None => stream.write_u8(MISS).await.map_err(wire_error)?,
        }
        stream.flush().await.map_err(wire_error)?;
    }
}

struct TlsPeerConnector {
    tls: Arc<rustls::ClientConfig>,
    within: Duration,
}

impl TlsPeerConnector {
    fn new(tls: Arc<rustls::ClientConfig>, within: Duration) -> Self {
        Self { tls, within }
    }
}

#[async_trait]
impl PeerConnector for TlsPeerConnector {
    async fn connect(&self, peer: SocketAddr) -> BlobResult<Box<dyn PeerStream>> {
        let failed = |error: String| Error::Task(format!("Connecting to peer {peer} failed: {error}"));
        let connect = async {
            let stream = TcpStream::connect(peer).await.map_err(|error| failed(error.to_string()))?;
            stream.set_nodelay(true).map_err(|error| failed(error.to_string()))?;
            TlsConnector::from(Arc::clone(&self.tls))
                .connect(rustls::pki_types::ServerName::from(peer.ip()), stream)
                .await
                .map_err(|error| failed(error.to_string()))
        };
        let stream = tokio::time::timeout(self.within, connect)
            .await
            .map_err(|_| failed("timed out".into()))??;
        Ok(Box::new(stream))
    }
}

pub(crate) fn attach_peer_cache(
    timeout: Duration,
    cache: &DiskCache,
    this: NodeId,
    peers: Arc<dyn ZonePeers>,
    tls: Arc<rustls::ClientConfig>,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let config = PeerCacheConfig { timeout, ..PeerCacheConfig::default() };
    let transport = Arc::new(StreamTransport::new(Arc::new(TlsPeerConnector::new(tls, timeout))));
    cache.consult_peers(Arc::new(PeerFetch::new(this, peers, transport, config, Arc::clone(memory))))?;
    Ok(())
}

pub(crate) async fn serve_peer_cache(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    cache: Arc<DiskCache>,
    cancel: CancellationToken,
) -> Result<()> {
    let acceptor = TlsAcceptor::from(tls);
    let connections = tokio_util::task::TaskTracker::new();
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let (acceptor, cache, cancel) = (acceptor.clone(), Arc::clone(&cache), cancel.clone());
                    connections.spawn(async move {
                        let served = async {
                            let mut stream = acceptor.accept(stream).await
                                .map_err(|error| Error::Task(format!("Peer cache handshake failed: {error}")))?;
                            serve_peer_connection(&mut stream, &cache).await
                        };
                        if let Some(Err(error)) = cancel.run_until_cancelled(served).await {
                            tracing::debug!(%peer, %error, "A peer cache connection ended in error");
                        }
                    });
                }
                Err(error) => tracing::warn!(%error, "A peer cache connection could not be accepted"),
            },
        }
    }
    connections.close();
    connections.wait().await;
    Ok(())
}
