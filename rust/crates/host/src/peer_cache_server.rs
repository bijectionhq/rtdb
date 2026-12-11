//! Peer cache mutually authenticated TLS server and wire framing (moved out of storage to host/pass N).

use std::{collections::HashMap, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{error::{Error, Result as BlobResult}, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_read_tiers::peer_cache::{
    MAX_PEER_RANGE_BYTES, PeerCacheConfig, PeerFetch, PeerTransport, ZonePeers,
};
use rtdb_read_tiers::DiskCache;
use rtdb_value::{error::Result, names::NodeId};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use rtdb_effects::{Monotonic, WallClock};
use rtdb_identity::{Trust, Usage};
use rtdb_net::{Acceptance, BoundListener, NetStream, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

const MAX_KEY_BYTES: usize = 1024;
const IDLE_PER_PEER: usize = 4;
const WHOLE_OBJECT: u64 = u64::MAX;
const MISS: u8 = 0;
const HIT: u8 = 1;

struct PeerCacheTransport {
    network: Arc<dyn Network>,
    tls: Arc<rustls::ClientConfig>,
    trust: Trust,
    wall: Arc<dyn WallClock>,
    within: Duration,
    idle: Mutex<HashMap<String, Vec<NetStream>>>,
}

impl PeerCacheTransport {
    async fn stream(&self, peer: &str) -> BlobResult<NetStream> {
        if let Some(stream) = self.idle.lock().get_mut(peer).and_then(Vec::pop) {
            return Ok(stream);
        }
        let failed = |error| Error::Task(format!("Connecting to peer {peer} failed: {error}"));
        let connect = async {
            let stream = dial_name(self.network.as_ref(), peer, self.within).await?;
            let name = rustls::pki_types::ServerName::try_from("rtdb-peer").expect("valid peer name");
            let stream = stream.secure_client(name, self.tls.clone(), self.within).await?;
            rtdb_cell::peer::admit_tls_peer(stream, &self.trust, Arc::clone(&self.wall), Usage::Server).map(|(stream, _)| stream)
        };
        timeout(self.network.monotonic().as_ref(), self.within, connect).await
            .ok_or_else(|| failed("timed out".to_owned()))?
            .map_err(|error| failed(error.to_string()))
    }

    fn release(&self, peer: &str, stream: NetStream) {
        let mut idle = self.idle.lock();
        let pooled = idle.entry(peer.to_owned()).or_default();
        if pooled.len() < IDLE_PER_PEER {
            pooled.push(stream);
        }
    }
}

#[async_trait]
impl PeerTransport for PeerCacheTransport {
    async fn fetch(&self, peer: &str, key: &ObjectKey, range: Range<u64>) -> BlobResult<Option<Bytes>> {
        let mut stream = self.stream(peer).await?;
        let answer = request(&mut stream, key, range).await?;
        self.release(peer, stream);
        Ok(answer)
    }

    async fn fetch_object(&self, peer: &str, key: &ObjectKey) -> BlobResult<Option<Bytes>> {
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
    stream: &mut NetStream,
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
                stream.write_all(&bytes).await.map_err(wire_error)?;
            }
            None => stream.write_u8(MISS).await.map_err(wire_error)?,
        }
        stream.flush().await.map_err(wire_error)?;
    }
}

pub(crate) fn attach_peer_cache(
    network: Arc<dyn Network>,
    timeout: Duration,
    cache: &DiskCache,
    this: NodeId,
    peers: Arc<dyn ZonePeers>,
    tls: Arc<rustls::ClientConfig>,
    trust: Trust,
    wall: Arc<dyn WallClock>,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let config = PeerCacheConfig { timeout, ..PeerCacheConfig::default() };
    let transport = Arc::new(PeerCacheTransport { network, tls, trust, wall, within: timeout, idle: Mutex::default() });
    cache.consult_peers(Arc::new(PeerFetch::new(this, peers, transport, config, Arc::clone(memory))))?;
    Ok(())
}

pub(crate) async fn serve_peer_cache(
    listener: Box<dyn BoundListener>,
    tls: Arc<rustls::ServerConfig>,
    trust: Trust,
    cache: Arc<DiskCache>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    cancel: CancellationToken,
) -> Result<()> {
    let listening = Listening::new(
        listener,
        ListenerMode::Tls { acceptance: Acceptance::Tls(tls), alpn_protocols: Vec::new() },
        AcceptConfig::default(),
        Arc::new(AcceptMetrics::default()),
        monotonic,
        cancel,
    );
    listening.run(move |stream| {
        let cache = cache.clone();
        let (trust, wall) = (trust.clone(), Arc::clone(&wall));
        async move {
            let Ok((mut stream, _)) = rtdb_cell::peer::admit_tls_peer(stream, &trust, wall, Usage::Client) else { return; };
            if let Err(error) = serve_peer_connection(&mut stream, &cache).await {
                tracing::debug!(peer = %stream.peer_addr(), %error, "A peer cache connection ended in error");
            }
        }
    }, |_| async {}).await
}
