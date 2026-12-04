//! The peer cache over mutually authenticated TLS, using the node and worker identities the job protocol carries.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_keys::storage::{disk_cache::DiskCache, peer_cache::{NodeId, PeerCacheConfig, PeerConnector, PeerFetch, PeerStream, StreamTransport, ZonePeers, serve_peer_connection}};
use rtdb_types::Result;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls};
use tokio_util::sync::CancellationToken;

use crate::config::PeerCacheSettings;

/// Passive: dials zone peers with the client side of the job protocol's TLS, which presents this node's certificate
/// and verifies the peer's.
pub struct TlsPeerConnector { tls: Arc<rustls::ClientConfig>, within: Duration }

impl TlsPeerConnector {
    pub fn new(tls: Arc<rustls::ClientConfig>, within: Duration) -> Self { Self { tls, within } }
}

#[async_trait]
impl PeerConnector for TlsPeerConnector {
    async fn connect(&self, peer: SocketAddr) -> rtdb_types::store::Result<Box<dyn PeerStream>> {
        let failed = |error: String| rtdb_types::store::Error::Task(format!("Connecting to peer {peer} failed: {error}"));
        let connect = async {
            let stream = TcpStream::connect(peer).await.map_err(|error| failed(error.to_string()))?;
            stream.set_nodelay(true).map_err(|error| failed(error.to_string()))?;
            TlsConnector::from(Arc::clone(&self.tls)).connect(rustls::pki_types::ServerName::from(peer.ip()), stream).await
                .map_err(|error| failed(error.to_string()))
        };
        let stream = tokio::time::timeout(self.within, connect).await.map_err(|_| failed("timed out".into()))??;
        Ok(Box::new(stream))
    }
}

/// Lets `cache` ask its zone's peers for a missing range before the provider, unless `peerCache.enabled` is false.
/// Answers whether it does.
pub fn attach_peer_cache(
    settings: &PeerCacheSettings, cache: &DiskCache, this: NodeId, peers: Arc<dyn ZonePeers>, tls: Arc<rustls::ClientConfig>,
    memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    if !settings.enabled { return Ok(false); }
    let config = PeerCacheConfig { timeout: settings.timeout, ..PeerCacheConfig::default() };
    let transport = Arc::new(StreamTransport::new(Arc::new(TlsPeerConnector::new(tls, settings.timeout))));
    cache.consult_peers(Arc::new(PeerFetch::new(this, peers, transport, config, Arc::clone(memory))))?;
    Ok(true)
}

/// Serves `cache` to the zone's peers on `listener` until `cancel`. `tls` requires and verifies each peer's certificate.
pub async fn serve_peer_cache(listener: TcpListener, tls: Arc<rustls::ServerConfig>, cache: Arc<DiskCache>, cancel: CancellationToken) -> Result<()> {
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
                                .map_err(|error| rtdb_types::store::Error::Task(format!("Peer cache handshake failed: {error}")))?;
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
