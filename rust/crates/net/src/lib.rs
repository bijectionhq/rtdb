//! Network transport port (`Network`), real [`TcpNetwork`], in-memory [`MemoryNetwork`] running the
//! same rustls mTLS over duplex streams, deterministic stream decorator [`faulty::Faulty`], and
//! reusable [`contract`] suite (Pass O §2, §3.2, N5).

pub mod contract;
pub mod faulty;
pub mod memory;
pub mod tcp;

use std::{
    fmt, io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use async_trait::async_trait;
use rtdb_crypto::ConnectionProof;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::ServerName;
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    net::TcpStream,
};

pub use memory::MemoryNetwork;
pub use tcp::TcpNetwork;

/// Address of a listener or dial target on a [`Network`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NetAddress {
    Tcp(SocketAddr),
    Memory(String),
}

impl NetAddress {
    pub fn memory(name: impl Into<String>) -> Self {
        Self::Memory(name.into())
    }

    pub fn ephemeral_memory() -> Self {
        Self::Memory(String::new())
    }

    pub fn as_tcp(&self) -> Option<SocketAddr> {
        match self {
            Self::Tcp(addr) => Some(*addr),
            Self::Memory(_) => None,
        }
    }

    pub fn as_memory(&self) -> Option<&str> {
        match self {
            Self::Memory(name) => Some(name),
            Self::Tcp(_) => None,
        }
    }
}

impl From<SocketAddr> for NetAddress {
    fn from(addr: SocketAddr) -> Self {
        Self::Tcp(addr)
    }
}

impl fmt::Display for NetAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "{addr}"),
            Self::Memory(name) => write!(f, "mem://{name}"),
        }
    }
}

/// Transport-erased async stream carrying TLS peer metadata when negotiated.
pub trait TransportStream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> TransportStream for T {}

/// A connected bidirectional stream returned by [`Network::dial`] or [`BoundListener::accept`].
pub struct NetStream {
    inner: Box<dyn TransportStream>,
    peer: NetAddress,
    proof: ConnectionProof,
    sni: Option<String>,
    alpn: Option<Vec<u8>>,
    tls: bool,
}

impl NetStream {
    pub fn new(
        inner: impl TransportStream + 'static,
        peer: NetAddress,
        proof: ConnectionProof,
        sni: Option<String>,
        alpn: Option<Vec<u8>>,
        tls: bool,
    ) -> Self {
        Self {
            inner: Box::new(inner),
            peer,
            proof,
            sni,
            alpn,
            tls,
        }
    }

    pub fn plain_tcp(stream: TcpStream, peer: SocketAddr) -> Self {
        Self::new(stream, NetAddress::Tcp(peer), ConnectionProof::Anonymous, None, None, false)
    }

    pub fn plain_memory(stream: DuplexStream, peer: NetAddress) -> Self {
        Self::new(stream, peer, ConnectionProof::Anonymous, None, None, false)
    }

    pub fn peer_addr(&self) -> &NetAddress {
        &self.peer
    }

    pub fn connection_proof(&self) -> &ConnectionProof {
        &self.proof
    }

    pub fn server_name(&self) -> Option<&str> {
        self.sni.as_deref()
    }

    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.alpn.as_deref()
    }

    pub fn is_tls(&self) -> bool {
        self.tls
    }

    pub(crate) fn into_parts(
        self,
    ) -> (Box<dyn TransportStream>, NetAddress, ConnectionProof, Option<String>, Option<Vec<u8>>, bool) {
        (self.inner, self.peer, self.proof, self.sni, self.alpn, self.tls)
    }
}

impl AsyncRead for NetStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for NetStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

/// Passive listener bound on a [`Network`].
#[async_trait]
pub trait BoundListener: Send + Sync {
    fn local_addr(&self) -> NetAddress;
    async fn accept(&mut self) -> Result<NetStream>;
}

/// Port trait for binding listeners and dialing peers with optional rustls mTLS.
#[async_trait]
pub trait Network: Send + Sync {
    async fn bind(
        &self,
        addr: NetAddress,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Box<dyn BoundListener>>;

    async fn dial(
        &self,
        addr: &NetAddress,
        server_name: Option<ServerName<'static>>,
        tls: Option<Arc<ClientConfig>>,
    ) -> Result<NetStream>;
}

#[async_trait]
impl<N: Network + ?Sized> Network for Arc<N> {
    async fn bind(
        &self,
        addr: NetAddress,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Box<dyn BoundListener>> {
        (**self).bind(addr, tls).await
    }

    async fn dial(
        &self,
        addr: &NetAddress,
        server_name: Option<ServerName<'static>>,
        tls: Option<Arc<ClientConfig>>,
    ) -> Result<NetStream> {
        (**self).dial(addr, server_name, tls).await
    }
}

pub(crate) fn net_unavailable(code: &'static str, message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, code, message)
}

pub(crate) fn extract_proof_from_server(
    conn: &rustls::ServerConnection,
) -> Result<(ConnectionProof, Option<String>, Option<Vec<u8>>)> {
    let proof = match conn.peer_certificates().and_then(|chain| chain.first()) {
        Some(cert) => ConnectionProof::from_x509_der(cert.as_ref())?,
        None => ConnectionProof::Anonymous,
    };
    let sni = conn.server_name().map(str::to_owned);
    let alpn = conn.alpn_protocol().map(|p| p.to_vec());
    Ok((proof, sni, alpn))
}

pub(crate) fn extract_proof_from_client(
    conn: &rustls::ClientConnection,
) -> Result<(ConnectionProof, Option<Vec<u8>>)> {
    let proof = match conn.peer_certificates().and_then(|chain| chain.first()) {
        Some(cert) => ConnectionProof::from_x509_der(cert.as_ref())?,
        None => ConnectionProof::Anonymous,
    };
    let alpn = conn.alpn_protocol().map(|p| p.to_vec());
    Ok((proof, alpn))
}
