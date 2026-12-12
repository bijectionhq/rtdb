use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_effects::Monotonic;
use rtdb_value::error::{Anomaly, Result};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpListener, TcpStream, lookup_host};

use crate::{BoundListener, NetAddress, NetStream, Network, errors, timeout};

/// Socket-backed byte transport.
#[derive(Clone)]
pub struct TcpNetwork {
    monotonic: Arc<dyn Monotonic>,
}

impl TcpNetwork {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic }
    }
}

struct TcpBoundListener {
    listener: TcpListener,
    local: NetAddress,
    monotonic: Arc<dyn Monotonic>,
}

#[async_trait]
impl BoundListener for TcpBoundListener {
    fn local_addr(&self) -> NetAddress {
        self.local.clone()
    }

    async fn accept(&mut self) -> Result<NetStream> {
        let (stream, peer) = self.listener.accept().await
            .map_err(|error| Anomaly::from_code(errors::ACCEPT_FAILED, error.to_string()))?;
        let _ = stream.set_nodelay(true);
        let peer = match peer {
            SocketAddr::V6(address) => address.ip().to_ipv4_mapped()
                .map_or(peer, |ipv4| SocketAddr::from((ipv4, address.port()))),
            SocketAddr::V4(_) => peer,
        };
        Ok(NetStream::plain(stream, peer.into(), self.monotonic.clone()))
    }
}

#[async_trait]
impl Network for TcpNetwork {
    fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>> {
        let socket = addr.as_tcp().ok_or_else(|| not_tcp(&addr))?;
        let listener = if socket.ip().is_unspecified() && socket.is_ipv6() {
            bind_dual_stack(socket)
        } else {
            TcpListener::bind(socket).await
        }
            .map_err(|error| Anomaly::from_code(errors::BIND_FAILED, error.to_string()))?;
        let local = listener.local_addr()
            .map_err(|error| Anomaly::from_code(errors::BIND_FAILED, error.to_string()))?;
        Ok(Box::new(TcpBoundListener { listener, local: local.into(), monotonic: self.monotonic.clone() }))
    }

    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream> {
        let socket = addr.as_tcp().ok_or_else(|| not_tcp(addr))?;
        let stream = timeout(self.monotonic.as_ref(), within, TcpStream::connect(socket)).await
            .ok_or_else(|| Anomaly::from_code(errors::DIAL_FAILED, format!("Dial to {addr} timed out")))?
            .map_err(|error| Anomaly::from_code(errors::DIAL_FAILED, error.to_string()))?;
        let _ = stream.set_nodelay(true);
        Ok(NetStream::plain(stream, addr.clone(), self.monotonic.clone()))
    }

    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
        let addresses = timeout(self.monotonic.as_ref(), within, lookup_host((host, port))).await
            .ok_or_else(|| Anomaly::from_code(errors::RESOLVE_FAILED, format!("Resolve of {host}:{port} timed out")))?
            .map_err(|error| Anomaly::from_code(errors::RESOLVE_FAILED, error.to_string()))?;
        Ok(addresses.map(NetAddress::Tcp).collect())
    }
}

fn bind_dual_stack(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(false)?;
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

fn not_tcp(addr: &NetAddress) -> Anomaly {
    Anomaly::from_code(errors::ADDRESS_KIND, format!("Expected a socket address, received {addr}"))
}
