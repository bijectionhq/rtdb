use std::{io, net::{SocketAddr, SocketAddrV6}, sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::effects::Monotonic;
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

/// The Cell's socket transport. All its listeners and peer connections use native IPv6.
pub struct MemberNetwork(TcpNetwork);

impl MemberNetwork {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self(TcpNetwork::new(monotonic))
    }
}

#[async_trait]
impl Network for MemberNetwork {
    fn monotonic(&self) -> &Arc<dyn Monotonic> {
        self.0.monotonic()
    }

    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>> {
        addr.require_member_family()?;
        self.0.bind(addr).await
    }

    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream> {
        addr.require_member_family()?;
        self.0.dial(addr, within).await
    }

    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
        let addresses = self.0.resolve(host, port, within).await?;
        for address in &addresses {
            address.require_member_family()?;
        }
        Ok(addresses)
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
        let listener = match socket {
            SocketAddr::V6(address) => bind_ipv6(address),
            SocketAddr::V4(address) => TcpListener::bind(address).await,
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

fn bind_ipv6(address: SocketAddrV6) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(true)?;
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
